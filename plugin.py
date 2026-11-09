"""
RemoteRaster: shows large rasters that live on a Slurm cluster in QGIS without downloading them.
Each raster is shown through a tile layer: display tiles rendered on the cluster, next to the data, so only screen-sized images cross the network.
TIFFs that aren't cloud-optimized get a COG copy in the user's working folder on the cluster; several TIFFs can be merged into a mosaic VRT.
"""

# IMPORTS #
from qgis.core import (Qgis, QgsCoordinateReferenceSystem, QgsCoordinateTransform, QgsDataSourceUri, QgsProject, QgsRasterLayer,
                       QgsRectangle, QgsSettings)
from qgis.PyQt.QtCore import Qt, QTimer
from qgis.PyQt.QtGui import QIcon
from qgis.PyQt.QtWidgets import (QAbstractButton, QAbstractItemView, QAction, QApplication, QComboBox, QDialog, QDockWidget, QGroupBox, QHBoxLayout,
                                 QLabel, QLineEdit, QProgressBar, QPushButton, QScrollArea, QVBoxLayout, QWidget)
from urllib.parse import quote
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
import json
import math
import os
import posixpath
import secrets
import time

from . import client, runtime
from .style import BOX_STYLE, BUTTON_STYLE, INPUT_STYLE, PANEL_STYLE, PROGRESS_STYLE
from .dialogs import MOSAIC_KEY, BandPickerDialog, ClusterFileDialog, NodataPickerDialog, format_bands

try:
    from qgis.PyQt import sip
except ImportError:
    import sip

try:
    RASTER_LAYER_TYPE = Qgis.LayerType.Raster # QGIS 3.30 and later
except AttributeError:
    from qgis.core import QgsMapLayerType
    RASTER_LAYER_TYPE = QgsMapLayerType.RasterLayer

# GLOBAL #
PATH_PROPERTY = 'remoteraster/path' # the cluster path a tile layer shows (a COG copy or a mosaic VRT); marks RemoteRaster's layers
SOURCES_PROPERTY = 'remoteraster/sources' # JSON list of the original TIFFs
VERSION_PROPERTY = 'remoteraster/version' # changes the tile URL so QGIS's tile cache doesn't show old tiles
ZMAX_PROPERTY = 'remoteraster/zmax'
EXTENT_PROPERTY = 'remoteraster/extent' # the raster's footprint in EPSG:4326 (a tile layer's own extent is the whole world)
HIDDEN_PROPERTY = 'remoteraster/hidden_until_ready' # switched off until the tile server runs
TILE_LAYER_SUFFIX = ' (XYZ tiles)' # the data layer has the raster's own name
BANDS_PROPERTY = 'remoteraster/bands' # the bands a tile layer shows, e.g. "4,3,2" or "4"; empty for the default (see tile_server.tile_style)
DATA_LAYER_PROPERTY = 'remoteraster/data_for'
PROJECT_SCOPE = 'RemoteRaster' # the project's own entries (login, working folder, last browsed folder): nothing is kept in QGIS's settings # on a data layer: the cluster path whose original pixels it reads
COPY_RESOURCES = {'cpus': 16, 'memory': '8G', 'time_limit': '0-02:00'} # multithreaded decoding, compression and overviews of rasters of tens of GB
PREVIEW_RESOURCES = {'cpus': 1, 'memory': '4G', 'time_limit': '0-00:30'}

# CLASSES #
class RemoteRaster:
    def __init__(self, iface):
        self.iface = iface
        self.project = QgsProject.instance()
        self.settings = QgsSettings() # QGIS's own settings, only to suspend the default stretch while data layers open (see _no_default_stretch)
        self.settings.remove('RemoteRaster') # earlier versions kept the login, working folders, last folder and token there; now they belong to the project
        # Secret embedded in file and tile URLs so that only this QGIS can read cluster files through the gateway. Made anew each time (never saved,
        # since a project file can be shared); saved projects keep working because their URLs are rebuilt from layer properties when they open
        self.token = secrets.token_urlsafe(24)
        self.panel = None
        self.is_unloaded = False
        self.connection = {'connected': False} # the gateway's /status after logging in
        self.awaiting_response = False
        self.awaiting_workdir = False # True once SSH is done and the next prompt is the remote working folder
        self.on_connected = None # called once after the next login, e.g. to open the file dialog
        self.tile_server_ready = False
        self.tile_stream_running = False
        self.tile_awaiting_status = False # the tile server is up, and its start message stays shown until its job's details arrive
        self.tile_deadline = None
        self.tile_job_id = None
        self.tile_where = None
        self.tile_restart_error = None
        self.busy = False

    # SETUP #
    def initGui(self):
        icon = QIcon(os.path.join(os.path.dirname(__file__), 'icon.svg'))
        self.action = QAction(icon, 'RemoteRaster', self.iface.mainWindow())
        self.action.setCheckable(True)
        self.action.toggled.connect(self._on_action_toggled)
        self.iface.addToolBarIcon(self.action)
        self.iface.addPluginToMenu('&RemoteRaster', self.action)
        self._build_panel()

        # Right-click actions on RemoteRaster's layers (each layer is registered in _register_layer)
        self.layer_actions = {'zoom': QAction('Zoom to raster', self.iface.mainWindow()),
                              'bands': QAction('Choose bands...', self.iface.mainWindow()),
                              'nodata': QAction('Set no data on the cluster...', self.iface.mainWindow()),
                              'data': QAction('Add data layer (original pixels)', self.iface.mainWindow())}
        self.layer_actions['zoom'].triggered.connect(lambda: self._with_current_layer(self._zoom_to_layer))
        self.layer_actions['bands'].triggered.connect(lambda: self._with_current_layer(self._choose_bands_for_layer))
        self.layer_actions['nodata'].triggered.connect(lambda: self._with_current_layer(self._set_nodata_for_layer))
        self.layer_actions['data'].triggered.connect(lambda: self._with_current_layer(self._add_data_layer))

        for action in self.layer_actions.values():
            self.iface.addCustomActionForLayerType(action, 'RemoteRaster', RASTER_LAYER_TYPE, False)

        self._set_gdal_options(True)
        self.project.readProject.connect(self._on_project_read)
        self.project.cleared.connect(self._on_project_cleared)
        self.project.layersAdded.connect(self._update_tile_box)
        self.project.layersRemoved.connect(self._update_tile_box)
        QApplication.instance().aboutToQuit.connect(self._shut_down)

        if self._remote_layers(): # the plugin was loaded or reloaded with a project open
            self._on_project_read()

    def _set_gdal_options(self, on):
        """
        For files read through the gateway only: GDAL doesn't look for sidecar files (.aux.xml, .msk, .RPB, _rpc.txt and about 40 more) when it opens
        one, since every miss is a round trip over SSH and RemoteRaster's files have none.
        """

        from osgeo import gdal

        for prefix in (client.FILE_URL_PREFIX, f'/vsizip/{client.FILE_URL_PREFIX}'):
            gdal.SetPathSpecificOption(prefix, 'GDAL_DISABLE_READDIR_ON_OPEN', 'EMPTY_DIR' if on else None)

    def unload(self):
        self.is_unloaded = True
        self.project.readProject.disconnect(self._on_project_read)
        self.project.cleared.disconnect(self._on_project_cleared)
        self.project.layersAdded.disconnect(self._update_tile_box)
        self.project.layersRemoved.disconnect(self._update_tile_box)
        QApplication.instance().aboutToQuit.disconnect(self._shut_down)
        self._shut_down()
        self._set_gdal_options(False)

        for action in self.layer_actions.values():
            self.iface.removeCustomActionForLayerType(action)

        self.iface.removeToolBarIcon(self.action)
        self.iface.removePluginMenu('&RemoteRaster', self.action)

        if self.panel is not None:
            self.iface.removeDockWidget(self.panel)
            self.panel.deleteLater()
            self.panel = None

    def _shut_down(self):
        """Cancels the cluster jobs, closes the SSH connection and stops the gateway (plugin unloaded or QGIS quitting)."""

        # scancel goes over SSH and may wait behind tile reads in the gateway; if this times out, the gateway's shutdown handler tries again
        response = client.post('/logout', timeout=30)

        if response.get('error') or response.get('cancel_error'):
            client.log(f'Logging out on shutdown: {response.get("error") or response["cancel_error"]}. Check for leftover jobs with squeue --me.', Qgis.Warning)

        runtime.stop_gateway()
        self.connection = {'connected': False}
        self.tile_server_ready = False

    def _build_panel(self):
        self.panel = QDockWidget('RemoteRaster', self.iface.mainWindow())
        self.panel.setObjectName('RemoteRasterPanel')
        self.panel.setWindowIcon(QIcon(os.path.join(os.path.dirname(__file__), 'icon.svg')))
        self.panel.visibilityChanged.connect(lambda visible: self.action.setChecked(visible))
        container = QWidget()
        container.setObjectName('remoterasterContainer')
        container.setStyleSheet(PANEL_STYLE)
        layout = QVBoxLayout(container)
        layout.setSpacing(5)

        # LOGIN #
        login_box = QGroupBox('🔐 Remote login')
        login_box.setStyleSheet(BOX_STYLE)
        login_layout = QVBoxLayout(login_box)
        self.username_input = QLineEdit(self._project_value('username'))
        self.username_input.setPlaceholderText('username')
        self.host_input = QLineEdit(self._project_value('host'))
        self.host_input.setPlaceholderText('login node, e.g. login.cluster.edu (or host:port)')
        self.prompt_label = QLabel('')
        self.prompt_label.setWordWrap(True)
        self.prompt_input = QLineEdit()
        self.prompt_input.returnPressed.connect(self._on_login_clicked)
        self.login_button = QPushButton('Log in')
        self.login_button.clicked.connect(self._on_login_clicked)
        self.login_status_label = QLabel('')
        self.login_status_label.setWordWrap(True)
        self.login_status_label.setVisible(False) # shown only when there's a status, prompt wait, or error
        self.login_progress_bar = QProgressBar() # busy while the SSH connection is made, which can take a while before any prompt
        self.login_progress_bar.setRange(0, 0)
        self.login_progress_bar.setVisible(False)
        self.connection_label = QLabel('')
        self.connection_label.setWordWrap(True)
        self.connection_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        self.disconnect_button = QPushButton('Disconnect')
        self.disconnect_button.setToolTip('Cancel the cluster jobs (the tile server and any running tasks) and close the connection')
        self.disconnect_button.clicked.connect(self._on_disconnect_clicked)
        self.login_fields = QWidget()
        fields_layout = QVBoxLayout(self.login_fields)
        fields_layout.setContentsMargins(0, 0, 0, 0)

        for label, widget in (('Username:', self.username_input), ('Host:', self.host_input)):
            row = QHBoxLayout()
            row.addWidget(QLabel(label))
            row.addWidget(widget, 1)
            fields_layout.addLayout(row)

        login_layout.addWidget(self.login_fields)
        # A short prompt (e.g. "Password:") goes on the input's line, like the username and host; a long one (e.g. the working folder's) above it
        self.prompt_inline_label = QLabel('')
        self.prompt_inline_label.setVisible(False)
        prompt_row = QHBoxLayout()
        prompt_row.addWidget(self.prompt_inline_label)
        prompt_row.addWidget(self.prompt_input, 1)
        login_layout.addWidget(self.prompt_label)
        login_layout.addLayout(prompt_row)
        login_layout.addWidget(self.login_button)
        login_layout.addWidget(self.login_status_label)
        login_layout.addWidget(self.login_progress_bar)
        login_layout.addWidget(self.connection_label)
        login_layout.addWidget(self.disconnect_button, 0, Qt.AlignmentFlag.AlignLeft)

        # RASTERS #
        self.rasters_box = QGroupBox('🗺️ Rasters')
        self.rasters_box.setStyleSheet(BOX_STYLE)
        rasters_layout = QVBoxLayout(self.rasters_box)
        self.add_button = QPushButton('☁️ Add remote rasters')
        self.add_button.setToolTip('Browse the cluster for TIFFs, or zip files of TIFFs, and add them to the map')
        self.add_button.clicked.connect(self._on_add_clicked)
        self.task_progress_bar = QProgressBar()
        self.task_status_label = QLabel('')
        self.task_status_label.setWordWrap(True)
        self.message_label = QLabel('') # errors and notices, e.g. TIFFs that couldn't be added
        self.message_label.setWordWrap(True)
        self.message_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        rasters_layout.addWidget(self.add_button, 0, Qt.AlignmentFlag.AlignLeft)
        rasters_layout.addWidget(self.task_status_label)
        rasters_layout.addWidget(self.task_progress_bar)
        rasters_layout.addWidget(self.message_label)

        # TILE SERVER #
        self.tile_box = QGroupBox('🧩 Tile server')
        self.tile_box.setStyleSheet(BOX_STYLE)
        tile_layout = QVBoxLayout(self.tile_box)
        self.tile_status_label = QLabel('')
        self.tile_status_label.setWordWrap(True)
        self.tile_progress_bar = QProgressBar()
        self.tile_timer_label = QLabel('')
        self.tile_timer_label.setWordWrap(True)
        tile_layout.addWidget(self.tile_status_label)
        tile_layout.addWidget(self.tile_progress_bar)
        tile_layout.addWidget(self.tile_timer_label)

        for button in (self.login_button, self.disconnect_button, self.add_button):
            button.setStyleSheet(BUTTON_STYLE)
            button.setCursor(Qt.CursorShape.PointingHandCursor)

        for line_edit in (self.username_input, self.host_input, self.prompt_input):
            line_edit.setStyleSheet(INPUT_STYLE)

        for progress_bar in (self.login_progress_bar, self.task_progress_bar, self.tile_progress_bar):
            progress_bar.setStyleSheet(PROGRESS_STYLE)

        layout.addWidget(login_box)
        layout.addWidget(self.rasters_box)
        layout.addWidget(self.tile_box)
        layout.addStretch()

        scroll = QScrollArea()
        scroll.setWidgetResizable(True)
        scroll.setWidget(container)
        self.panel.setWidget(scroll)
        self.iface.addDockWidget(Qt.DockWidgetArea.RightDockWidgetArea, self.panel)
        self.panel.setVisible(False)

        self.countdown_timer = QTimer(self.panel) # parented to the panel, so they stop when the plugin unloads
        self.countdown_timer.timeout.connect(self._update_tile_timer)
        self.sync_timer = QTimer(self.panel)
        self.sync_timer.timeout.connect(self._sync_tile_status)
        self._show_connection()

    def _on_action_toggled(self, checked):
        if self.panel is not None:
            self.panel.setVisible(checked)

        if checked:
            self._show_message_log_tab()

    def _show_message_log_tab(self):
        """Opens the Log Messages panel on the RemoteRaster tab."""

        self.iface.openMessageLog('RemoteRaster')

    # HELPERS #
    def _token(self):
        return self.token

    def _project_value(self, key):
        return self.project.readEntry(PROJECT_SCOPE, key, '')[0]

    def _set_project_value(self, key, value):
        if self._project_value(key) != value: # writing marks the project as changed
            self.project.writeEntry(PROJECT_SCOPE, key, value)

    def _login_name(self):
        return f'{self.username_input.text().strip()}@{self.host_input.text().strip()}'

    def _saved_workdir(self):
        """The project's working folder, if it was chosen for the same user and host as the login fields show."""

        return self._project_value('workdir') if self._project_value('workdir_login') == self._login_name() else ''

    def _progress_reporter(self, progress_bar, status_label):
        """progress(done, total, message): the message in status_label, above a filling bar when total > 0, otherwise a busy bar (e.g. while a job waits)."""

        def progress(done, total, message):
            if self.is_unloaded or sip.isdeleted(progress_bar): # unloaded while a task ran: its widgets are gone
                return

            if total:
                if total > 1_000_000: # e.g. a count of bytes; QProgressBar takes 32-bit ints, so large totals are shown in thousandths
                    done, total = round(done / total * 1000), 1000

                progress_bar.setRange(0, total)
                progress_bar.setValue(done)
                progress_bar.setFormat('%p%') # the message is above: in the bar, a long one would be cut off
            else:
                progress_bar.setRange(0, 0)

            status_label.setText(message)
            status_label.setVisible(True)

            progress_bar.setVisible(True)
            QApplication.processEvents()

        return progress

    def _run_tasks(self, task, args_list, summary, labels, resources=None):
        """Runs cluster jobs with the panel's progress bar, the panel's buttons disabled meanwhile. Returns [{'result'} or {'error'}] per job."""

        was_busy = self.busy # part of a longer step (e.g. adding rasters), which keeps its message up between jobs and hides it at the end
        self.busy = True
        self._update_buttons()
        progress = self._progress_reporter(self.task_progress_bar, self.task_status_label)

        try:
            return client.run_tasks(task, args_list, progress, summary, labels, **(resources or {}))
        finally:
            self.busy = was_busy

            if not self.is_unloaded and not was_busy:
                self.task_progress_bar.setVisible(False)
                self.task_progress_bar.setRange(0, 100)
                self.task_status_label.setVisible(False)
                self._update_buttons()

    def _wait_for(self, message, function, *args, **kwargs):
        """
        Runs a blocking call (e.g. a gateway request) in a thread, with `message` and a busy bar in the panel, so QGIS keeps drawing and the panel
        says what it is waiting for. Returns the call's result. The caller hides the message.
        """

        self._progress_reporter(self.task_progress_bar, self.task_status_label)(0, 0, message)

        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(function, *args, **kwargs)

            while not future.done():
                QApplication.processEvents()
                time.sleep(0.02)

            return future.result()

    def _hide_task_progress(self):
        if self.is_unloaded:
            return

        self.task_progress_bar.setVisible(False)
        self.task_progress_bar.setRange(0, 100)
        self.task_status_label.setVisible(False)

    def _show_message(self, text, error=True):
        if self.is_unloaded:
            return

        self.message_label.setText(text)
        self.message_label.setStyleSheet('color: red;' if error else '')
        self.message_label.setVisible(bool(text))

        if text:
            self.panel.setVisible(True)

    def _remote_layers(self):
        return [layer for layer in self.project.mapLayers().values() if layer.customProperty(PATH_PROPERTY)]

    def _update_tile_box(self, *_layers):
        """Shows the tile server section once there's a raster to serve, and while the server runs (e.g. after its rasters are removed, to show its time left)."""

        if self.is_unloaded:
            return

        needed = bool(self._remote_layers()) or self.tile_stream_running or self.tile_server_ready
        self.tile_box.setVisible(bool(self.connection.get('connected')) and needed)

    def _with_current_layer(self, handler):
        layer = self.iface.activeLayer()

        if layer is not None and (layer.customProperty(PATH_PROPERTY) or layer.customProperty(DATA_LAYER_PROPERTY)):
            handler(layer)

    def _update_buttons(self):
        if self.is_unloaded:
            return

        self.add_button.setEnabled(not self.busy)
        self.disconnect_button.setEnabled(not self.busy)

    # LOGIN #
    def _show_connection(self):
        """Shows the login fields, or who is connected and where copies are kept."""

        connected = self.connection.get('connected')
        self.login_fields.setVisible(not connected)
        self.login_button.setVisible(not connected)
        self.disconnect_button.setVisible(connected)
        self.connection_label.setVisible(connected)
        self.rasters_box.setVisible(connected)
        self.prompt_label.setVisible(False)
        self.prompt_inline_label.setVisible(False)
        self.prompt_input.setVisible(False)
        self.login_status_label.setVisible(False)
        self.login_progress_bar.setVisible(False)
        self.task_progress_bar.setVisible(False)
        self.task_status_label.setVisible(False)
        self.message_label.setVisible(bool(self.message_label.text()))
        self.tile_progress_bar.setVisible(False)
        self.tile_status_label.setVisible(bool(self.tile_status_label.text()))
        self.tile_timer_label.setVisible(bool(self.tile_timer_label.text()))
        self._update_tile_box()

        if connected:
            self.connection_label.setText(f'Connected to {self.connection["username"]}@{self.connection["host"]}\nRemote working folder: {self.connection["workdir"]}')

    def _ensure_gateway(self):
        """Installs (first time only) and starts the local gateway. Returns whether it is running."""

        progress = self._progress_reporter(self.task_progress_bar, self.login_status_label)

        if not runtime.environment_ready():
            ok, message = runtime.install_environment(lambda percent, text: progress(int(percent), 100, text))
            self.task_progress_bar.setVisible(False)

            if not ok:
                self.login_status_label.setText(f'Could not install the gateway: {message}')
                self.login_status_label.setVisible(True)
                return False

        ok, message = runtime.start_gateway(self._token())
        client.log(message, Qgis.Info if ok else Qgis.Critical)

        if not ok:
            self.login_status_label.setText(message)
            self.login_status_label.setVisible(True)

        return ok

    def _on_login_clicked(self):
        username, host = self.username_input.text().strip(), self.host_input.text().strip()

        if not self.awaiting_response and not (username and host):
            self.login_status_label.setText('Enter your username and the cluster\'s login node.')
            self.login_status_label.setVisible(True)
            return

        self.login_button.setEnabled(False)

        if self.awaiting_response: # a password, a code, or the working folder
            path, payload = '/respond', {'response': self.prompt_input.text()}
            self.prompt_label.setVisible(False)
            self.prompt_inline_label.setVisible(False)
            self.prompt_input.setVisible(False)
            self.prompt_input.clear()
            self.login_status_label.setText('Setting up the remote working folder...' if self.awaiting_workdir else 'Logging in...')
            self.awaiting_workdir = False
        else:
            self._set_project_value('username', username)
            self._set_project_value('host', host)
            self.login_status_label.setText('Starting the gateway...')
            self.login_status_label.setVisible(True)
            QApplication.processEvents()

            if not self._ensure_gateway():
                self.login_button.setEnabled(True)
                return

            self.login_status_label.setText(f'Connecting to {host}...')
            self.login_progress_bar.setVisible(True)
            path, payload = '/login', {'username': username, 'host': host, 'workdir': self._saved_workdir()}

        self.login_status_label.setVisible(True)
        self.awaiting_response = False
        self.login_stream = client.NdjsonStream(path, payload) # kept so it isn't garbage collected while it runs
        self.login_stream.message.connect(self._on_login_message)
        self.login_stream.failed.connect(lambda error: self._on_login_message({'error': f'Lost contact with the gateway: {error}'}))
        self.login_stream.start()

    def _on_login_message(self, message):
        if self.is_unloaded:
            return

        self.login_progress_bar.setVisible(False) # a prompt, an error or the connection: the wait for the host is over

        if 'prompt' in message:
            self.awaiting_response = True
            self.awaiting_workdir = 'default' in message # only the working-folder prompt sends a default path
            self.login_status_label.setVisible(False)
            prompt = message['prompt'].strip()
            inline = len(prompt) <= 30 and '\n' not in prompt
            self.prompt_label.setText(prompt)
            self.prompt_label.setVisible(not inline)
            self.prompt_inline_label.setText(prompt)
            self.prompt_inline_label.setVisible(inline)
            self.prompt_input.setEchoMode(QLineEdit.EchoMode.Normal if message['echo'] else QLineEdit.EchoMode.Password)
            self.prompt_input.setText(message.get('default', ''))
            self.prompt_input.setVisible(True)
            self.prompt_input.setFocus()
            self.login_button.setText('Submit')
            self.login_button.setEnabled(True)
        elif 'error' in message:
            self.awaiting_response = False
            self.awaiting_workdir = False
            self.prompt_label.setVisible(False)
            self.prompt_inline_label.setVisible(False)
            self.prompt_input.setVisible(False)
            self.login_button.setText('Log in')
            self.login_button.setEnabled(True)
            self.login_status_label.setText(message['error'])
            self.login_status_label.setVisible(True)
        elif message.get('connected'):
            self._set_project_value('workdir', message['workdir'])
            self._set_project_value('workdir_login', f'{message["username"]}@{message["host"]}')
            self.connection = client.status()
            self.login_button.setText('Log in')
            self.login_button.setEnabled(True)
            self._show_connection()
            client.log(f'Connected to {message["username"]}@{message["host"]}; working folder {message["workdir"]}; jobs run with {message["runner"]}')
            on_connected, self.on_connected = self.on_connected, None

            self._reconnect_data_layers()

            if self._remote_layers():
                self._start_tile_server()

            if on_connected:
                QTimer.singleShot(0, on_connected)

    def _connected(self):
        """Whether the gateway holds a live connection (it can drop, e.g. when the network does)."""

        self.connection = client.status()

        if not self.connection.get('connected'):
            self.tile_server_ready = False
            self._show_connection()

        return self.connection.get('connected', False)

    def _log_in_then(self, callback, message=''):
        """Shows the panel's login form; `callback` runs once logged in."""

        self.on_connected = callback
        self.panel.setVisible(True)
        self.login_status_label.setText(message or 'Log in to the cluster.')
        self.login_status_label.setVisible(True)
        (self.username_input if not self.username_input.text() else self.host_input if not self.host_input.text() else self.login_button).setFocus()

    def _on_disconnect_clicked(self):
        self._disconnect()

    def _disconnect(self, reason=None):
        """Logs out: cancels the cluster jobs (the tile server's too) and closes the SSH connection. reason: shown in the login box afterwards."""

        response = client.post('/logout', timeout=30)
        self.connection = {'connected': False}
        self.tile_server_ready = False
        self.countdown_timer.stop()
        self.sync_timer.stop()
        self.tile_status_label.setText('')
        self.tile_timer_label.setText('')
        self._show_connection()

        if response.get('error') or response.get('cancel_error'): # in the login box, the part of the panel still shown
            error = response.get('error') or response['cancel_error']
            client.log(f'Logging out: {error}', Qgis.Warning)
            self.login_status_label.setText(f'Logged out, but the cluster jobs may still be running ({error}). Check with squeue --me.')
            self.login_status_label.setVisible(True)
        elif reason:
            self.login_status_label.setText(reason)
            self.login_status_label.setVisible(True)

    # ADDING RASTERS #
    def _on_add_clicked(self):
        if self._connected():
            self._open_file_dialog()
        else:
            self._log_in_then(self._open_file_dialog)

    def _open_file_dialog(self):
        start_path = self._project_value('last_path')
        self.busy = True # so Add can't be clicked again while the folder is listed
        self._update_buttons()

        try: # over a slow link, or behind other gateway requests, listing the folder can take seconds
            listing = self._wait_for('Opening the remote file browser...', client.get, '/ls', path=start_path)
        finally:
            self.busy = False
            self._hide_task_progress()
            self._update_buttons()

        if self.is_unloaded:
            return

        dialog = ClusterFileDialog(self.iface.mainWindow(), start_path, listing)

        # Checked after the file browser closes: on macOS the no data window, opened from the file browser, stayed hidden behind it until it closed.
        # Shown again, with its folder and selection, if the check doesn't go ahead
        while True:
            if self.is_unloaded or dialog.exec() != QDialog.DialogCode.Accepted:
                return

            if self._check_nodata(dialog) and self._choose_bands(dialog):
                break

        if self.is_unloaded: # reloaded during the check, whose jobs were cancelled
            return

        self._set_project_value('last_path', dialog.current_path)
        self._show_message('')
        # One busy stretch from here until the layers are added: each step shows its own message in the panel, with no blank gaps between them
        self.busy = True
        self._update_buttons()

        try:
            if dialog.merge_selected():
                added = self._add_mosaic(dialog.selected_paths(), dialog.selected_zips(), dialog.merged_name(), dialog.selected_nodata())
            else:
                zip_tiffs, errors = self._zip_tiffs(dialog.selected_zips())
                added = self._add_copies(dialog.selected_paths() + zip_tiffs, dialog.selected_nodata(), errors)

            if self.is_unloaded or not added:
                return

            progress = self._progress_reporter(self.task_progress_bar, self.task_status_label)
            layers = []

            for number, item in enumerate(added, start=1): # each reads its raster's header through the gateway
                progress(number - 1, len(added), f'Adding layers: {number - 1} of {len(added)} done' if len(added) > 1 else f'Adding {item[0]}...')
                name, path, sources = item
                layer = self._add_layer(name, path, sources, dialog.band_choices.get(MOSAIC_KEY if dialog.merge_selected() else sources[0]))

                if layer is not None:
                    layers.append(layer)

            if not layers: # e.g. rasters without a CRS: nothing to serve
                return

            for number, layer in enumerate(layers, start=1): # the original pixels too, switched off below each tile layer, for Identify and processing tools
                progress(number - 1, len(layers), f'Adding data layers: {number - 1} of {len(layers)} done' if len(layers) > 1 else 'Adding the data layer...')
                self._add_data_layer(layer)
        finally:
            self.busy = False
            self._hide_task_progress()
            self._update_buttons()

        self._zoom_to_layers(layers)

        if not self.tile_server_ready:
            self._start_tile_server()

    def _copy_path(self, path):
        """Where a TIFF's COG copy goes: named after the TIFF, prefixed with a hash of its full path, so any project reuses it and names never collide."""

        digest = hashlib.sha1(path.encode()).hexdigest()[:10]
        name = posixpath.basename(path)

        return f'{self.connection["workdir"]}/cogs/{digest}_{posixpath.splitext(name)[0]}.tif'

    def _make_copies(self, paths, nodata):
        """
        COG copies of TIFFs: current copies are reused without a job; the others get one job each, all in parallel. Returns ({path: copy}, [errors]).
        nodata: {path: no data value} chosen in the no data window.
        """

        copies = {path: self._copy_path(path) for path in paths}
        items = [{'source': path, 'copy': copy, 'nodata': nodata.get(path)} for path, copy in copies.items()]
        current = set(self._wait_for('Checking for existing copies...', client.post, '/current_copies', {'items': items}).get('current', []))
        to_make = [path for path in paths if copies[path] not in current]
        errors = []

        if to_make:
            outcomes = self._run_tasks('make_cog', [{'src_path': path, 'dst_path': copies[path], 'nodata': nodata.get(path)} for path in to_make],
                                       'Making cloud-optimized copies', [posixpath.basename(path) for path in to_make], COPY_RESOURCES)

            if self.is_unloaded:
                return {}, []

            failed = [path for path, outcome in zip(to_make, outcomes) if 'error' in outcome]
            finished_anyway = set(self._wait_for('Checking the copies that failed...', client.post, '/current_copies', {'items': [item for item in items if item['source'] in failed]}).get('current', [])) if failed else set() # a job's result can be lost even when its copy was made

            for path, outcome in zip(to_make, outcomes):
                if 'error' in outcome and copies[path] not in finished_anyway:
                    client.log(f'Making a COG copy of {path} failed: {outcome["error"]}', Qgis.Critical)
                    errors.append(f'{posixpath.basename(path)}: {outcome["error"]}')
                    copies.pop(path)

        return copies, errors

    def _add_copies(self, paths, nodata, errors=()):
        """COG copies of TIFFs to show one by one. Returns [(layer name, copy path, [original])]."""

        if not paths:
            self._show_message('\n'.join(errors))
            return []

        copies, copy_errors = self._make_copies(paths, nodata)
        errors = list(errors) + [f'{error} (not added)' for error in copy_errors]
        self._show_message('\n'.join(errors))

        return [(posixpath.splitext(posixpath.basename(path))[0], copy, [path]) for path, copy in copies.items()]

    def _add_mosaic(self, tiff_paths, zip_paths, name, nodata):
        """
        Merges TIFFs, and the TIFFs in zip files, into a mosaic VRT, mosaics/<name>.vrt: a small file that places each TIFF, so no merged copy of the pixels
        is written. TIFFs that are already COGs (and not compressed inside a zip) are used in place; the others get a COG copy first. Where TIFFs overlap,
        the later one in name order wins. The mosaic's no data value is the most common one. An existing mosaic of that name is reused.
        Returns [(name, VRT path, [originals])], or [] if it failed (the reason shows in the panel).
        """

        vrt_path = f'{self.connection["workdir"]}/mosaics/{name}.vrt'
        nodata = {path: value for path, value in nodata.items() if value is not None}

        if self._wait_for(f'Checking for an existing mosaic named {name}...', client.get, '/exists', path=vrt_path).get('exists'):
            self._show_message(f'Using the existing mosaic {name}.vrt (made earlier).', error=False)
            return [(name, vrt_path, tiff_paths + zip_paths)]

        zip_tiffs, errors = self._zip_tiffs(zip_paths)

        if errors: # merging only some of the selected files would give an incomplete mosaic
            self._show_message('\n'.join(errors + [f'{name} was not made.']))
            return []

        paths = sorted(tiff_paths + zip_tiffs, key=lambda path: (posixpath.basename(path), path)) # drawing order: later ones on top
        outcome = self._run_tasks('check_merge_sources', [{'paths': paths, 'nodata': nodata}], f'Checking {len(paths)} TIFFs can be merged', [name])[0]

        if self.is_unloaded:
            return []

        if 'error' in outcome:
            self._show_message(f'{name} not made: {outcome["error"]}')
            return []

        in_place = outcome['result']
        copies, copy_errors = self._make_copies([path for path in paths if not in_place[path]], nodata)

        if copy_errors:
            self._show_message(f'{name} not made, because copies could not be made of: ' + '; '.join(copy_errors))
            return []

        sources = [path if in_place[path] else copies[path] for path in paths]
        source_nodata = {path: nodata[path] for path in paths if in_place[path] and path in nodata} # copies already have theirs
        outcome = self._run_tasks('write_mosaic_vrt', [{'sources': sources, 'vrt_path': vrt_path, 'nodata': source_nodata}], f'Merging {len(paths)} TIFFs', [name])[0]

        if self.is_unloaded:
            return []

        if 'error' in outcome and not client.get('/exists', path=vrt_path).get('exists'): # its result can be lost even when it was written
            self._show_message(f'{name} not made: {outcome["error"]}')
            return []

        return [(name, vrt_path, paths)]

    def _zip_tiffs(self, zip_paths):
        """The TIFFs inside zip files, as GDAL /vsizip/ paths, read from each zip's table of contents. Returns ([path], [errors])."""

        if not zip_paths:
            return [], []

        response = self._wait_for('Listing the TIFFs in the zip files...', client.post, '/zip_contents', {'zip_paths': zip_paths}, timeout=120)

        if 'error' in response:
            response = {'contents': {}, 'errors': {zip_path: response['error'] for zip_path in zip_paths}}

        errors = [f'{posixpath.basename(zip_path)} not added: {error}' for zip_path, error in response['errors'].items()]

        return [f'/vsizip/{zip_path}/{member}' for zip_path in zip_paths for member in response['contents'].get(zip_path, [])], errors # zip_path is absolute: /vsizip//n/...

    @staticmethod
    def _band_info(dataset):
        """
        A GDAL dataset's bands for the band window: {'labels': ['1 – Red', '4 – NIR', ...], 'needs_choice'}. needs_choice: 4 or more bands, one of them
        beyond the third not alpha (e.g. R, G, B, NIR), so bands 1-3 as RGB is only a guess; an RGBA raster's default is clear.
        """

        from osgeo import gdal

        labels, alpha = [], []

        for number in range(1, dataset.RasterCount + 1):
            band = dataset.GetRasterBand(number)
            interpretation = band.GetColorInterpretation()
            name = band.GetDescription() or ('' if interpretation in (gdal.GCI_Undefined, gdal.GCI_GrayIndex) else gdal.GetColorInterpretationName(interpretation))
            labels.append(f'{number} – {name}' if name else str(number))
            alpha.append(interpretation == gdal.GCI_AlphaBand)

        return {'labels': labels, 'needs_choice': len(labels) >= 4 and not all(alpha[3:])}

    def _read_declared_nodata(self, paths, progress):
        """
        The no data value each TIFF declares, and its bands, from its header (which must also give a CRS), read with QGIS's GDAL through the gateway rather
        than in a job, so Add doesn't wait for Slurm's queue. A header takes a round trip or two over SSH, so several are read at once.
        Returns ({path: value or None}, {path: _band_info}, {path: error}).
        """

        from osgeo import gdal

        token = self._token()

        def read(path):
            dataset = gdal.OpenEx(client.gdal_source(token, path), gdal.OF_RASTER | gdal.OF_READONLY)

            if dataset is None:
                raise RuntimeError(gdal.GetLastErrorMsg() or 'GDAL could not open it')

            srs = dataset.GetSpatialRef()

            if srs is None or srs.IsLocal(): # caught here, before a copy is made that couldn't be shown
                raise ValueError('it has no coordinate reference system, so it can\'t be placed on the map')

            return dataset.GetRasterBand(1).GetNoDataValue(), self._band_info(dataset)

        values, band_info, errors = {}, {}, {}
        progress(0, len(paths), f'Reading no data values: 0 of {len(paths)}')

        with ThreadPoolExecutor(max_workers=min(len(paths), 16)) as pool:
            futures = {pool.submit(read, path): path for path in paths}

            while not all(future.done() for future in futures): # QGIS keeps drawing meanwhile
                QApplication.processEvents()
                time.sleep(0.02)

                if self.is_unloaded:
                    return values, band_info, errors

                done = sum(future.done() for future in futures)
                progress(done, len(paths), f'Reading no data values: {done} of {len(paths)}')

        for future, path in futures.items():
            try:
                values[path], band_info[path] = future.result()
            except Exception as e:
                errors[path] = str(e)

        return values, band_info, errors

    def _check_nodata(self, dialog):
        """
        Runs after Add is clicked in the file browser, which has closed. Reads the no data values the selected TIFFs (and the TIFFs in selected zips)
        declare, through the gateway, then previews the TIFFs that declare none, one short job each, all in parallel, and opens the no data window for them,
        so their values are chosen before their copies or mosaic are made. Progress shows in the panel.
        Returns whether to go ahead; otherwise (a TIFF couldn't be read or previewed, or the no data window was cancelled) the file browser is shown again,
        with any errors in red.
        """

        self.panel.setVisible(True)
        progress = self._progress_reporter(self.task_progress_bar, self.task_status_label)
        self.busy = True # the panel's buttons are disabled meanwhile
        self._update_buttons()
        dialog.check_status_label.setVisible(False)

        try:
            progress(0, 0, 'Listing the TIFFs in the zip files...' if dialog.selected_zips() else 'Reading no data values...')
            zip_tiffs, errors = self._zip_tiffs(dialog.selected_zips())
            paths = dialog.selected_paths() + zip_tiffs
            dialog.checked_paths = paths
            unread = [path for path in paths if path not in dialog.declared_nodata]

            if unread: # previews are only made for TIFFs that declare no value
                values, band_info, read_errors = self._read_declared_nodata(unread, progress)

                if self.is_unloaded:
                    return False

                dialog.declared_nodata.update(values)
                dialog.band_info.update(band_info)

                for path, error in read_errors.items():
                    client.log(f'Reading {path} failed: {error}', Qgis.Critical)
                    errors.append(f'{posixpath.basename(path)} can\'t be added: {error}')

            # TIFFs chosen for on an earlier Add (then cancelled) aren't asked about again
            missing = [path for path in paths if path in dialog.declared_nodata and dialog.declared_nodata[path] is None and path not in dialog.nodata_values]
            to_preview = [path for path in missing if path not in dialog.previews]

            if to_preview and not errors:
                outcomes = client.run_tasks('preview_tiff', [{'path': path} for path in to_preview], progress, 'Making previews',
                                            [posixpath.basename(path) for path in to_preview], **PREVIEW_RESOURCES)

                if self.is_unloaded:
                    return False

                for path, outcome in zip(to_preview, outcomes):
                    if 'result' in outcome:
                        dialog.previews[path] = outcome['result']
                    else:
                        client.log(f'Previewing {path} failed: {outcome["error"]}', Qgis.Critical)
                        errors.append(f'{posixpath.basename(path)} could not be previewed: {outcome["error"]}')
        finally:
            self.busy = False

            if not self.is_unloaded:
                self.task_progress_bar.setVisible(False)
                self.task_progress_bar.setRange(0, 100)
                self.task_status_label.setVisible(False)
                self._update_buttons()

        if errors:
            dialog.check_status_label.setText('\n'.join(errors))
            dialog.check_status_label.setVisible(True)
            return False

        if not missing:
            return True

        # Starts from a fill value found along each TIFF's edges, if any; Cancel goes back to the file browser
        previews = {path: dialog.previews[path] for path in missing}
        picker = NodataPickerDialog(self.iface.mainWindow(), previews)

        if picker.exec() != QDialog.DialogCode.Accepted:
            return False

        dialog.nodata_values.update(picker.values)

        return True

    def _choose_bands(self, dialog):
        """
        Runs after the no data check: rasters with 4 or more bands that aren't just RGB and alpha (e.g. multispectral) open the band window, since
        bands 1-3 as RGB would only be a guess; a mosaic gets one choice for all its TIFFs, which share their bands. Uses the bands read in the check.
        Returns whether to go ahead; Cancel shows the file browser again, like the no data window.
        """

        paths = [path for path in dialog.checked_paths if path in dialog.band_info]

        if dialog.merge_selected():
            first = next((path for path in sorted(paths, key=posixpath.basename) if dialog.band_info[path]['needs_choice']), None)
            rasters = {MOSAIC_KEY: {'name': dialog.merged_name(), 'labels': dialog.band_info[first]['labels']}} if first else {}
        else:
            rasters = {path: {'name': posixpath.basename(path), 'labels': dialog.band_info[path]['labels']} for path in paths if dialog.band_info[path]['needs_choice']}

        if not rasters:
            return True

        picker = BandPickerDialog(self.iface.mainWindow(), rasters, {key: bands for key, bands in dialog.band_choices.items() if key in rasters})

        if picker.exec() != QDialog.DialogCode.Accepted:
            return False

        dialog.band_choices.update(picker.values)

        return True

    def _choose_bands_for_layer(self, layer):
        """Opens the band window for a RemoteRaster layer (its bands read through the gateway), and redraws its tiles with the chosen bands."""

        if not self._connected():
            self._log_in_then(lambda: self._choose_bands_for_layer(layer), 'Log in to choose bands.')
            return

        layer = self._tile_layer_of(layer) or layer
        path = layer.customProperty(PATH_PROPERTY)
        name = self._raster_name(layer)
        source = client.gdal_source(self._token(), path)

        def read(): # in a thread (see _wait_for)
            from osgeo import gdal

            dataset = gdal.OpenEx(source, gdal.OF_RASTER | gdal.OF_READONLY)

            if dataset is None:
                raise RuntimeError(gdal.GetLastErrorMsg() or 'GDAL could not open it')

            return self._band_info(dataset)

        self.busy = True
        self._update_buttons()

        try:
            info = self._wait_for(f'Reading the bands of {name}...', read)
        except Exception as e:
            self._show_message(f'Could not read the bands of {name}: {e}')
            return
        finally:
            self.busy = False
            self._hide_task_progress()
            self._update_buttons()

        if len(info['labels']) < 2:
            self._show_message(f'{name} has only one band.', error=False)
            return

        current = tuple(int(band) for band in layer.customProperty(BANDS_PROPERTY, '').split(',') if band.strip().isdigit())
        picker = BandPickerDialog(self.iface.mainWindow(), {path: {'name': name, 'labels': info['labels']}}, {path: current} if current else None)

        if picker.exec() != QDialog.DialogCode.Accepted or self.is_unloaded or picker.values[path] == current:
            return

        layer.setCustomProperty(BANDS_PROPERTY, ','.join(str(band) for band in picker.values[path]))
        self._redraw_tile_layer(layer)
        self._show_message(f'{name} shows {format_bands(picker.values[path])}.', error=False)

    # LAYERS #
    def _tile_source(self, path, version, zmax, bands=''):
        """
        XYZ data source of a tile layer, encoded the way QGIS encodes its own XYZ connections. `version` changes the URL so old tiles aren't reused.
        bands: e.g. "4,3,2" (as RGB) or "4", or empty for the default.
        """

        uri = QgsDataSourceUri()
        uri.setParam('type', 'xyz')
        uri.setParam('url', f'{client.TILE_SERVER_URL}/tiles/{self._token()}/{{z}}/{{x}}/{{y}}?path={quote(path, safe="/")}&bands={bands}&v={version}')
        uri.setParam('zmin', '0')
        uri.setParam('zmax', str(zmax))

        return bytes(uri.encodedUri()).decode()

    def _layer_tile_source(self, layer):
        """A tile layer's data source, rebuilt from its properties (with this user's token)."""

        return self._tile_source(layer.customProperty(PATH_PROPERTY), layer.customProperty(VERSION_PROPERTY, 0), layer.customProperty(ZMAX_PROPERTY, 22),
                                 layer.customProperty(BANDS_PROPERTY, ''))

    def _redraw_tile_layer(self, layer):
        """Rebuilds a tile layer's URL with a new version, so QGIS fetches new tiles rather than showing cached ones."""

        layer.setCustomProperty(VERSION_PROPERTY, int(layer.customProperty(VERSION_PROPERTY, 0)) + 1)
        layer.setDataSource(self._layer_tile_source(layer), layer.name(), 'wms')
        layer.triggerRepaint()

    def _header(self, path):
        """
        A cluster raster's footprint in EPSG:4326 and the Web Mercator zoom level whose tile pixels match its resolution (QGIS enlarges tiles beyond it),
        from its header, read through the gateway (GDAL directly rather than a QGIS layer, which would also compute statistics). None if it can't be opened.
        Raises ValueError if it has no CRS, since its tiles can't be placed on the map.
        """

        from osgeo import gdal, osr

        source = client.file_source(self._token(), path)
        gdal.VSICurlPartialClearCache(source) # GDAL remembers a URL that wasn't found, e.g. from an attempt before this copy was made

        try: # QGIS turns on GDAL exceptions, so a missing file raises rather than returning None
            dataset = gdal.OpenEx(source, gdal.OF_RASTER | gdal.OF_READONLY)
        except RuntimeError as e:
            client.log(f'Opening {path} through the gateway failed: {e}', Qgis.Critical)
            dataset = None

        if dataset is None:
            return None

        x0, x_res, _, y0, _, y_res = dataset.GetGeoTransform()
        width, height = dataset.RasterXSize, dataset.RasterYSize
        srs = dataset.GetSpatialRef()
        dataset = None

        if srs is None or srs.IsLocal():
            raise ValueError('it has no coordinate reference system, so it can\'t be placed on the map')

        # GDAL's own transform, not QGIS's: QGIS can fail to rebuild a CRS from GDAL's WKT (e.g. some ESRI-style CRSs) and then has no transform from it
        wgs84 = osr.SpatialReference()
        wgs84.ImportFromEPSG(4326)

        for ref in (srs, wgs84): # x, y (longitude, latitude) order, whatever the CRS's official axis order
            ref.SetAxisMappingStrategy(osr.OAMS_TRADITIONAL_GIS_ORDER)

        x_min, x_max = sorted((x0, x0 + x_res * width))
        y_min, y_max = sorted((y0, y0 + y_res * height))
        west, south, east, north = osr.CoordinateTransformation(srs, wgs84).TransformBounds(x_min, y_min, x_max, y_max, 21)
        extent = QgsRectangle(west, south, east, north)
        resolution = abs(x_res) * (111320 if srs.IsGeographic() else srs.GetLinearUnits()) # to meters (at the equator for degrees)
        zmax = max(0, min(24, math.ceil(math.log2(156543.03392 * math.cos(math.radians(extent.center().y())) / max(resolution, 1e-6)))))

        return extent, zmax

    def _add_layer(self, name, path, sources, bands=None):
        """
        Adds a tile layer for a cluster raster (a COG copy or a mosaic VRT), in the selected group of the Layers panel.
        Its zoom range and footprint come from the raster's header, read once through the gateway. bands: chosen in the band window, if any.
        """

        try:
            header = self._header(path)
        except ValueError as e:
            self._show_message(f'Could not add {name}: {e}.')
            return None

        if header is None:
            self._show_message(f'Could not open {name} on the cluster ({path}).')
            return None

        extent, zmax = header
        bands_text = ','.join(str(band) for band in bands) if bands else ''
        layer = QgsRasterLayer(self._tile_source(path, 0, zmax, bands_text), f'{name}{TILE_LAYER_SUFFIX}', 'wms')

        if not layer.isValid():
            self._show_message(f'Could not create a tile layer for {name}.')
            return None

        layer.setCustomProperty(PATH_PROPERTY, path)
        layer.setCustomProperty(SOURCES_PROPERTY, json.dumps(sources))
        layer.setCustomProperty(VERSION_PROPERTY, 0)
        layer.setCustomProperty(ZMAX_PROPERTY, zmax)
        layer.setCustomProperty(BANDS_PROPERTY, bands_text)
        layer.setCustomProperty(EXTENT_PROPERTY, extent.asWktCoordinates())
        self.project.addMapLayer(layer, False)
        group = self.iface.layerTreeView().currentGroupNode() or self.project.layerTreeRoot()
        node = group.insertLayer(0, layer)
        self._register_layer(layer)

        if not self.tile_server_ready: # shown once the tile server runs
            layer.setCustomProperty(HIDDEN_PROPERTY, True)
            node.setItemVisibilityChecked(False)

        return layer

    def _register_layer(self, layer):
        for key in ('zoom', 'bands', 'nodata', 'data'):
            self.iface.addCustomActionForLayer(self.layer_actions[key], layer)

    def _extent_of(self, layer):
        """A RemoteRaster layer's footprint in the map's CRS."""

        layer = self._tile_layer_of(layer) or layer
        wkt = layer.customProperty(EXTENT_PROPERTY)

        if not wkt:
            return None

        xmin, ymin, xmax, ymax = (float(value) for value in wkt.replace(',', ' ').split())
        to_map = QgsCoordinateTransform(QgsCoordinateReferenceSystem('EPSG:4326'), self.iface.mapCanvas().mapSettings().destinationCrs(), self.project)

        return to_map.transformBoundingBox(QgsRectangle(xmin, ymin, xmax, ymax))

    def _zoom_to_layers(self, layers):
        extent = QgsRectangle()
        extent.setMinimal()

        for layer in layers:
            layer_extent = self._extent_of(layer)

            if layer_extent is not None:
                extent.combineExtentWith(layer_extent)

        if not extent.isEmpty():
            self.iface.mapCanvas().setExtent(extent)
            self.iface.mapCanvas().refresh()

    def _zoom_to_layer(self, layer):
        self._zoom_to_layers([layer])

    def _tile_layer_of(self, layer):
        """The tile layer a data layer belongs to (None for a tile layer)."""

        path = layer.customProperty(DATA_LAYER_PROPERTY)

        return next((other for other in self._remote_layers() if other.customProperty(PATH_PROPERTY) == path), None) if path else None

    def _raster_name(self, layer):
        """A tile layer's raster name, without its (XYZ tiles) suffix, as the user may have renamed it."""

        name = layer.name()

        return name[:-len(TILE_LAYER_SUFFIX)] if name.endswith(TILE_LAYER_SUFFIX) else name

    @contextmanager
    def _no_default_stretch(self):
        """
        Turns off QGIS's default contrast stretch while a data layer is made: its minimum and maximum would be computed from the pixels, on the main
        thread, which over SSH took minutes for a mosaic. Data layers are switched off and used for Identify and processing tools, so no stretch is needed.
        """

        keys = [f'Raster/defaultContrastEnhancement{kind}/{bands}' for kind in ('Algorithm', 'Limits') for bands in ('singleBand', 'multiBandSingleByte', 'multiBandMultiByte')]
        saved = {key: self.settings.value(key) for key in keys if self.settings.contains(key)}

        for key in keys:
            self.settings.setValue(key, 'NoEnhancement' if 'Algorithm' in key else 'None')

        try:
            yield
        finally:
            for key in keys: # the user's own settings back
                if key in saved:
                    self.settings.setValue(key, saved[key])
                else:
                    self.settings.remove(key)

    def _add_data_layer(self, layer):
        """Adds the raster's original pixels (read through the gateway) below its tile layer, switched off: for Identify and processing tools, not for display."""

        layer = self._tile_layer_of(layer) or layer
        path = layer.customProperty(PATH_PROPERTY)

        if any(other.customProperty(DATA_LAYER_PROPERTY) == path for other in self.project.mapLayers().values()):
            return

        with self._no_default_stretch():
            data_layer = QgsRasterLayer(client.file_source(self._token(), path), self._raster_name(layer), 'gdal')

        if not data_layer.isValid():
            self._show_message(f'Could not open {path} on the cluster.')
            return

        data_layer.setCustomProperty(DATA_LAYER_PROPERTY, path)
        self.project.addMapLayer(data_layer, False)
        node = self.project.layerTreeRoot().findLayer(layer.id())
        group = node.parent() if node is not None else self.project.layerTreeRoot()
        group.insertLayer(group.children().index(node) + 1 if node is not None else 0, data_layer).setItemVisibilityChecked(False)
        self._register_layer(data_layer)

    def _set_nodata_for_layer(self, layer):
        """Previews the raster, lets the user choose its no data value, and writes it on the cluster (rebuilding a copy's overviews; a mosaic only changes its value)."""

        if not self._connected():
            self._log_in_then(lambda: self._set_nodata_for_layer(layer), 'Log in to set the no data value.')
            return

        layer = self._tile_layer_of(layer) or layer
        path = layer.customProperty(PATH_PROPERTY)
        outcome = self._run_tasks('preview_tiff', [{'path': path}], 'Making a preview', [self._raster_name(layer)], PREVIEW_RESOURCES)[0]

        if self.is_unloaded:
            return

        if 'error' in outcome:
            self._show_message(f'Could not preview {self._raster_name(layer)}: {outcome["error"]}')
            return

        preview = outcome['result']
        picker = NodataPickerDialog(self.iface.mainWindow(), {path: preview}, {path: preview['nodata']})

        if picker.exec() != QDialog.DialogCode.Accepted or picker.values[path] == preview['nodata']:
            return

        value = picker.values[path]

        if path.endswith('.vrt'):
            outcome = self._run_tasks('set_mosaic_nodata', [{'path': path, 'value': value}], 'Setting the no data value', [self._raster_name(layer)])[0]
        elif value is None:
            self._show_message('A copy\'s no data value can be changed but not removed.')
            return
        else:
            outcome = self._run_tasks('set_copy_nodata', [{'path': path, 'value': value}], 'Setting the no data value', [self._raster_name(layer)], COPY_RESOURCES)[0]

        if self.is_unloaded:
            return

        if 'error' in outcome:
            self._show_message(f'Could not set the no data value of {self._raster_name(layer)}: {outcome["error"]}')
            return

        from osgeo import gdal
        gdal.VSICurlPartialClearCache(client.FILE_URL_PREFIX) # the file changed, so GDAL's cached copy of it is stale
        self._redraw_tile_layer(layer)

        for other in self.project.mapLayers().values(): # its data layer reads the new value
            if other.customProperty(DATA_LAYER_PROPERTY) == path:
                other.dataProvider().reloadData()
                other.triggerRepaint()

        self._show_message(f'No data value of {self._raster_name(layer)}: {"none" if value is None else value}', error=False)

    # PROJECTS #
    def _on_project_read(self, *_):
        """A project with RemoteRaster layers opened: their URLs are rebuilt with this user's token, and they wait for the tile server (after logging in)."""

        layers = self._remote_layers()
        self.username_input.setText(self._project_value('username'))
        self.host_input.setText(self._project_value('host'))

        for layer in self.project.mapLayers().values():
            if layer.customProperty(PATH_PROPERTY) or layer.customProperty(DATA_LAYER_PROPERTY):
                self._register_layer(layer)

            if layer.customProperty(DATA_LAYER_PROPERTY): # file URLs carry the token of whoever saved the project
                with self._no_default_stretch():
                    layer.setDataSource(client.file_source(self._token(), layer.customProperty(DATA_LAYER_PROPERTY)), layer.name(), 'gdal')

        if not layers:
            return

        for layer in layers:
            layer.setDataSource(self._layer_tile_source(layer), layer.name(), 'wms')

        self._hide_until_ready(layers)

        if self._connected():
            self._start_tile_server()
        else:
            self._log_in_then(None, f'This project has {len(layers)} remote raster{"s" if len(layers) > 1 else ""}. Log in to view '
                                    f'{"them" if len(layers) > 1 else "it"}.')

    def _reconnect_data_layers(self):
        """
        Reopens the data layers once logged in. Opened while the gateway was down or not yet connected (the plugin reloaded, or QGIS restarted with the
        project open), QGIS marks them unavailable and doesn't try again.
        """

        from osgeo import gdal

        gdal.VSICurlPartialClearCache(client.FILE_URL_PREFIX) # GDAL also remembers the failed requests

        for layer in self.project.mapLayers().values():
            if layer.customProperty(DATA_LAYER_PROPERTY):
                with self._no_default_stretch():
                    layer.setDataSource(client.file_source(self._token(), layer.customProperty(DATA_LAYER_PROPERTY)), layer.name(), 'gdal')
                layer.triggerRepaint()

    def _on_project_cleared(self):
        """
        The project was closed, or replaced by a new or opened one (QGIS clears it before reading another): its login ends, since the next project
        may use another user, cluster or working folder, and the login fields show the next project's (empty for a new one; see _on_project_read).
        """

        if self.is_unloaded:
            return

        self._show_message('')

        if self._connected():
            self._disconnect('Logged out, because another project was opened.')

        self.username_input.setText('')
        self.host_input.setText('')

    def _hide_until_ready(self, layers):
        """Switches tile layers off until the tile server runs, so QGIS doesn't request tiles that can't be served yet."""

        if self.tile_server_ready:
            return

        for layer in layers:
            node = self.project.layerTreeRoot().findLayer(layer.id())

            if node is not None and node.itemVisibilityChecked():
                layer.setCustomProperty(HIDDEN_PROPERTY, True) # also restores them if the project is saved in between
                node.setItemVisibilityChecked(False)

    # TILE SERVER #
    def _start_tile_server(self):
        """Starts (or reconnects to) the tile server on the cluster in the background; progress shows in the panel."""

        if self.tile_stream_running:
            return

        self.tile_stream_running = True
        self._update_tile_box()
        progress = self._progress_reporter(self.tile_progress_bar, self.tile_status_label)
        progress(0, 0, 'Starting the tile server...')
        self.tile_stream = client.NdjsonStream('/tile_server/start') # kept so it isn't garbage collected

        def on_message(message):
            if self.is_unloaded:
                return

            if 'error' in message: # includes the end of the job's output, e.g. a Python traceback
                client.log(f'The tile server failed to start: {message["error"]}', Qgis.Critical)
                self.tile_progress_bar.setVisible(False)
                self.tile_status_label.setText(f'The tile server failed to start: {message["error"]}')
                self.tile_status_label.setVisible(True)
            elif message.get('tile_server'):
                client.log(f'Tile server job {message["job_id"]} is running')
                self.tile_awaiting_status = True # otherwise the box is blank until the job's partition and time left arrive
                self._on_tile_server_ready()
            elif 'progress' in message: # e.g. "uploading raster_operations.py...", while the cluster is prepared
                progress(message['progress'], message.get('total', 100), f'Starting the tile server: {message["step"]}' if message.get('preparing') else message['step'])
            elif 'step' in message:
                progress(0, 0, message['step'])

        def on_finished():
            self.tile_stream_running = False

            if not self.is_unloaded and self.tile_progress_bar.isVisible() and not self.tile_awaiting_status: # ended without a ready or error message
                self.tile_progress_bar.setVisible(False)
                self.tile_progress_bar.setRange(0, 100)

        self.tile_stream.message.connect(on_message)
        self.tile_stream.failed.connect(lambda error: on_message({'error': f'lost contact with the gateway: {error}'}))
        self.tile_stream.finished.connect(on_finished)
        self.tile_stream.start()

    def _on_tile_server_ready(self):
        self.tile_server_ready = True

        for layer in self._remote_layers():
            if layer.customProperty(HIDDEN_PROPERTY):
                layer.removeCustomProperty(HIDDEN_PROPERTY)
                node = self.project.layerTreeRoot().findLayer(layer.id())

                if node is not None:
                    node.setItemVisibilityChecked(True)

            layer.triggerRepaint()

        self.tile_deadline = None
        self.countdown_timer.start(1000)
        self._sync_tile_status()

    def _sync_tile_status(self):
        """Reads the tile server job's state and time left (through the gateway) in the background."""

        self.tile_status_stream = client.NdjsonStream('/tile_server/status') # kept so it isn't garbage collected; read on a background thread

        def on_status(status):
            if self.is_unloaded:
                return

            self.tile_job_id = status.get('job_id')
            self.tile_where = status.get('where')

            if status.get('restart_error') and status.get('restart_error') != self.tile_restart_error:
                client.log(f'The tile server failed to restart: {status["restart_error"]}', Qgis.Critical)

            self.tile_restart_error = status.get('restart_error')

            if status.get('running') and status.get('time_left_s') is not None:
                self.tile_deadline = time.time() + status['time_left_s']
                self.sync_timer.start(5 * 60 * 1000)
            else: # waiting for the monitor's new job, or no time limit
                self.tile_deadline = None
                self.sync_timer.start(30 * 1000)

            self._update_tile_timer()
            self._end_tile_wait()

        self.tile_status_stream.message.connect(on_status)
        self.tile_status_stream.finished.connect(self._end_tile_wait) # also if the status could not be read
        self.tile_status_stream.start()

    def _end_tile_wait(self):
        """Hides the tile server's start message and bar, once the job's details are shown in their place."""

        if self.is_unloaded or not self.tile_awaiting_status:
            return

        self.tile_awaiting_status = False
        self.tile_progress_bar.setVisible(False)
        self.tile_progress_bar.setRange(0, 100)
        self.tile_status_label.setText('')
        self.tile_status_label.setVisible(False)

    def _update_tile_timer(self):
        if self.is_unloaded or sip.isdeleted(self.tile_timer_label):
            return

        if not self.connection.get('connected'):
            text = ''
        elif self.tile_deadline is None and self.tile_restart_error: # the monitor retries every minute
            text = f'The tile server failed to restart (retrying every minute): {self.tile_restart_error}'
        elif self.tile_deadline is None:
            text = 'Starting a new tile server job...' if self.tile_job_id and self.tile_server_ready else ''
        else:
            seconds_left = int(self.tile_deadline - time.time())

            if seconds_left <= 0:
                text = 'Time limit reached on the tile server job. Starting a new job...'

                if self.sync_timer.interval() != 30 * 1000: # check for the monitor's new job soon
                    self.sync_timer.start(30 * 1000)
            else:
                hours, minutes = divmod(seconds_left // 60, 60)
                where = f' on the {self.tile_where}' if self.tile_where else ''
                time_left = f'{hours} h {minutes:02d} min left' if seconds_left >= 60 else 'less than 1 min left'
                text = f'Tile server job {self.tile_job_id}{where}: {time_left}'

        self.tile_timer_label.setText(text)
        self.tile_timer_label.setVisible(bool(text))
