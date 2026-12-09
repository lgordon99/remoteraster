"""
RemoteRaster: shows large rasters that live on a Slurm cluster in QGIS without downloading them.
Each raster is shown through a tile layer: display tiles rendered on the cluster, next to the data, so only screen-sized images cross the network.
TIFFs that aren't cloud-optimized get a COG copy in the user's working folder on the cluster; several TIFFs can be merged into a mosaic VRT.
"""

# IMPORTS #
from qgis.core import (Qgis, QgsBilinearRasterResampler, QgsColorRampShader, QgsContrastEnhancement, QgsCoordinateReferenceSystem, QgsCoordinateTransform,
                       QgsDataSourceUri, QgsLayerTreeLayer, QgsMapLayer, QgsMultiBandColorRenderer, QgsProject, QgsRasterLayer, QgsRasterShader, QgsRectangle,
                       QgsSettings, QgsSingleBandPseudoColorRenderer)
from qgis.PyQt.QtCore import Qt, QTimer
from qgis.PyQt.QtGui import QColor, QIcon
from qgis.PyQt.QtWidgets import (QAbstractButton, QAbstractItemView, QAction, QApplication, QComboBox, QDialog, QDockWidget, QGroupBox, QHBoxLayout,
                                 QLabel, QLineEdit, QProgressBar, QPushButton, QScrollArea, QVBoxLayout, QWidget)
from urllib.parse import quote
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import configparser
import hashlib
import json
import math
import os
import posixpath
import re
import secrets
import sys
import time

from . import client, runtime
from .icons import IconGroupBox, labelled
from .style import BOX_STYLE, BUTTON_STYLE, INPUT_STYLE, PANEL_STYLE, PROGRESS_STYLE, SECONDARY_BUTTON_STYLE
from .dialogs import MOSAIC_KEY, BandPickerDialog, ClusterFileDialog, NodataPickerDialog, format_bands, format_nodata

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
PATH_PROPERTY = 'remoteraster/path' # the cluster path a tile layer shows (a COG copy, a COG used in place, or a mosaic VRT); marks RemoteRaster's layers
SOURCES_PROPERTY = 'remoteraster/sources' # JSON list of the original TIFFs
VERSION_PROPERTY = 'remoteraster/version' # in the tile URL: new for each tile layer, and changed with its bands or no data value, so cached tiles are never old
NATIVE_ZOOM_PROPERTY = 'remoteraster/native_zoom' # the zoom level matching the raster's resolution, from which its tiles are PNG (see _header)
# Every tile layer's last zoom level. QGIS smooths the tiles it enlarges beyond a layer's last level, which blurred a raster's pixels where they're
# big enough to see, so the tile server draws every level instead, with sharp edges. 30 is the deepest tile level QGIS supports: it counts a level's
# tiles across as `1 << zoom` in a 32-bit int, so a layer declaring 31 drew a blank map there (QGIS 3.44). The map can still zoom in further, and
# QGIS then enlarges and smooths level 30's tiles, but their pixels are about 0.15 mm at the equator, so a raster pixel is hundreds of them wide
# and only its edges blur
MAX_ZOOM = 30
EXTENT_PROPERTY = 'remoteraster/extent' # the raster's footprint in EPSG:4326 (a tile layer's own extent is the whole world)
HIDDEN_PROPERTY = 'remoteraster/hidden_until_ready' # switched off until the tile server runs
TILE_LAYER_SUFFIX = ' (XYZ tiles)' # the data layer has the raster's own name
BANDS_PROPERTY = 'remoteraster/bands' # the bands a tile layer shows, e.g. "4,3,2" or "4"; empty for the default (see tile_server.tile_style)
DATA_LAYER_PROPERTY = 'remoteraster/data_for' # on a data layer: the cluster path whose original pixels it reads
BACKDROP_PROPERTY = 'remoteraster/backdrop_for' # on a backdrop layer: the ID of the tile layer it lies under (see _update_backdrop)
BACKDROP_KEY_PROPERTY = 'remoteraster/backdrop_key' # on a backdrop layer: which raster, bands and version it shows; also its file's name
BACKDROP_DIR = os.path.join(runtime.CACHE_DIR, 'backdrops') # backdrop images, on this computer
DATA_BANDS_PROPERTY = 'remoteraster/data_bands' # on a data layer: the tile layer's bands it was last drawn like (see _style_data_layer)
PROJECT_SCOPE = 'RemoteRaster' # the project's own entries (login, working folder, last browsed folder): nothing is kept in QGIS's settings
COPY_RESOURCES = {'cpus': 16, 'memory': '8G', 'time_limit': '0-02:00'} # multithreaded decoding, compression and overviews of rasters of tens of GB
EXTRACT_RESOURCES = {'cpus': 1, 'memory': '2G', 'job_name': 'extract'} # extracting a TIFF from a zip for its copy: one sequential decompression, on one core (see make_cog); named apart from the copies in squeue
PREVIEW_RESOURCES = {'cpus': 1, 'memory': '4G', 'time_limit': '0-00:30'}

# CLASSES #
class RemoteRaster:
    def __init__(self, iface):
        self.iface = iface
        self.project = QgsProject.instance()
        self.settings = QgsSettings() # QGIS's own settings, only to suspend the default stretch while data layers open (see _no_default_stretch)
        self.settings.remove('RemoteRaster') # earlier versions kept the login, working folders, last folder and token there; now they belong to the project
        # Secret embedded in file and tile URLs and sent with every other request, so that only this QGIS can use the gateway. Made anew each time
        # (never saved, since a project file can be shared); saved projects keep working because their URLs are rebuilt from layer properties when they open
        runtime.token = secrets.token_urlsafe(24)
        self.pending_hosting = None # (token, tile port) offered to GeoLABEL's gateway, until it's running (see prepare_hosting)
        self.own_gateway = None # (token, tile port) of RemoteRaster's own gateway, restored when hosting ends
        self.panel = None
        self.is_unloaded = False
        self.connection = {'connected': False} # the gateway's /status after logging in
        self.awaiting_response = False
        self.awaiting_workdir = False # True once SSH is done and the next prompt is the remote working folder
        self.workdir_prompt = {} # the working folder prompt's 'default' path and the folder to browse from while it's typed (see _browse_for_workdir)
        self.on_connected = None # called once after the next login, e.g. to open the file dialog
        self.logging_in = False # from Log in until connected or failed: Disconnect is shown, to give up on it
        self.version_logged = False # the first log line (versions) also makes QGIS's RemoteRaster log tab
        self.tile_server_ready = False
        self.tile_stream_running = False
        self.tile_awaiting_status = False # the tile server is up, and its start message stays shown until its job's details arrive
        self.tile_deadline = None
        self.tile_job_id = None
        self.tile_where = None
        self.busy = False
        self.backdrop_calls = {} # {backdrop key: client.BackgroundCall} being downloaded (kept so they aren't garbage collected)
        self.watched_layers = set() # tile layers whose opacity changes switch their backdrop (see _watch_opacity), by ID and object
        self.placing_backdrops = False # a _place_backdrops is due
        self.connection_listeners = [] # called after each login, once data layers are reopened (see listen_for_connection)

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
        self.project.layersRemoved.connect(self._schedule_backdrop_placing)
        self.project.layerTreeRoot().layerOrderChanged.connect(self._schedule_backdrop_placing)
        self.project.layerTreeRoot().visibilityChanged.connect(self._on_visibility_changed)
        QApplication.instance().aboutToQuit.connect(self._shut_down)

        if self._remote_layers(): # the plugin was loaded or reloaded with a project open
            self._on_project_read()

    def _set_gdal_options(self, on):
        """
        For files read through the gateway only: GDAL doesn't look for sidecar files (.aux.xml, .msk, .RPB, _rpc.txt and about 40 more) when it opens
        one, since every miss is a round trip over SSH and RemoteRaster's files have none.
        """

        from osgeo import gdal

        if not hasattr(gdal, 'SetPathSpecificOption'): # GDAL before 3.6; setting it for every path would also hide sidecars of the user's local files
            if on:
                client.log(f'GDAL {gdal.__version__} can\'t limit options to RemoteRaster\'s files (that needs GDAL 3.6), so opening a cluster file '
                           f'also checks for sidecar files over SSH, which makes it slower.', Qgis.Warning)

            return

        # The prefix holds the gateway's port, which may change when it starts (runtime.start_gateway), so the last one set is cleared first
        for prefix in getattr(self, 'gdal_option_prefixes', ()):
            gdal.SetPathSpecificOption(prefix, 'GDAL_DISABLE_READDIR_ON_OPEN', None)

        self.gdal_option_prefixes = (client.file_url_prefix(), f'/vsizip/{client.file_url_prefix()}') if on else ()

        for prefix in self.gdal_option_prefixes:
            gdal.SetPathSpecificOption(prefix, 'GDAL_DISABLE_READDIR_ON_OPEN', 'EMPTY_DIR')

    def unload(self):
        self.is_unloaded = True
        self.project.readProject.disconnect(self._on_project_read)
        self.project.cleared.disconnect(self._on_project_cleared)
        self.project.layersAdded.disconnect(self._update_tile_box)
        self.project.layersRemoved.disconnect(self._update_tile_box)
        self.project.layersRemoved.disconnect(self._schedule_backdrop_placing)
        self.project.layerTreeRoot().layerOrderChanged.disconnect(self._schedule_backdrop_placing)
        self.project.layerTreeRoot().visibilityChanged.disconnect(self._on_visibility_changed)
        QApplication.instance().aboutToQuit.disconnect(self._shut_down)
        self._shut_down()

        for backdrop in self._backdrops(): # hidden from the Layers panel, so they'd be left without a way to remove them
            self.project.removeMapLayer(backdrop.id())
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

        if (response.get('error') and not runtime.hosted_url) or response.get('cancel_error'): # a hosted gateway may be gone already: stopping it released RemoteRaster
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
        login_box = IconGroupBox('Remote login', 'lock')
        login_box.setStyleSheet(BOX_STYLE)
        login_layout = QVBoxLayout(login_box)
        self.username_input = QLineEdit(self._project_value('username'))
        self.username_input.setPlaceholderText('username')
        self.host_input = QLineEdit(self._project_value('host'))
        self.host_input.setPlaceholderText('login node, e.g. login.cluster.edu (or host:port)')
        self.account_input = QLineEdit(self._project_value('account'))
        self.account_input.setPlaceholderText('optional: Slurm account to charge jobs to (-A)')
        self.account_input.setToolTip('Needed on clusters that require an account for each job, or to use one other than your default')
        self.partition_input = QLineEdit(self._project_value('partition'))
        self.partition_input.setPlaceholderText('optional: Slurm partition for every job (-p)')
        self.partition_input.setToolTip('Every job runs on this partition. Leave it empty for RemoteRaster to choose one that allows each job\'s time limit, '
                                        'and to move jobs to another partition when one is full')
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

        for label, widget in (('Username:', self.username_input), ('Host:', self.host_input), ('Account:', self.account_input), ('Partition:', self.partition_input)):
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
        self.browse_workdir_button = QPushButton('Browse...') # shown with the working folder's prompt
        self.browse_workdir_button.setToolTip('Choose the remote working folder in the remote file browser')
        self.browse_workdir_button.setStyleSheet(SECONDARY_BUTTON_STYLE)
        self.browse_workdir_button.setCursor(Qt.CursorShape.PointingHandCursor) # like the panel's other buttons
        self.browse_workdir_button.clicked.connect(self._browse_for_workdir)
        self.browse_workdir_button.setVisible(False)
        prompt_row.addWidget(self.browse_workdir_button)
        login_layout.addWidget(self.prompt_label)
        login_layout.addLayout(prompt_row)
        login_layout.addWidget(self.login_button)
        login_layout.addWidget(self.login_status_label)
        login_layout.addWidget(self.login_progress_bar)
        login_layout.addWidget(self.connection_label)

        # RASTERS #
        self.rasters_box = IconGroupBox('Rasters', 'map')
        self.rasters_box.setStyleSheet(BOX_STYLE)
        rasters_layout = QVBoxLayout(self.rasters_box)
        add_text, add_icon = labelled('cloud', 'Add remote rasters', 18)
        self.add_button = QPushButton(add_text)

        if add_icon is not None: # the system has no ☁️
            self.add_button.setIcon(add_icon)
        self.add_button.setToolTip('Browse the cluster for TIFFs, VRTs, or zip files of TIFFs, and add them to the map')
        self.add_button.clicked.connect(self._on_add_clicked)
        self.task_progress_bar = QProgressBar()
        self.task_status_label = QLabel('')
        self.task_status_label.setWordWrap(True)
        self.message_label = QLabel('') # errors and notices, e.g. TIFFs that couldn't be added
        self.message_label.setWordWrap(True)
        self.message_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse)
        rasters_layout.addWidget(self.add_button) # the box's full width (inside its margins); a button's text is centered
        rasters_layout.addWidget(self.task_status_label)
        rasters_layout.addWidget(self.task_progress_bar)
        rasters_layout.addWidget(self.message_label)

        # TILE SERVER #
        self.tile_box = IconGroupBox('Tile server', 'puzzle')
        self.tile_box.setStyleSheet(BOX_STYLE)
        tile_layout = QVBoxLayout(self.tile_box)
        self.tile_status_label = QLabel('')
        self.tile_status_label.setWordWrap(True)
        self.tile_progress_bar = QProgressBar()
        self.tile_timer_label = QLabel('')
        self.tile_timer_label.setWordWrap(True)
        # The tile server job's time limit, chosen each time it starts (choosing one starts it): a shorter one charges less of the user's fairshare
        # and may start sooner. Not saved: nothing holds cluster resources until the user asks for them
        self.tile_hours_combo = QComboBox()
        self.tile_hours_combo.addItem('Choose a job length...', None)

        for hours in range(1, 9):
            self.tile_hours_combo.addItem(f'{hours} hour{"s" if hours > 1 else ""}', hours)

        self.tile_hours_combo.setToolTip('How long the tile server job runs. Choosing a length starts it; when it ends, choose again to start a new one')
        self.tile_hours_combo.setCursor(Qt.CursorShape.PointingHandCursor)
        self.tile_hours_combo.currentIndexChanged.connect(self._on_tile_hours_changed)
        hours_row = QHBoxLayout()
        hours_row.addWidget(QLabel('Time:'))
        hours_row.addWidget(self.tile_hours_combo, 1)
        tile_layout.addLayout(hours_row)
        tile_layout.addWidget(self.tile_status_label)
        tile_layout.addWidget(self.tile_progress_bar)
        tile_layout.addWidget(self.tile_timer_label)

        for button in (self.login_button, self.disconnect_button, self.add_button):
            button.setStyleSheet(BUTTON_STYLE)
            button.setCursor(Qt.CursorShape.PointingHandCursor)

        for line_edit in (self.username_input, self.host_input, self.account_input, self.partition_input, self.prompt_input):
            line_edit.setStyleSheet(INPUT_STYLE)

        for progress_bar in (self.login_progress_bar, self.task_progress_bar, self.tile_progress_bar):
            progress_bar.setStyleSheet(PROGRESS_STYLE)

        layout.addWidget(login_box)
        layout.addWidget(self.rasters_box)
        layout.addWidget(self.tile_box)
        layout.addStretch()
        layout.addWidget(self.disconnect_button, 0, Qt.AlignmentFlag.AlignHCenter) # at the bottom, under every box: it ends everything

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
        """
        Opens the Log Messages panel on the RemoteRaster tab (or just the panel, in older QGIS versions). QGIS makes the tab when the first RemoteRaster
        message is logged, so until then the panel opened on another tab: the plugin's version is logged first (useful in testers' reports too).
        """

        if not self.version_logged:
            self.version_logged = True
            client.log(f'RemoteRaster {self._version()}, QGIS {Qgis.version()}, GDAL {self._gdal_version()}, Python {sys.version.split()[0]}, {sys.platform}')

        QTimer.singleShot(0, self._open_message_log) # after the log viewer has made the tab

    def _open_message_log(self):
        try:
            self.iface.openMessageLog('RemoteRaster')
        except TypeError: # older QGIS versions: openMessageLog takes no tab name
            self.iface.openMessageLog()

    @staticmethod
    def _version():
        metadata = configparser.ConfigParser()
        metadata.read(os.path.join(os.path.dirname(__file__), 'metadata.txt'))

        return metadata.get('general', 'version', fallback='?')

    @staticmethod
    def _gdal_version():
        from osgeo import gdal

        return gdal.__version__

    # HELPERS #
    def _token(self):
        return runtime.token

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

        return self._in_thread(function, *args, **kwargs)

    def _in_thread(self, function, *args, **kwargs):
        """Runs a blocking call in a thread while QGIS keeps drawing, and returns its result."""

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
        self.disconnect_button.setEnabled(True) # always: it also ends a login or a running task (cancelling its jobs)

    # LOGIN #
    def _show_connection(self):
        """Shows the login fields, or who is connected and where copies are kept."""

        connected = self.connection.get('connected')
        self.login_fields.setVisible(not connected)
        self.login_button.setVisible(not connected)
        self.disconnect_button.setVisible(connected or self.logging_in)
        self.connection_label.setVisible(connected)
        self.rasters_box.setVisible(connected)
        self.prompt_label.setVisible(False)
        self.prompt_inline_label.setVisible(False)
        self.prompt_input.setVisible(False)
        self.browse_workdir_button.setVisible(False)
        self.login_status_label.setVisible(False)
        self.login_progress_bar.setVisible(False)
        self.task_progress_bar.setVisible(False)
        self.task_status_label.setVisible(False)
        self.message_label.setVisible(bool(self.message_label.text()))
        self.tile_progress_bar.setVisible(False)
        self.tile_status_label.setVisible(bool(self.tile_status_label.text()))
        self.tile_timer_label.setVisible(bool(self.tile_timer_label.text()))
        self._update_tile_box()

        hosted = bool(runtime.hosted_url) # the login is GeoLABEL's: only the working folder, account and partition are RemoteRaster's
        self.username_input.setEnabled(not hosted)
        self.host_input.setEnabled(not hosted)

        if not self.awaiting_response:
            self.login_button.setText(self._login_button_text())

        if connected:
            slurm = [f'account {self.connection["account"]}' if self.connection.get('account') else '', f'partition {self.connection["partition"]}' if self.connection.get('partition') else '']
            account = f' (Slurm {", ".join(filter(None, slurm))})' if any(slurm) else ''
            through = ' through GeoLABEL' if hosted else ''
            self.connection_label.setText(f'Connected to {self.connection["username"]}@{self.connection["host"]}{account}{through}\nRemote working folder: {self.connection["workdir"]}')

    def _ensure_gateway(self):
        """Installs (first time only) and starts the local gateway. Returns whether it is running."""

        if runtime.hosted_url: # GeoLABEL's gateway, which is running
            return True

        progress = self._progress_reporter(self.task_progress_bar, self.login_status_label)

        if not runtime.environment_ready():
            ok, message = runtime.install_environment(lambda percent, text: progress(int(percent), 100, text))
            self.task_progress_bar.setVisible(False)

            if not ok:
                self.login_status_label.setText(f'Could not install the gateway: {message}')
                self.login_status_label.setVisible(True)
                return False

        ports = (runtime.gateway_port, runtime.tile_port) # the layers' URLs were made with these
        ok, message = runtime.start_gateway(self._token())
        client.log(message, Qgis.Info if ok else Qgis.Critical)

        if not ok:
            self.login_status_label.setText(message)
            self.login_status_label.setVisible(True)
        elif (runtime.gateway_port, runtime.tile_port) != ports: # a port was taken, so the gateway is on another
            self._point_layers_at_gateway()

        return ok

    def _point_layers_at_gateway(self):
        """Rebuilds the tile layers' URLs after the gateway's address, tile port or token changed. Data layers are reopened after the login (_reconnect_data_layers)."""

        self._set_gdal_options(True)

        for layer in self._remote_layers():
            layer.setDataSource(self._layer_tile_source(layer), layer.name(), 'wms')

    def _login_button_text(self):
        return 'Use GeoLABEL\'s login' if runtime.hosted_url else 'Log in'

    def _on_login_clicked(self):
        if runtime.hosted_url and not self.awaiting_response: # GeoLABEL's connection: no password; the login only chooses the working folder
            host_status = client.status()

            if not host_status.get('borrowed'):
                self.login_status_label.setText('Log in to the cluster in GeoLABEL first; RemoteRaster then uses that connection.')
                self.login_status_label.setVisible(True)
                return

            self.username_input.setText(host_status['username'])
            self.host_input.setText(host_status['host'])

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
            self.browse_workdir_button.setVisible(False)
            self.prompt_input.clear()
            self.login_status_label.setText('Setting up the remote working folder...' if self.awaiting_workdir else 'Logging in...')
            self.login_progress_bar.setVisible(True) # hidden again by the gateway's next message
            self.awaiting_workdir = False
        else:
            account, partition = self.account_input.text().strip(), self.partition_input.text().strip()
            self._set_project_value('username', username)
            self._set_project_value('host', host)
            self._set_project_value('account', account)
            self._set_project_value('partition', partition)
            self.login_status_label.setText('Starting the gateway...')
            self.login_status_label.setVisible(True)
            QApplication.processEvents()

            if not self._ensure_gateway():
                self.login_button.setEnabled(True)
                return

            self.login_status_label.setText(f'Connecting to {host}...')
            self.login_progress_bar.setVisible(True)
            path, payload = '/login', {'username': username, 'host': host, 'account': account, 'partition': partition, 'workdir': self._saved_workdir()}

        self.login_status_label.setVisible(True)
        self.awaiting_response = False
        self.logging_in = True
        self.disconnect_button.setVisible(True)
        self.login_stream = client.NdjsonStream(path, payload) # kept so it isn't garbage collected while it runs
        self.login_stream.message.connect(self._on_login_message)
        self.login_stream.failed.connect(lambda error: self._on_login_message({'error': f'Lost contact with the gateway: {error}'}))
        self.login_stream.start()

    def _on_login_message(self, message):
        if self.is_unloaded:
            return

        self.login_progress_bar.setVisible(False) # a prompt, an error or the connection: the wait for the host, or for the gateway to act on a response, is over

        if 'prompt' in message:
            self.awaiting_response = True
            self.awaiting_workdir = 'default' in message # only the working-folder prompt sends a default path
            self.workdir_prompt = {key: message[key] for key in ('default', 'browse_from') if key in message}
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
            self.browse_workdir_button.setVisible(self.awaiting_workdir)
            self.prompt_input.setFocus()
            self.login_button.setText('Submit')
            self.login_button.setEnabled(True)
        elif 'error' in message:
            self.awaiting_response = False
            self.awaiting_workdir = False
            self.logging_in = False
            self.disconnect_button.setVisible(bool(self.connection.get('connected')))
            self.prompt_label.setVisible(False)
            self.prompt_inline_label.setVisible(False)
            self.prompt_input.setVisible(False)
            self.browse_workdir_button.setVisible(False)
            self.login_button.setText(self._login_button_text())
            self.login_button.setEnabled(True)
            self.login_status_label.setText(message['error'])
            self.login_status_label.setVisible(True)
        elif message.get('connected'):
            self.logging_in = False
            self._set_project_value('workdir', message['workdir'])
            self._set_project_value('workdir_login', f'{message["username"]}@{message["host"]}')
            self.connection = client.status()
            self.login_button.setText(self._login_button_text())
            self.login_button.setEnabled(True)
            self._show_connection()
            client.log(f'Connected to {message["username"]}@{message["host"]}; working folder {message["workdir"]}; jobs run with {message["runner"]}')
            on_connected, self.on_connected = self.on_connected, None

            self._reconnect_data_layers()

            for listener in list(self.connection_listeners): # e.g. GeoLABEL, whose site tables read the data layers
                try:
                    listener()
                except Exception as e:
                    client.log(f'A plugin listening for RemoteRaster\'s login failed: {e}', Qgis.Warning)

            if self._remote_layers():
                self._ask_for_tile_server()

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
        """
        Logs out: cancels the cluster jobs (the tile server's too) and closes the SSH connection, or gives up on a login in progress.
        A task running meanwhile ends with errors for its jobs. reason: shown in the login box afterwards.
        """

        if self.logging_in: # its stream ends with "Logged out", which isn't an error to show
            for signal in (self.login_stream.message, self.login_stream.failed):
                try:
                    signal.disconnect()
                except TypeError: # nothing connected
                    pass

            self.logging_in = self.awaiting_response = self.awaiting_workdir = False
            self.login_button.setText(self._login_button_text())
            self.login_button.setEnabled(True)

        response = client.post('/logout', timeout=30)
        self.connection = {'connected': False}
        self.tile_server_ready = False
        self.countdown_timer.stop()
        self.sync_timer.stop()
        self.tile_status_label.setText('')
        self.tile_timer_label.setText('')
        self._reset_tile_hours() # the next login's tile server gets a length chosen anew
        self._show_connection()

        if response.get('error') or response.get('cancel_error'): # in the login box, the part of the panel still shown
            error = response.get('error') or response['cancel_error']
            client.log(f'Logging out: {error}', Qgis.Warning)
            self.login_status_label.setText(f'Logged out, but the cluster jobs may still be running ({error}). Check with squeue --me.')
            self.login_status_label.setVisible(True)
        elif reason:
            self.login_status_label.setText(reason)
            self.login_status_label.setVisible(True)

    # HOSTING BY GEOLABEL #
    # GeoLABEL's gateway can host RemoteRaster's (mounting it and lending it its SSH connection), so the user logs in once. GeoLABEL calls these.
    def prepare_hosting(self, token):
        """
        GeoLABEL is about to start its gateway: returns the environment variables under which it mounts RemoteRaster's gateway (token: the one its URLs
        use, for RemoteRaster's too). None if RemoteRaster is logged in with its own gateway, which it keeps, since its connection and jobs would be lost.
        """

        if runtime.hosted_url or (runtime.gateway_running() and self.connection.get('connected')):
            return None

        tile_port = runtime.free_tile_port()

        if tile_port is None:
            return None

        self.pending_hosting = (token, tile_port)

        return {'REMOTERASTER_GATEWAY_DIR': runtime.GATEWAY_DIR, 'REMOTERASTER_TOKEN': token, 'REMOTERASTER_TILE_PORT': str(tile_port)}

    def use_hosted_gateway(self, url):
        """GeoLABEL's gateway is running, with RemoteRaster's mounted at url: RemoteRaster uses it from now on."""

        if self.pending_hosting is None:
            return

        token, tile_port = self.pending_hosting
        self.pending_hosting = None
        runtime.stop_gateway() # its own, if running (not logged in: see prepare_hosting)
        self.own_gateway = (runtime.token, runtime.tile_port)
        runtime.token = token
        runtime.hosted_url = url
        runtime.tile_port = tile_port
        self._point_layers_at_gateway()
        self._show_connection()
        client.log(f'Using GeoLABEL\'s gateway ({url}) and its connection to the cluster')

    def rejoin_hosted_gateway(self, url, token, tile_port):
        """
        GeoLABEL's gateway, started with RemoteRaster's mounted at url (with prepare_hosting's token and tile port), is running, but RemoteRaster
        isn't using it: e.g. RemoteRaster was reloaded since, which starts it on its own gateway. RemoteRaster uses it again, as use_hosted_gateway.
        Not if RemoteRaster is logged in with its own gateway (see prepare_hosting). Returns whether RemoteRaster now uses it, having not before.
        """

        if runtime.hosted_url or (runtime.gateway_running() and self.connection.get('connected')):
            return False

        self.pending_hosting = (token, int(tile_port))
        self.use_hosted_gateway(url)

        return True

    def host_connected(self):
        """GeoLABEL logged in: RemoteRaster connects through it too if it's waiting to (a login was asked for, or the project has its layers)."""

        if runtime.hosted_url and not self.connection.get('connected') and not self.logging_in and not self.awaiting_response and (self.on_connected or self._remote_layers()):
            self._on_login_clicked()

    def host_disconnected(self):
        """GeoLABEL logged out (its gateway cancelled RemoteRaster's jobs first): RemoteRaster shows it's logged out."""

        if runtime.hosted_url and (self.connection.get('connected') or self.logging_in):
            self._disconnect('Logged out, because GeoLABEL logged out of the cluster.')

    def leave_hosted_gateway(self):
        """GeoLABEL's gateway is stopping: RemoteRaster goes back to its own gateway, started at its next login."""

        if not runtime.hosted_url:
            return

        self.host_disconnected()
        runtime.hosted_url = None
        runtime.token, runtime.tile_port = self.own_gateway
        self._point_layers_at_gateway()
        self._show_connection()
        client.log('GeoLABEL\'s gateway stopped: RemoteRaster uses its own again')

    # FOR OTHER PLUGINS #
    # GeoLABEL shows its remote TIFFs with RemoteRaster's layers, as it has no display of its own, and calls these. It also reads the layer properties
    # PATH_PROPERTY (marks tile layers), DATA_LAYER_PROPERTY (marks data layers) and BANDS_PROPERTY, so they keep their names.
    def add_rasters(self, group, on_added):
        """
        Opens the file browser and adds the chosen rasters to `group` (a Layers panel group) instead of the top of the root, then calls
        on_added([data layer, ...]). Logs in first if needed: through GeoLABEL's connection when hosted, with no prompt unless the working folder
        is still to be chosen.
        """

        def open_dialog():
            self._open_file_dialog(group, on_added)

        if self._connected():
            open_dialog()
        elif runtime.hosted_url:
            self.on_connected = open_dialog
            self.panel.setVisible(True)

            if not self.logging_in and not self.awaiting_response: # otherwise a login is under way (e.g. its working folder prompt), which opens it
                self._on_login_clicked()
        else:
            self._log_in_then(open_dialog)

    def set_bands(self, layer, bands):
        """Draws a raster (its tile layer or data layer) with these bands, e.g. [4, 3, 2]: 3 or more as RGB from the first three, 1 or 2 as the first; [] for the default."""

        layer = self._tile_layer_of(layer) or layer
        text = ','.join(str(band) for band in bands)

        if not layer.customProperty(PATH_PROPERTY) or self._bands_of(layer) == text:
            return

        layer.setCustomProperty(BANDS_PROPERTY, text)
        self._redraw_tile_layer(layer)
        self._style_data_layer(layer)

    def show_file(self, layer, path, name=None):
        """
        Points a raster's tile layer and data layer at another cluster file, shown in place (e.g. GeoLABEL's crop of it to a region), keeping their
        place in the Layers panel and their bands; renames them if `name` is given. Raises RuntimeError if the file can't be shown.
        """

        layer = self._tile_layer_of(layer) or layer
        data_layer = self._data_layer_of(layer)

        try:
            header = self._header(path)
        except ValueError as e:
            raise RuntimeError(f'{posixpath.basename(path)} can\'t be shown: {e}') from None

        if header is None:
            raise RuntimeError(f'Could not open {path} on the cluster')

        extent, native_zoom = header
        layer.setCustomProperty(PATH_PROPERTY, path)
        layer.setCustomProperty(SOURCES_PROPERTY, json.dumps([path]))
        layer.setCustomProperty(NATIVE_ZOOM_PROPERTY, native_zoom)
        layer.setCustomProperty(EXTENT_PROPERTY, extent.asWktCoordinates())

        if name:
            layer.setName(f'{name}{TILE_LAYER_SUFFIX}')

        if data_layer is not None:
            data_layer.setCustomProperty(DATA_LAYER_PROPERTY, path)
            data_layer.removeCustomProperty(DATA_BANDS_PROPERTY) # styled again with the new file's stretch

            with self._no_default_stretch():
                data_layer.setDataSource(client.file_source(self._token(), path), name or data_layer.name(), data_layer.providerType())

        self._redraw_tile_layer(layer) # a new version, so no cached tiles of the old file are shown
        self._style_data_layer(layer)

    def listen_for_connection(self, callback):
        """callback() runs after each login, once the data layers are reopened (until then, those of a reopened project can't be read)."""

        if callback not in self.connection_listeners:
            self.connection_listeners.append(callback)

    def stop_listening(self, callback):
        if callback in self.connection_listeners:
            self.connection_listeners.remove(callback)

    def can_browse_folders(self):
        """Whether browse_for_folder can be used: RemoteRaster is hosted by the calling plugin's gateway, so it browses that plugin's login."""

        return runtime.hosted_url is not None

    def browse_for_folder(self, parent, start_path='', title=None, hint=None, styles=None):
        """
        Lets the user choose a cluster folder in the remote file browser (folders only, with New folder), over the hosting plugin's connection,
        e.g. GeoLABEL's base directory while it logs in. Returns the folder, or None if cancelled. title, hint, styles: see ClusterFileDialog.
        Raises RuntimeError if RemoteRaster isn't hosted, or the hosting plugin isn't logged in yet: it would otherwise browse another login.
        """

        if not self.can_browse_folders():
            raise RuntimeError('RemoteRaster isn\'t using GeoLABEL\'s gateway (e.g. it was reloaded since GeoLABEL\'s gateway started)')

        status = client.get('/status', timeout=10)

        if 'error' in status:
            raise RuntimeError(f'RemoteRaster couldn\'t reach GeoLABEL\'s gateway: {status["error"]}')

        if not status.get('borrowed'):
            raise RuntimeError('GeoLABEL\'s cluster connection hasn\'t been lent to RemoteRaster yet')

        dialog = ClusterFileDialog(parent, start_path, folders_only=True, title=title, hint=hint, styles=styles)

        return dialog.chosen_folder() if dialog.exec() == QDialog.DialogCode.Accepted and not self.is_unloaded else None

    def _browse_for_workdir(self):
        """Lets the user pick the working folder in the remote file browser (folders only) and puts it in the prompt's field, to submit or add to."""

        # Opens at the typed folder, or its nearest parent that exists. For the default working folder the gateway has already found that (before
        # the first login it doesn't exist), saving a failed listing
        typed = self.prompt_input.text().strip()
        start = self.workdir_prompt.get('browse_from', typed) if typed == self.workdir_prompt.get('default') else typed
        dialog = ClusterFileDialog(self.iface.mainWindow(), start, folders_only=True)

        if dialog.exec() and self.awaiting_workdir and not self.is_unloaded: # not if Disconnect was clicked meanwhile
            self.prompt_input.setText(dialog.chosen_folder())
            self.prompt_input.setFocus()

    # ADDING RASTERS #
    def _on_add_clicked(self):
        if self._connected():
            self._open_file_dialog()
        else:
            self._log_in_then(self._open_file_dialog)

    def _open_file_dialog(self, group=None, on_added=None):
        """group, on_added: see add_rasters. Without them, layers go to the top of the root."""

        # Opens at once: the browser lists the folder itself, showing entries as they come (a big folder, over a slow link, can take a while)
        dialog = ClusterFileDialog(self.iface.mainWindow(), self._project_value('last_path'))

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
                added = self._add_mosaic(dialog.selected_paths(), dialog.selected_zips(), dialog.merged_name(), dialog.selected_nodata(),
                                         set(dialog.missing_codecs))
            else:
                zip_tiffs, errors = self._zip_tiffs(dialog.selected_zips())
                paths = dialog.selected_paths() + zip_tiffs
                added = self._add_copies(paths, dialog.selected_nodata(), errors, self._usable_in_place(dialog, paths), dialog.missing_codecs)

            if self.is_unloaded or not added:
                return

            progress = self._progress_reporter(self.task_progress_bar, self.task_status_label)
            layers = []

            for number, item in enumerate(added, start=1): # each reads its raster's header through the gateway
                progress(number - 1, len(added), f'Adding layers: {number - 1} of {len(added)} done' if len(added) > 1 else f'Adding {item[0]}...')
                name, path, sources = item
                layer = self._add_layer(name, path, sources, dialog.band_choices.get(MOSAIC_KEY if dialog.merge_selected() else sources[0]), group)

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
            self._ask_for_tile_server()

        if on_added is not None:
            on_added([data_layer for data_layer in map(self._data_layer_of, layers) if data_layer is not None])

    def _copy_path(self, path):
        """Where a TIFF's COG copy goes: named after the TIFF, prefixed with a hash of its full path, so any project reuses it and names never collide."""

        digest = hashlib.sha1(path.encode()).hexdigest()[:10]
        name = posixpath.basename(path)

        return f'{self.connection["workdir"]}/cogs/{digest}_{posixpath.splitext(name)[0]}.tif'

    def _make_copies(self, paths, nodata, reencode=()):
        """
        COG copies of TIFFs: current copies are reused without a job; the others get one job each, all in parallel. Returns ({path: copy}, [errors]).
        TIFFs in zips get two: extracting one runs on one core whatever the job has, so it's a 1-CPU job (EXTRACT_RESOURCES) of its own, started
        with the other TIFFs' jobs; the members it leaves work for (all but COGs without a no data value) then get a job of a copy's size each.
        nodata: {path: no data value} chosen in the no data window. reencode: TIFFs converted even if they're COGs (their codec is one QGIS can't read).
        """

        copies = {path: self._copy_path(path) for path in paths}
        items = [{'source': path, 'copy': copy, 'nodata': nodata.get(path)} for path, copy in copies.items()]
        current = set(self._wait_for('Checking for existing COGs...', client.post, '/current_copies', {'items': items}).get('current', []))
        to_make = [path for path in paths if copies[path] not in current]
        errors = []

        if to_make:
            def args(path, extract=False):
                return {'src_path': path, 'dst_path': copies[path], 'nodata': nodata.get(path), 'reencode': path in reencode, 'extract': extract}

            from_zip = [path.startswith('/vsizip/') for path in to_make]
            outcomes = self._run_tasks('make_cog', [args(path, zipped) for path, zipped in zip(to_make, from_zip)],
                                       ('Extracting from zip files and making cloud-optimized copies' if any(from_zip) and not all(from_zip)
                                        else 'Extracting from zip files' if all(from_zip)
                                        else 'Making a cloud-optimized copy' if len(to_make) == 1 else 'Making cloud-optimized copies'),
                                       [posixpath.basename(path) for path in to_make],
                                       {**COPY_RESOURCES, 'job_resources': [EXTRACT_RESOURCES if zipped else {} for zipped in from_zip]})

            if self.is_unloaded:
                return {}, []

            # Extracted members whose copy is still to be made (a result of None): converted, or given their no data value's mask, from the extract
            extracted = [path for path, outcome in zip(to_make, outcomes) if path.startswith('/vsizip/') and 'result' in outcome and outcome['result'] is None]

            if extracted:
                second = self._run_tasks('make_cog', [args(path) for path in extracted],
                                         'Making a cloud-optimized copy' if len(extracted) == 1 else 'Making cloud-optimized copies',
                                         [posixpath.basename(path) for path in extracted], COPY_RESOURCES)

                if self.is_unloaded:
                    return {}, []

                outcomes = [second[extracted.index(path)] if path in extracted else outcome for path, outcome in zip(to_make, outcomes)]

            failed = [path for path, outcome in zip(to_make, outcomes) if 'error' in outcome]
            finished_anyway = set(self._wait_for('Checking the copies that failed...', client.post, '/current_copies', {'items': [item for item in items if item['source'] in failed]}).get('current', [])) if failed else set() # a job's result can be lost even when its copy was made

            for path, outcome in zip(to_make, outcomes):
                if 'error' in outcome and copies[path] not in finished_anyway:
                    client.log(f'Making a cloud-optimized copy of {path} failed: {outcome["error"]}', Qgis.Critical)
                    errors.append(f'{posixpath.basename(path)}: {outcome["error"]}')
                    copies.pop(path)

        return copies, errors

    def _add_copies(self, paths, nodata, errors=(), in_place=(), reencode=()):
        """
        TIFFs to show one by one: those in in_place as they are, the others as COG copies (made if needed; see _make_copies for reencode).
        Returns [(layer name, path shown, [original])], in the given order.
        """

        if not paths:
            self._show_message('\n'.join(errors))
            return []

        to_copy = [path for path in paths if path not in in_place]
        copies, copy_errors = self._make_copies(to_copy, nodata, reencode) if to_copy else ({}, [])
        shown = {**{path: path for path in paths if path in in_place}, **copies}
        errors = list(errors) + [f'{error} (not added)' for error in copy_errors]
        self._show_message('\n'.join(errors))

        return [(posixpath.splitext(posixpath.basename(path))[0], shown[path], [path]) for path in paths if path in shown]

    @staticmethod
    def _usable_in_place(dialog, paths):
        """
        The TIFFs to show as they are, without a COG copy: COGs already (see _read_declared_nodata), not inside a zip (a TIFF in a zip is always copied;
        see check_merge_sources), whose no data value stays as it is: they declare one, so they weren't asked, or they declare none and none was
        chosen. A copy would only add an internal mask of the no data value, and the tile server applies the every-band rule itself.
        """

        return {path for path in paths if dialog.is_cog.get(path) and not path.startswith('/vsizip/') and dialog.nodata_values.get(path) is None
                and path not in dialog.missing_codecs} # QGIS couldn't open their data layer

    def _add_mosaic(self, tiff_paths, zip_paths, name, nodata, must_copy=()):
        """
        Merges TIFFs, and the TIFFs in zip files, into a mosaic VRT, mosaics/<name>.vrt: a small file that places each TIFF, so no merged copy of the pixels
        is written. TIFFs that are already COGs (and not compressed inside a zip) are used in place; the others get a COG copy first. Where TIFFs overlap,
        the later one in name order wins. The mosaic declares no no data value: a mask marks its no data pixels (see write_mosaic_vrt). An existing mosaic of that name is reused.
        must_copy: TIFFs QGIS's GDAL can't read (a missing codec), copied even if they're COGs, so QGIS can open the mosaic's data layer.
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

        in_place = {path: in_place and path not in must_copy for path, in_place in outcome['result'].items()} # {path: whether it can be used in place}
        copies, copy_errors = self._make_copies([path for path in paths if not in_place[path]], nodata, must_copy)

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
        A GDAL dataset's bands for the band window: {'labels': ['1 – Red', '4 – NIR', ...], 'types': ['red', ..., 'undefined'], 'descriptions', 'needs_choice', 'mask'}.
        needs_choice: whether the default bands (see suggested_bands) are only a guess, so the band window opens when the raster is added:
        - 4 or more bands, unless they're red, green, blue (marked so, in that order) and alpha: e.g. R, G, B, NIR, or unmarked bands with alpha;
        - 3 bands not marked red, green, blue in that order: unmarked ones may be e.g. elevation, slope and aspect, and marked ones may be in
          another order or include NIR or alpha. RGB TIFFs written without saying so (rasterio's default reports gray, undefined, undefined) are asked about too;
        - 2 bands, the second not alpha: only band 1 would be drawn, and band 2 never seen.
        mask: whether it has a mask of its own (an internal one, e.g. a JPEG TIFF's, or a mosaic VRT's MaskBand), not one from an alpha band or a no data value.
        """

        from osgeo import gdal

        labels, types, descriptions, alpha = [], [], [], []

        for number in range(1, dataset.RasterCount + 1):
            band = dataset.GetRasterBand(number)
            interpretation = band.GetColorInterpretation()
            name = band.GetDescription() or ('' if interpretation in (gdal.GCI_Undefined, gdal.GCI_GrayIndex) else gdal.GetColorInterpretationName(interpretation))
            labels.append(f'{number} – {name}' if name else str(number))
            types.append(gdal.GetColorInterpretationName(interpretation).lower()) # e.g. red, alpha, undefined
            descriptions.append(band.GetDescription())
            alpha.append(interpretation == gdal.GCI_AlphaBand)

        if len(labels) >= 4:
            needs_choice = types[:3] != ['red', 'green', 'blue'] or not all(alpha[3:])
        elif len(labels) == 3:
            needs_choice = types != ['red', 'green', 'blue']
        else:
            needs_choice = len(labels) == 2 and not alpha[1]

        mask = dataset.GetRasterBand(1).GetMaskFlags() == gdal.GMF_PER_DATASET if dataset.RasterCount else False

        return {'labels': labels, 'types': types, 'descriptions': descriptions, 'needs_choice': needs_choice, 'mask': mask}

    def _read_declared_nodata(self, paths, progress):
        """
        The no data value each TIFF declares, its bands, and whether it's a COG already, from its header (which must also give a CRS), read with QGIS's
        GDAL through the gateway rather than in a job, so Add doesn't wait for Slurm's queue. A header takes a round trip or two over SSH, so several
        are read at once. A COG, as for a mosaic's sources (check_merge_sources): tiled in blocks of at most 1024 pixels, with overviews down to at most
        1024 pixels; or at most 1024 pixels itself.
        TIFFs QGIS's GDAL can't open because its build lacks their compression codec (e.g. ZSTD, which the cluster's GDAL has) are read in a short
        cluster job instead (read_headers). They're never COGs to use in place: their tiles would work, but QGIS couldn't open their data layer.
        Returns ({path: no data value or None}, {path: _band_info}, {path: is a COG}, {path: error}, {path: missing codec}).
        """

        from osgeo import gdal

        token = self._token()

        class MissingCodec(Exception):
            pass

        def missing_codec(message):
            match = re.search(r'missing codec (\w+)', message or '') # GDAL's "Cannot open TIFF file due to missing codec ZSTD."

            return MissingCodec(match.group(1)) if match else None

        def read(path):
            # No sidecar files (.ovr, .msk, .aux.xml), as the tile server reads it: overviews only in a .ovr don't make it a COG to use in place,
            # since its tiles would be drawn without them. Set for this thread only (sibling_files=[] is taken as "unknown", not "none")
            gdal.SetThreadLocalConfigOption('GDAL_DISABLE_READDIR_ON_OPEN', 'EMPTY_DIR')

            try: # QGIS turns on GDAL exceptions, but not every caller's GDAL raises
                dataset = gdal.OpenEx(client.gdal_source(token, path), gdal.OF_RASTER | gdal.OF_READONLY)
            except RuntimeError as e:
                raise missing_codec(str(e)) or e from None
            finally:
                gdal.SetThreadLocalConfigOption('GDAL_DISABLE_READDIR_ON_OPEN', None)

            if dataset is None:
                raise missing_codec(gdal.GetLastErrorMsg()) or RuntimeError(gdal.GetLastErrorMsg() or 'GDAL could not open it')

            srs = dataset.GetSpatialRef()

            if srs is None or srs.IsLocal(): # caught here, before a copy is made that couldn't be shown
                raise ValueError('it has no coordinate reference system, so it can\'t be placed on the map')

            band = dataset.GetRasterBand(1)
            width, height = dataset.RasterXSize, dataset.RasterYSize
            block_width, block_height = band.GetBlockSize()
            tiled = block_height > 1 and block_width < width and max(block_width, block_height) <= 1024
            num_overviews = band.GetOverviewCount()
            coarsest = band.GetOverview(num_overviews - 1) if num_overviews else None
            coarsest_size = max(coarsest.XSize, coarsest.YSize) if coarsest is not None else max(width, height)
            is_cog = max(width, height) <= 1024 or (tiled and coarsest_size <= 1024)

            return band.GetNoDataValue(), self._band_info(dataset), is_cog

        values, band_info, is_cog, errors, codecs = {}, {}, {}, {}, {}
        progress(0, len(paths), f'Inspecting TIFFs: 0 of {len(paths)}')

        with ThreadPoolExecutor(max_workers=min(len(paths), 16)) as pool:
            futures = {pool.submit(read, path): path for path in paths}

            while not all(future.done() for future in futures): # QGIS keeps drawing meanwhile
                QApplication.processEvents()
                time.sleep(0.02)

                if self.is_unloaded:
                    return values, band_info, is_cog, errors, codecs

                done = sum(future.done() for future in futures)
                progress(done, len(paths), f'Inspecting TIFFs: {done} of {len(paths)}')

        for future, path in futures.items():
            try:
                values[path], band_info[path], is_cog[path] = future.result()
            except MissingCodec as e:
                codecs[path] = str(e)
            except Exception as e:
                errors[path] = str(e)

        if codecs:
            names = ', '.join(sorted(set(codecs.values())))
            summary = (f'Reading {len(codecs)} TIFF header{"s" if len(codecs) > 1 else ""} on the cluster (compressed with {names}, which this QGIS '
                       f'can\'t read)')
            outcome = client.run_tasks('read_headers', [{'paths': list(codecs)}], progress, summary, **PREVIEW_RESOURCES)[0]

            if self.is_unloaded:
                return values, band_info, is_cog, errors, codecs

            for path in codecs:
                header = outcome.get('result', {}).get(path) or {'error': outcome.get('error', 'its header was not read')}

                if 'error' in header:
                    errors[path] = header['error']
                else:
                    values[path], band_info[path], is_cog[path] = header['nodata'], header['bands'], False # always copied (see above)

        return values, band_info, is_cog, errors, codecs

    def _check_nodata(self, dialog):
        """
        Runs after Add is clicked in the file browser, which has closed. Reads the no data values the selected TIFFs (and the TIFFs in selected zips)
        declare, through the gateway, then previews the TIFFs it would ask about (see _asks_for_nodata), one short job each, all in parallel, and opens the no data window for them,
        so their no data values are chosen before their copies or mosaic are made. Progress shows in the panel.
        Returns whether to go ahead; otherwise (a TIFF couldn't be read or previewed, or the no data window was cancelled) the file browser is shown again,
        with any errors in red.
        """

        self.panel.setVisible(True)
        progress = self._progress_reporter(self.task_progress_bar, self.task_status_label)
        self.busy = True # the panel's buttons are disabled meanwhile
        self._update_buttons()
        dialog.show_check_status('')

        try:
            progress(0, 0, 'Listing the TIFFs in the zip files...' if dialog.selected_zips() else 'Inspecting TIFFs...')
            zip_tiffs, errors = self._zip_tiffs(dialog.selected_zips())
            paths = dialog.selected_paths() + zip_tiffs
            dialog.checked_paths = paths
            unread = [path for path in paths if path not in dialog.declared_nodata]

            if unread: # each TIFF's header is read once per file browser (a second Add reuses it)
                values, band_info, is_cog, read_errors, codecs = self._read_declared_nodata(unread, progress)

                if self.is_unloaded:
                    return False

                dialog.declared_nodata.update(values)
                dialog.band_info.update(band_info)
                dialog.is_cog.update(is_cog)
                dialog.missing_codecs.update(codecs)

                for path, error in read_errors.items():
                    client.log(f'Reading {path} failed: {error}', Qgis.Critical)
                    errors.append(f'{posixpath.basename(path)} can\'t be added: {error}')

            # Not asked about: TIFFs chosen for on an earlier Add (then cancelled), ones whose no data value was chosen when their copy, or the mosaic, was
            # made, and ones with an alpha band, whose alpha 0 already marks no data (an opaque fill can still be set later, from the layer's menu)
            settled = self._nodata_settled(dialog, paths)
            missing = [path for path in paths if self._asks_for_nodata(dialog, path) and path not in dialog.nodata_values and path not in settled]
            to_preview = [path for path in missing if path not in dialog.previews]

            if to_preview and not errors:
                outcomes = client.run_tasks('preview_tiff', [{'path': path} for path in to_preview], progress,
                                            'Making preview' if len(to_preview) == 1 else 'Making previews',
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
            dialog.show_check_status('\n'.join(errors))
            return False

        if not missing:
            return True

        # A fill's pixel value found along each TIFF's edges, if any, is shown as a hint, not chosen; Cancel goes back to the file browser
        previews = {path: dialog.previews[path] for path in missing}
        picker = NodataPickerDialog(self.iface.mainWindow(), previews)

        if picker.exec() != QDialog.DialogCode.Accepted:
            return False

        dialog.nodata_values.update(picker.values)

        return True

    @staticmethod
    def _asks_for_nodata(dialog, path):
        """
        Whether the no data window would ask about a TIFF whose header was read: it declares no no data value, and has no alpha band or mask of its own.
        With an alpha band, alpha 0 is no data already (the every-band rule leaves alpha out), which is how RGBA rasters usually mark their fill.
        With a mask (e.g. a JPEG TIFF's, whose lossy fill a no data value couldn't mark, or a RemoteRaster mosaic's), its no data is marked already, and a
        no data value chosen for a mosaic would mean a COG copy of all of it.
        """

        bands = dialog.band_info.get(path, {})

        return (path in dialog.declared_nodata and dialog.declared_nodata[path] is None and 'alpha' not in bands.get('types', [])
                and not bands.get('mask'))

    def _nodata_settled(self, dialog, paths):
        """
        The TIFFs whose no data value was already chosen: those with a COG copy made from them as they are now (its no data value is kept when it's
        reused), and, when merging into a mosaic that already exists, all of them (it's reused as it is). Asked once per file browser.
        Only TIFFs that would be asked are looked up (see _asks_for_nodata), and not COGs that can be used in place, which don't use a copy.
        """

        if dialog.merge_selected():
            vrt_path = f'{self.connection["workdir"]}/mosaics/{dialog.merged_name()}.vrt'

            if self._wait_for(f'Checking for an existing mosaic named {dialog.merged_name()}...', client.get, '/exists', path=vrt_path).get('exists'):
                return set(paths)

        in_place = {path for path in paths if dialog.is_cog.get(path) and not path.startswith('/vsizip/') and path not in dialog.missing_codecs}
        unknown = [path for path in paths if self._asks_for_nodata(dialog, path) and path not in in_place and path not in dialog.copied]

        if unknown:
            items = [{'source': path, 'copy': self._copy_path(path), 'nodata': None} for path in unknown]
            current = set(self._wait_for('Checking for existing COG copies...', client.post, '/current_copies',
                                         {'items': items, 'made_from_source_only': True}).get('current', []))
            dialog.copied.update({path: self._copy_path(path) in current for path in unknown})

        return {path for path in paths if dialog.copied.get(path)}

    def _choose_bands(self, dialog):
        """
        Runs after the no data check: rasters whose default bands are only a guess (see _band_info; e.g. multispectral) open the band window, since
        bands 1-3 as RGB would only be a guess; a mosaic gets one choice for all its TIFFs, which share their bands. Uses the bands read in the check.
        Returns whether to go ahead; Cancel shows the file browser again, like the no data window.
        """

        paths = [path for path in dialog.checked_paths if path in dialog.band_info]

        if dialog.merge_selected():
            first = next((path for path in sorted(paths, key=posixpath.basename) if dialog.band_info[path]['needs_choice']), None)
            rasters = {MOSAIC_KEY: {'name': dialog.merged_name(), **dialog.band_info[first]}} if first else {}
        else:
            rasters = {path: {'name': posixpath.basename(path), **dialog.band_info[path]} for path in paths if dialog.band_info[path]['needs_choice']}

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

        current = tuple(int(band) for band in self._bands_of(layer).split(',') if band.strip().isdigit())
        picker = BandPickerDialog(self.iface.mainWindow(), {path: {'name': name, **info}}, {path: current} if current else None)

        if picker.exec() != QDialog.DialogCode.Accepted or self.is_unloaded or picker.values[path] == current:
            return

        layer.setCustomProperty(BANDS_PROPERTY, ','.join(str(band) for band in picker.values[path]))
        self._redraw_tile_layer(layer)
        self._style_data_layer(layer)
        self._show_message(f'{name} shows {format_bands(picker.values[path])}.', error=False)

    # LAYERS #
    def _tile_source(self, path, version, native_zoom, bands=''):
        """
        XYZ data source of a tile layer, encoded the way QGIS encodes its own XYZ connections. `version` changes the URL so old tiles aren't reused.
        native_zoom: the zoom level matching the raster's resolution; the layer goes on to MAX_ZOOM.
        bands: e.g. "4,3,2" (as RGB) or "4", or empty for the default.
        """

        uri = QgsDataSourceUri()
        uri.setParam('type', 'xyz')
        uri.setParam('url', f'{client.tile_server_url()}/tiles/{self._token()}/{{z}}/{{x}}/{{y}}?path={quote(path, safe="/")}&bands={bands}&native_zoom={native_zoom}&v={version}')
        uri.setParam('zmin', '0')
        uri.setParam('zmax', str(MAX_ZOOM))

        return bytes(uri.encodedUri()).decode()

    @staticmethod
    def _bands_of(layer):
        """A tile layer's chosen bands, e.g. "4,3,2", or '' for the default. An empty property can come back as None (e.g. from a saved project)."""

        return str(layer.customProperty(BANDS_PROPERTY) or '')

    def _layer_tile_source(self, layer):
        """A tile layer's data source, rebuilt from its properties (with this user's token)."""

        return self._tile_source(layer.customProperty(PATH_PROPERTY), layer.customProperty(VERSION_PROPERTY, 0), layer.customProperty(NATIVE_ZOOM_PROPERTY, 22),
                                 self._bands_of(layer))

    def _redraw_tile_layer(self, layer):
        """Rebuilds a tile layer's URL with a new version, so QGIS fetches new tiles rather than showing cached ones."""

        layer.setCustomProperty(VERSION_PROPERTY, int(layer.customProperty(VERSION_PROPERTY, 0)) + 1)
        layer.setDataSource(self._layer_tile_source(layer), layer.name(), 'wms')
        layer.triggerRepaint()
        self._update_backdrop(layer)

    def _header(self, path):
        """
        A cluster raster's footprint in EPSG:4326 and the Web Mercator zoom level whose tile pixels match its resolution (tiles are PNG from it on),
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
        transform = osr.CoordinateTransformation(srs, wgs84)

        if hasattr(transform, 'TransformBounds'):
            west, south, east, north = transform.TransformBounds(x_min, y_min, x_max, y_max, 21)
        else: # GDAL before 3.4: the bounds of 21 points along each edge, as TransformBounds does (without its handling of the antimeridian)
            steps = [index / 20 for index in range(21)]
            edges = [(x_min + (x_max - x_min) * step, y) for step in steps for y in (y_min, y_max)] + [(x, y_min + (y_max - y_min) * step) for step in steps for x in (x_min, x_max)]
            points = transform.TransformPoints(edges)
            west, east = min(point[0] for point in points), max(point[0] for point in points)
            south, north = min(point[1] for point in points), max(point[1] for point in points)
        extent = QgsRectangle(west, south, east, north)
        resolution = abs(x_res) * (111320 if srs.IsGeographic() else srs.GetLinearUnits()) # to meters (at the equator for degrees)
        native_zoom = max(0, min(MAX_ZOOM, math.ceil(math.log2(156543.03392 * math.cos(math.radians(extent.center().y())) / max(resolution, 1e-6)))))

        return extent, native_zoom

    def _add_layer(self, name, path, sources, bands=None, group=None):
        """
        Adds a tile layer for a cluster raster (a COG copy, a COG used in place, or a mosaic VRT), at the top of `group`, or of the Layers panel's root.
        Its native zoom level and footprint come from the raster's header, read once through the gateway. bands: chosen in the band window, if any.
        """

        try:
            header = self._header(path)
        except ValueError as e:
            self._show_message(f'Could not add {name}: {e}.')
            return None

        if header is None:
            self._show_message(f'Could not open {name} on the cluster ({path}).')
            return None

        extent, native_zoom = header
        bands_text = ','.join(str(band) for band in bands) if bands else ''
        # A version of its own, not 0: tiles are reused from QGIS's disk cache, so a new layer for the same file (e.g. added again with another no
        # data value, or a mosaic rebuilt under the same name) mustn't share URLs with an earlier one
        version = time.time_ns() // 1000
        layer = QgsRasterLayer(self._tile_source(path, version, native_zoom, bands_text), f'{name}{TILE_LAYER_SUFFIX}', 'wms')

        if not layer.isValid():
            self._show_message(f'Could not create a tile layer for {name}.')
            return None

        layer.setCustomProperty(PATH_PROPERTY, path)
        layer.setCustomProperty(SOURCES_PROPERTY, json.dumps(sources))
        layer.setCustomProperty(VERSION_PROPERTY, version)
        layer.setCustomProperty(NATIVE_ZOOM_PROPERTY, native_zoom)
        layer.setCustomProperty(BANDS_PROPERTY, bands_text)
        layer.setCustomProperty(EXTENT_PROPERTY, extent.asWktCoordinates())
        self.project.addMapLayer(layer, False)
        node = (group or self.project.layerTreeRoot()).insertLayer(0, layer) # not in whichever group is selected in the Layers panel
        self._register_layer(layer)

        if not self.tile_server_ready: # shown once the tile server runs
            layer.setCustomProperty(HIDDEN_PROPERTY, True)
            node.setItemVisibilityChecked(False)

        self._update_backdrop(layer)

        return layer

    # BACKDROPS #
    # QGIS's XYZ layers draw stretched lower-zoom tiles only in preview renders, so after a zoom the map was blank until the new tiles arrived (several
    # seconds over a slow SSH connection). Under each tile layer lies its backdrop: the whole raster, small (the tile server's /backdrop), drawn like
    # its tiles, from a file on this computer, so QGIS draws it at once at any zoom, blurred, until the tiles cover it. It's hidden from the Layers
    # panel (a private layer) and follows its tile layer: just below it, switched on and off with it, and removed with it. It's switched off while
    # the tile layer is partly transparent: under it, the backdrop would show through, and the layers below would show through less than set.

    def _backdrops(self):
        return [layer for layer in self.project.mapLayers().values() if layer.customProperty(BACKDROP_PROPERTY)]

    def _backdrop_of(self, layer):
        return next((backdrop for backdrop in self._backdrops() if backdrop.customProperty(BACKDROP_PROPERTY) == layer.id()), None)

    def _backdrop_key(self, layer):
        """Names what a tile layer's backdrop shows: the cluster, the raster, its bands and the tile layer's version (new with each look)."""

        what = f'{self._project_value("host")}|{layer.customProperty(PATH_PROPERTY)}|{self._bands_of(layer)}|{layer.customProperty(VERSION_PROPERTY, 0)}'

        return hashlib.sha1(what.encode()).hexdigest()[:20]

    def _update_backdrop(self, layer):
        """
        Gives a tile layer the backdrop of its current look: from this computer if it was downloaded before, otherwise downloaded from the tile server
        in the background (so needs it running). A backdrop of an earlier look (other bands or no data value) is removed at once, as it would show wrong colors.
        """

        key = self._backdrop_key(layer)
        backdrop = self._backdrop_of(layer)

        if backdrop is not None:
            if backdrop.customProperty(BACKDROP_KEY_PROPERTY) == key:
                return

            self._remove_backdrop(backdrop)

        file_path = os.path.join(BACKDROP_DIR, f'{key}.tif')

        if os.path.exists(file_path):
            self._show_backdrop(layer.id(), key, {'file': file_path})
            return

        if not self.tile_server_ready or key in self.backdrop_calls:
            return

        call = client.BackgroundCall(client.save_backdrop, self._token(), layer.customProperty(PATH_PROPERTY), self._bands_of(layer), file_path)
        call.finished.connect(lambda result, layer_id=layer.id(), key=key: self._show_backdrop(layer_id, key, result))
        self.backdrop_calls[key] = call
        call.start()

    def _show_backdrop(self, layer_id, key, result):
        """Adds a downloaded backdrop under its tile layer, unless that layer has gone or changed its look meanwhile."""

        self.backdrop_calls.pop(key, None)

        if self.is_unloaded:
            return

        layer = self.project.mapLayer(layer_id)

        if 'error' in result:
            client.log(f'Could not download the backdrop of {self._raster_name(layer) if layer else "a raster"}: {result["error"]}', Qgis.Warning)
            return

        if layer is None or self._backdrop_key(layer) != key or self._backdrop_of(layer) is not None:
            return

        node = self.project.layerTreeRoot().findLayer(layer.id())

        if node is None:
            return

        with self._no_default_stretch(): # already drawn for display: shown as it is
            backdrop = QgsRasterLayer(result['file'], f'{self._raster_name(layer)} (backdrop)', 'gdal')

        if not backdrop.isValid():
            client.log(f'Could not open the backdrop of {self._raster_name(layer)} ({result["file"]})', Qgis.Warning)
            return

        backdrop.setFlags(QgsMapLayer.LayerFlags(QgsMapLayer.Private)) # hidden from the Layers panel, Identify and searches
        backdrop.resampleFilter().setZoomedInResampler(QgsBilinearRasterResampler()) # smooth rather than blocky when enlarged
        backdrop.setCustomProperty(BACKDROP_PROPERTY, layer.id())
        backdrop.setCustomProperty(BACKDROP_KEY_PROPERTY, key)
        self.project.addMapLayer(backdrop, False)
        parent = node.parent()
        parent.insertLayer(parent.children().index(node) + 1, backdrop).setItemVisibilityChecked(self._shows_backdrop(layer, node))
        self._watch_opacity(layer)

    def _shows_backdrop(self, layer, node):
        """Whether a tile layer's backdrop should be drawn: the layer is switched on and fully opaque."""

        renderer = layer.renderer()

        return node.itemVisibilityChecked() and (renderer is None or renderer.opacity() >= 1)

    def _watch_opacity(self, layer):
        """Switches a tile layer's backdrop when its opacity changes: set in its Properties (a new renderer) or by code (opacityChanged)."""

        key = (layer.id(), sip.unwrapinstance(layer)) # the object too: a project opened again has new layers with the same IDs

        if key in self.watched_layers:
            return

        self.watched_layers.add(key)
        layer.rendererChanged.connect(lambda layer_id=layer.id(): self._sync_backdrop(layer_id))
        layer.opacityChanged.connect(lambda _opacity, layer_id=layer.id(): self._sync_backdrop(layer_id))

    def _sync_backdrop(self, layer_id):
        """Switches a tile layer's backdrop on or off to match it (see _shows_backdrop)."""

        layer = self.project.mapLayer(layer_id)

        if self.is_unloaded or layer is None:
            return

        backdrop = self._backdrop_of(layer)
        root = self.project.layerTreeRoot()
        node = root.findLayer(layer.id())
        backdrop_node = root.findLayer(backdrop.id()) if backdrop is not None else None

        if node is not None and backdrop_node is not None and backdrop_node.itemVisibilityChecked() != self._shows_backdrop(layer, node):
            backdrop_node.setItemVisibilityChecked(self._shows_backdrop(layer, node))

    def _remove_backdrop(self, backdrop):
        """Removes a backdrop layer and its file."""

        file_path = backdrop.source()
        self.project.removeMapLayer(backdrop.id())

        if os.path.dirname(os.path.abspath(file_path)) == os.path.abspath(BACKDROP_DIR):
            try:
                os.remove(file_path)
            except OSError:
                pass

    def _schedule_backdrop_placing(self, *_):
        """After layers are moved or removed: once QGIS is done, backdrops are moved back under their tile layers (see _place_backdrops)."""

        if not self.placing_backdrops and not self.is_unloaded:
            self.placing_backdrops = True
            QTimer.singleShot(0, self._place_backdrops)

    def _place_backdrops(self):
        """Puts each backdrop just below its tile layer, in the same group (the user may have moved the tile layer), and removes those whose tile layer is gone."""

        self.placing_backdrops = False

        if self.is_unloaded:
            return

        root = self.project.layerTreeRoot()

        for backdrop in self._backdrops():
            layer = self.project.mapLayer(backdrop.customProperty(BACKDROP_PROPERTY))
            node = root.findLayer(layer.id()) if layer is not None else None

            if node is None:
                self._remove_backdrop(backdrop)
                continue

            self._watch_opacity(layer) # e.g. a backdrop restored with a saved project
            backdrop_node = root.findLayer(backdrop.id())
            parent = node.parent()
            siblings = parent.children()
            index = siblings.index(node) + 1

            if backdrop_node is not None and index < len(siblings) and siblings[index] is backdrop_node:
                self._sync_backdrop(layer.id())
                continue

            # A new node first, then the old one removed: a layer left with no node in the Layers panel would be removed from the project
            parent.insertLayer(index, backdrop).setItemVisibilityChecked(self._shows_backdrop(layer, node))

            if backdrop_node is not None:
                backdrop_node.parent().removeChildNode(backdrop_node)

    def _on_visibility_changed(self, node):
        """A tile layer switched on or off: its backdrop too."""

        if not self.is_unloaded and isinstance(node, QgsLayerTreeLayer) and node.layer() is not None and node.layer().customProperty(PATH_PROPERTY):
            self._sync_backdrop(node.layer().id())

    def _register_layer(self, layer):
        path = layer.customProperty(PATH_PROPERTY) or layer.customProperty(DATA_LAYER_PROPERTY) or ''

        # Not Set no data for a mosaic: a no data value for the whole mosaic would hide real pixels equal to it in every TIFF, while its mask already marks
        # where each TIFF has data, by its own no data value (see write_mosaic_vrt)
        for key in ('zoom', 'bands', 'nodata', 'data'):
            if key != 'nodata' or not path.endswith('.vrt'):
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
        thread, which over SSH took minutes for a mosaic. Data layers are styled like their tiles instead, from the tile server's stretch (_style_data_layer).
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
        self._style_data_layer(layer)

    def _data_layer_of(self, layer):
        """A tile layer's data layer, or None."""

        path = layer.customProperty(PATH_PROPERTY)

        return next((other for other in self.project.mapLayers().values() if path and other.customProperty(DATA_LAYER_PROPERTY) == path), None)

    def _style_data_layer(self, layer):
        """
        Draws a tile layer's data layer like its tiles: the same bands, stretched between the same minimum and maximum (8-bit bands aren't), and one
        band in the same color map (gnuplot2). The tile server says how it draws them (/style), so QGIS doesn't compute statistics, which on the main
        thread froze QGIS for minutes for a mosaic (e.g. when its Properties were opened to change its bands). Needs the tile server, so it's done
        again once the tile server is ready; skipped if the data layer is already drawn for the tile layer's bands.
        """

        data_layer = self._data_layer_of(layer)
        bands = self._bands_of(layer)

        if data_layer is None or not self.tile_server_ready or data_layer.customProperty(DATA_BANDS_PROPERTY) == bands:
            return

        style = self._in_thread(client.tile_style, self._token(), layer.customProperty(PATH_PROPERTY), bands)

        if self.is_unloaded or 'error' in style:
            if not self.is_unloaded:
                client.log(f'Could not read how the tiles of {self._raster_name(layer)} are drawn, so its data layer keeps its look: {style["error"]}', Qgis.Warning)

            return

        renderer = self._data_renderer(data_layer, style)
        old = data_layer.renderer()

        if old is not None: # the raster's alpha band and the layer's opacity, as QGIS set them
            renderer.setAlphaBand(old.alphaBand())
            renderer.setOpacity(old.opacity())

        data_layer.setRenderer(renderer)
        data_layer.setCustomProperty(DATA_BANDS_PROPERTY, bands)
        data_layer.triggerRepaint()
        self.iface.layerTreeView().refreshLayerSymbology(data_layer.id())

    @staticmethod
    def _data_renderer(data_layer, style):
        """A QGIS renderer drawing a data layer as the tile server draws its tiles (style: the tile server's /style answer)."""

        provider = data_layer.dataProvider()
        indexes, rescales = style['indexes'], style['rescales']

        if len(indexes) >= 3:
            renderer = QgsMultiBandColorRenderer(provider, *indexes[:3])
            setters = (renderer.setRedContrastEnhancement, renderer.setGreenContrastEnhancement, renderer.setBlueContrastEnhancement)

            for band, limits, set_enhancement in zip(indexes, rescales or (), setters): # 8-bit: no stretch, as in the tiles
                enhancement = QgsContrastEnhancement(provider.dataType(band))
                enhancement.setContrastEnhancementAlgorithm(QgsContrastEnhancement.StretchToMinimumMaximum)
                enhancement.setMinimumValue(limits[0])
                enhancement.setMaximumValue(limits[1])
                set_enhancement(enhancement)

            return renderer

        # One band: the color map's colors spread evenly between the stretch's limits (0 to 255 for 8-bit, as the tiles map values directly)
        low, high = rescales[0] if rescales else (0, 255)
        colors = style['colormap']
        shader = QgsColorRampShader(low, high)
        # The older name works from QGIS 3.22 on; QGIS 4 may only have the newer one
        shader.setColorRampType(getattr(QgsColorRampShader, 'Interpolated', None) or Qgis.ShaderInterpolationMethod.Linear)
        shader.setColorRampItemList([QgsColorRampShader.ColorRampItem(low + (high - low) * index / (len(colors) - 1), QColor(*color))
                                     for index, color in enumerate(colors)])
        raster_shader = QgsRasterShader(low, high)
        raster_shader.setRasterShaderFunction(shader)
        renderer = QgsSingleBandPseudoColorRenderer(provider, indexes[0], raster_shader)
        renderer.setClassificationMin(low)
        renderer.setClassificationMax(high)

        return renderer

    def _use_copy_for_layer(self, layer, path, value):
        """
        Gives a COG shown in place a COG copy with the no data value chosen for it, and switches its tile layer (and data layer, if any) to the copy.
        An existing copy with that no data value is reused.
        """

        copies, errors = self._make_copies([path], {path: value})

        if self.is_unloaded:
            return

        if errors:
            self._show_message(f'Could not set the no data value of {self._raster_name(layer)}: {errors[0]}')
            return

        data_layer = self._data_layer_of(layer)
        layer.setCustomProperty(PATH_PROPERTY, copies[path])

        if data_layer is not None:
            data_layer.setCustomProperty(DATA_LAYER_PROPERTY, copies[path])

            with self._no_default_stretch():
                data_layer.setDataSource(client.file_source(self._token(), copies[path]), data_layer.name(), data_layer.providerType())

            data_layer.removeCustomProperty(DATA_BANDS_PROPERTY) # restyled with the copy's stretch, which leaves out its no data
            self._style_data_layer(layer)

        self._redraw_tile_layer(layer)
        self._show_message(f'{self._raster_name(layer)} now shows a cloud-optimized copy with no data value {format_nodata(value)}.', error=False)

    def _set_nodata_for_layer(self, layer):
        """Previews the raster, lets the user choose its no data value, and writes it on the cluster (rebuilding a copy's overviews). Not for mosaics (see _register_layer)."""

        if not self._connected():
            self._log_in_then(lambda: self._set_nodata_for_layer(layer), 'Log in to set the no data value.')
            return

        layer = self._tile_layer_of(layer) or layer
        path = layer.customProperty(PATH_PROPERTY)
        outcome = self._run_tasks('preview_tiff', [{'path': path}], 'Making preview', [self._raster_name(layer)], PREVIEW_RESOURCES)[0]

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

        if value is None:
            self._show_message('A raster\'s no data value can be changed but not removed.')
            return
        elif not path.startswith(f'{self.connection["workdir"]}/cogs/'): # a COG used in place: the original is never written to, so it gets a copy
            self._use_copy_for_layer(layer, path, value)
            return
        else:
            outcome = self._run_tasks('set_copy_nodata', [{'path': path, 'value': value}], 'Setting the no data value', [self._raster_name(layer)], COPY_RESOURCES)[0]

        if self.is_unloaded:
            return

        if 'error' in outcome:
            self._show_message(f'Could not set the no data value of {self._raster_name(layer)}: {outcome["error"]}')
            return

        from osgeo import gdal
        gdal.VSICurlPartialClearCache(client.file_url_prefix()) # the file changed, so GDAL's cached copy of it is stale
        self._redraw_tile_layer(layer)

        for other in self.project.mapLayers().values(): # its data layer reads the new no data value
            if other.customProperty(DATA_LAYER_PROPERTY) == path:
                other.dataProvider().reloadData()
                other.removeCustomProperty(DATA_BANDS_PROPERTY) # restyled with the new stretch, which leaves out the new no data
                other.triggerRepaint()

        self._style_data_layer(layer)

        self._show_message(f'No data value of {self._raster_name(layer)}: {format_nodata(value)}', error=False)

    # PROJECTS #
    def _on_project_read(self, *_):
        """A project with RemoteRaster layers opened: their URLs are rebuilt with this user's token, and they wait for the tile server (after logging in)."""

        layers = self._remote_layers()
        self.username_input.setText(self._project_value('username'))
        self.host_input.setText(self._project_value('host'))
        self.account_input.setText(self._project_value('account'))
        self.partition_input.setText(self._project_value('partition'))

        for backdrop in self._backdrops(): # saved with the project; made again once the tile server runs if its file isn't on this computer
            if not os.path.exists(backdrop.source()):
                self.project.removeMapLayer(backdrop.id())

        self._schedule_backdrop_placing() # the others follow their tile layers again (their opacity, and any move)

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
            self._ask_for_tile_server()
        else:
            self._log_in_then(None, f'This project has {len(layers)} remote raster{"s" if len(layers) > 1 else ""}. Log in to view '
                                    f'{"them" if len(layers) > 1 else "it"}.')

    def _reconnect_data_layers(self):
        """
        Reopens the data layers once logged in. Opened while the gateway was down or not yet connected (the plugin reloaded, or QGIS restarted with the
        project open), QGIS marks them unavailable and doesn't try again.
        """

        from osgeo import gdal

        gdal.VSICurlPartialClearCache(client.file_url_prefix()) # GDAL also remembers the failed requests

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
        self.account_input.setText('')
        self.partition_input.setText('')
        self._reset_tile_hours()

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
    def _tile_hours(self):
        return self.tile_hours_combo.currentData()

    def _on_tile_hours_changed(self, _index):
        """Choosing a job length starts the tile server with it."""

        if self._tile_hours() and not self.tile_server_ready and not self.tile_stream_running and self._connected():
            self._start_tile_server()

    def _reset_tile_hours(self):
        """Back to "Choose a job length...", for the next start."""

        self.tile_hours_combo.blockSignals(True)
        self.tile_hours_combo.setCurrentIndex(0)
        self.tile_hours_combo.blockSignals(False)
        self.tile_hours_combo.setEnabled(True)

    def _ask_for_tile_server(self):
        """
        There are rasters to show and no tile server: asks the user to choose its job length, which starts it (see _on_tile_hours_changed). It
        never starts on its own, so no cluster resources are held until the user asks for them.
        """

        if self.tile_server_ready or self.tile_stream_running:
            return

        self._reset_tile_hours()
        self.tile_status_label.setText('Choose a job length to start the tile server.')
        self.tile_status_label.setVisible(True)
        self._update_tile_box()

    def _on_tile_server_ended(self):
        """The tile server's job ended (e.g. at its time limit): its layers are switched off until a new one is started."""

        self.tile_server_ready = False
        self.tile_deadline = None
        self.countdown_timer.stop()
        self.sync_timer.stop()
        self.tile_timer_label.setText('')
        self.tile_timer_label.setVisible(False)
        self._hide_until_ready(self._remote_layers())
        self._ask_for_tile_server()
        self.tile_status_label.setText('The tile server job has ended. Choose a job length to start a new one.')

    def _start_tile_server(self):
        """Starts (or reconnects to) the tile server on the cluster in the background; progress shows in the panel."""

        if self.tile_stream_running:
            return

        self.tile_stream_running = True
        self.tile_hours_combo.setEnabled(False) # the job's length, until it ends
        self._update_tile_box()
        progress = self._progress_reporter(self.tile_progress_bar, self.tile_status_label)
        progress(0, 0, 'Starting the tile server...')
        self.tile_stream = client.NdjsonStream('/tile_server/start', {'hours': self._tile_hours()}) # kept so it isn't garbage collected

        def on_message(message):
            if self.is_unloaded:
                return

            if 'error' in message: # includes the end of the job's output, e.g. a Python traceback
                client.log(f'The tile server failed to start: {message["error"]}', Qgis.Critical)
                self.tile_progress_bar.setVisible(False)
                self._reset_tile_hours() # so a length can be chosen again to retry
                self.tile_status_label.setText(f'The tile server failed to start: {message["error"]}')
                self.tile_status_label.setVisible(True)
            elif message.get('tile_server'):
                client.log(f'Tile server job {message["job_id"]} is running')
                self.tile_awaiting_status = True # otherwise the box is blank until the job's partition and time left arrive
                self._on_tile_server_ready()
            elif message.get('preparing'): # e.g. "uploading the scripts...", while the cluster is prepared: a busy bar, as for tasks
                progress(0, 0, f'Starting the tile server: {message["step"]}')
            elif 'progress' in message:
                progress(message['progress'], message.get('total', 100), message['step'])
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

        for layer in self._remote_layers():
            self._update_backdrop(layer)

        for layer in self._remote_layers(): # data layers added while it wasn't running, or from a project saved before they were styled
            self._style_data_layer(layer)

            if self.is_unloaded:
                return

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

            if self.tile_server_ready and not status.get('running') and not status.get('state') and 'error' not in status: # gone from the queue
                self._end_tile_wait()
                self._on_tile_server_ended()
                return

            if status.get('running') and status.get('time_left_s') is not None:
                self.tile_deadline = time.time() + status['time_left_s']
                self.sync_timer.start(5 * 60 * 1000)
            else: # no time limit, or the status couldn't be read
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

        if not self.connection.get('connected') or self.tile_deadline is None:
            text = ''
        else:
            seconds_left = int(self.tile_deadline - time.time())

            if seconds_left <= 0:
                text = 'The tile server job has reached its time limit.'

                if self.sync_timer.interval() != 30 * 1000: # notice its end soon
                    self.sync_timer.start(30 * 1000)
            else:
                hours, minutes = divmod(seconds_left // 60, 60)
                where = f' on the {self.tile_where}' if self.tile_where else ''
                time_left = f'{hours} h {minutes:02d} min left' if seconds_left >= 60 else 'less than 1 min left'
                text = f'Tile server job {self.tile_job_id}{where}: {time_left}'

        self.tile_timer_label.setText(text)
        self.tile_timer_label.setVisible(bool(text))
