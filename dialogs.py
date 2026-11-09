"""
RemoteRaster's dialogs: browsing the cluster for TIFFs and zip files of TIFFs, choosing no data values from low-resolution previews, and choosing
which bands a raster shows.
"""

# IMPORTS #
from qgis.PyQt.QtCore import QTimer, Qt, pyqtSignal
from qgis.PyQt.QtGui import QColor, QImage, QPixmap
from qgis.PyQt.QtWidgets import (QAbstractItemView, QApplication, QComboBox, QDialog, QDialogButtonBox, QGridLayout, QGroupBox, QHBoxLayout, QLabel,
                                 QLineEdit, QListWidget, QListWidgetItem, QProgressBar, QPushButton, QRadioButton, QVBoxLayout)
import base64
import io
import math
import numpy as np
import os
import posixpath
import zlib

from . import client
from .style import (BOX_STYLE, BUTTON_STYLE, ERROR_STYLE, INPUT_STYLE, LIST_STYLE, PROGRESS_STYLE, SECONDARY_BUTTON_STYLE,
                    background_style)

# FUNCTIONS AND CLASSES #
def _format_size(num_bytes):
    """Human-readable decimal file size, e.g. 40 KB, 1.5 GB, 250 MB."""

    for unit in ('B', 'KB', 'MB', 'GB'):
        if num_bytes < 999.5: # values that would round up to 1000 move to the next unit
            break

        num_bytes /= 1000
    else:
        unit = 'TB'

    return f'{num_bytes:.0f} {unit}' if unit == 'B' or num_bytes >= 9.95 else f'{num_bytes:.1f} {unit}'

def _format_nodata(value):
    """A no data value as typed: 255, not 255.0."""

    if value is None:
        return 'none'

    return str(int(value)) if float(value).is_integer() else str(value)

def _format_band_types(preview):
    """Each band's type as the TIFF marks it, e.g. "1 red, 2 green, 3 blue, 4 alpha", with the TIFF's own band names in quotes ("4 unmarked 'NIR'")."""

    types = preview.get('band_types')

    if not types: # a preview made by an earlier version
        return 'not read'

    descriptions = preview.get('band_descriptions') or [None] * len(types)
    return ', '.join(f'{number} {"unmarked" if kind == "undefined" else kind}' + (f' \'{description}\'' if description else '')
                     for number, (kind, description) in enumerate(zip(types, descriptions), start=1))

def _decode_preview(preview):
    """The pixel values of a preview_tiff result: (bands, rows, columns)."""

    return np.load(io.BytesIO(zlib.decompress(base64.b64decode(preview['preview']))), allow_pickle=False)

def _nodata_pixels(data, value, alpha=None):
    """
    RemoteRaster's rule for no data pixels (as in the cluster's _valid_mask): alpha 0, or every band other than alpha equal to value (NaN matches NaN).
    alpha: the alpha band's position (from 0), if any.
    """

    bands = data if alpha is None else np.delete(data, alpha, axis=0)
    empty = data[alpha] == 0 if alpha is not None else np.zeros(data.shape[1:], dtype=bool)

    if value is None or not len(bands):
        return empty

    if isinstance(value, float) and math.isnan(value):
        return empty | np.all(np.isnan(bands), axis=0)

    return empty | np.all(bands == value, axis=0)

class _ClickableImage(QLabel):
    """Shows an image scaled up or down (nearest neighbor) and reports clicks in the image's own pixel coordinates."""

    clicked = pyqtSignal(int, int) # column, row

    def __init__(self, max_size=480):
        super().__init__()

        self.max_size = max_size
        self.scale = 1.0
        self.setAlignment(Qt.AlignmentFlag.AlignCenter)
        self.setCursor(Qt.CursorShape.CrossCursor)

    def set_image(self, image):
        screen = self.screen() if hasattr(self, 'screen') else QApplication.primaryScreen()
        size = min(self.max_size, screen.availableGeometry().height() - 320) # room for the text and buttons below it on small screens
        self.scale = max(size, 160) / max(image.width(), image.height())
        self.setPixmap(QPixmap.fromImage(image.scaled(round(image.width() * self.scale), round(image.height() * self.scale),
                                                      Qt.AspectRatioMode.KeepAspectRatio, Qt.TransformationMode.FastTransformation)))
        self.setFixedSize(self.pixmap().size())

    def mousePressEvent(self, event):
        position = event.position() if hasattr(event, 'position') else event.pos()
        self.clicked.emit(int(position.x() / self.scale), int(position.y() / self.scale))

class NodataPickerDialog(QDialog):
    """
    Shows a low-resolution preview of each TIFF and lets the user choose its no data value before its COG is made: clicking a pixel shows its values,
    and pixels matching the chosen value in every band are drawn as a checkerboard (they will be transparent and left out of the overviews).
    Each TIFF's value must be chosen (a number, or "none") before OK is enabled: the suggested value is only shown as a hint, since a wrong guess
    would make real pixels transparent in the copy.
    """

    def __init__(self, parent, previews, values=None):
        super().__init__(parent)
        self.setWindowTitle('No data values')
        self.setObjectName('nodataPickerDialog')
        self.setStyleSheet(background_style('nodataPickerDialog'))
        self.previews = previews # {path: preview_tiff result}
        self.values = dict(values or {}) # {path: no data value or None (chosen as none)}; TIFFs without an entry have no value chosen yet
        self.data = {path: _decode_preview(preview) for path, preview in previews.items()}
        self.current = None
        self.clicked_pixel = None
        layout = QHBoxLayout(self)
        layout.setSizeConstraint(QHBoxLayout.SizeConstraint.SetMinimumSize) # the dialog grows to fit each preview

        self.tiff_list = QListWidget()
        self.tiff_list.setFixedWidth(240)
        self.tiff_list.setTextElideMode(Qt.TextElideMode.ElideMiddle)
        self.tiff_list.setStyleSheet(LIST_STYLE)

        for path in previews:
            item = QListWidgetItem()
            item.setData(Qt.ItemDataRole.UserRole, path)
            self.tiff_list.addItem(item)

        self.tiff_list.currentItemChanged.connect(lambda item, _previous: self._show(item.data(Qt.ItemDataRole.UserRole)) if item else None)

        right = QVBoxLayout()
        self.image = _ClickableImage()
        self.image.clicked.connect(self._on_image_clicked)
        self.details_label = QLabel('') # explicit line breaks, not word wrap: wrapped labels make the dialog underestimate its height and overlap the preview
        self.pixel_label = QLabel('Click the preview to see a pixel\'s values.')
        self.use_pixel_button = QPushButton('Use this pixel\'s value')
        self.use_pixel_button.setEnabled(False)
        self.use_pixel_button.clicked.connect(self._use_clicked_pixel)
        pixel_layout = QHBoxLayout()
        pixel_layout.addWidget(self.pixel_label, 1)
        pixel_layout.addWidget(self.use_pixel_button)

        value_layout = QHBoxLayout()
        self.value_input = QLineEdit()
        self.value_input.setMinimumWidth(150)
        self.value_input.textChanged.connect(self._on_value_changed)
        self.all_button = QPushButton('Use for all TIFFs')
        self.all_button.setToolTip('Give every TIFF in this list this no data value')
        self.all_button.clicked.connect(self._use_for_all)
        value_layout.addWidget(QLabel('No data value:'))
        value_layout.addWidget(self.value_input)
        value_layout.addWidget(self.all_button)
        value_layout.addStretch()
        self.value_error_label = QLabel('')
        self.value_error_label.setStyleSheet(ERROR_STYLE)
        self.value_error_label.setVisible(False)
        rule_label = QLabel('A pixel is no data when every band equals this value (an alpha band is left out),\nor when its alpha is 0. '
                            'Type none for no value. No data pixels are drawn as a checkerboard.')

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        self.ok_button = buttons.button(QDialogButtonBox.StandardButton.Ok)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        self.value_input.setStyleSheet(INPUT_STYLE)
        self.ok_button.setStyleSheet(BUTTON_STYLE)

        for button in (self.use_pixel_button, self.all_button, buttons.button(QDialogButtonBox.StandardButton.Cancel)):
            button.setStyleSheet(SECONDARY_BUTTON_STYLE)

        right.addWidget(self.image, 0, Qt.AlignmentFlag.AlignCenter)
        right.addWidget(self.details_label)
        right.addLayout(pixel_layout)
        right.addLayout(value_layout)
        right.addWidget(self.value_error_label)
        right.addWidget(rule_label)
        right.addStretch()
        right.addWidget(buttons)
        layout.addWidget(self.tiff_list)
        layout.addLayout(right, 1)

        self.tiff_list.setVisible(len(previews) > 1)
        self.all_button.setVisible(len(previews) > 1)
        self._update_list()
        self.tiff_list.setCurrentRow(0)
        self._update_ok()

    def showEvent(self, event):
        super().showEvent(event)
        # On macOS a dialog opened from another modal dialog (the file browser) can be ordered behind it, leaving both unusable;
        # raised once the window system has placed it
        QTimer.singleShot(0, self._bring_to_front)

    def _bring_to_front(self):
        self.raise_()
        self.activateWindow()

    def _update_list(self):
        for row in range(self.tiff_list.count()):
            item = self.tiff_list.item(row)
            path = item.data(Qt.ItemDataRole.UserRole)
            item.setText(f'{posixpath.basename(path)}\n    no data: {_format_nodata(self.values[path]) if path in self.values else "not chosen"}')

    def _show(self, path):
        self.current = path
        self.clicked_pixel = None
        preview = self.previews[path]
        edges = ',  '.join(f'{"/".join(_format_nodata(v) for v in value)} ({f"{fraction:.0%}" if fraction >= 0.01 else "<1%"})' for value, fraction in preview['edge_values'][:3])
        self.details_label.setText(f'{posixpath.basename(path)}: {preview["width"]:,} × {preview["height"]:,} pixels, {preview["count"]} {preview["dtype"]} band{"s" if preview["count"] > 1 else ""}\n'
                                   f'CRS: {preview.get("crs") or "none"}\n'
                                   f'Bands: {_format_band_types(preview)}\n'
                                   f'No data value in the TIFF: {_format_nodata(preview["nodata"])}\n'
                                   f'Most common values along the edges: {edges}')
        self.pixel_label.setText('Click the preview to see a pixel\'s values.')
        self.use_pixel_button.setEnabled(False)
        suggested = preview.get('suggested')
        self.value_input.setPlaceholderText('No suggestion' if suggested is None else f'Suggested: {_format_nodata(suggested)}')
        self.value_input.blockSignals(True)
        self.value_input.setText(_format_nodata(self.values[path]) if path in self.values else '')
        self.value_input.blockSignals(False)
        self._on_value_changed(self.value_input.text())

    def _parse(self, text, path):
        """The typed value as a number that fits the TIFF's data type (None for "none"); raises ValueError otherwise."""

        text = text.strip()

        if text.lower() == 'none':
            return None

        dtype = np.dtype(self.previews[path]['dtype'])
        value = float(text)

        if np.issubdtype(dtype, np.integer):
            info = np.iinfo(dtype)

            if not value.is_integer() or not info.min <= value <= info.max:
                raise ValueError(f'{dtype} pixels are whole numbers from {info.min} to {info.max}')

            return int(value)

        return value

    def _on_value_changed(self, text):
        if not text.strip(): # not chosen yet: no value is drawn, and OK waits for one
            self.value_error_label.setVisible(False)
            self.all_button.setEnabled(False)
            self.values.pop(self.current, None)
            self._update_list()
            self._update_ok()
            self._render(None)
            return

        try:
            value = self._parse(text, self.current)
        except ValueError as e:
            self.value_error_label.setText(str(e) if 'pixels are' in str(e) else 'Type a number, or none for no value')
            self.value_error_label.setVisible(True)
            self.all_button.setEnabled(False)
            self.values.pop(self.current, None)
            self._update_list()
            self._update_ok()
            return

        self.value_error_label.setVisible(False)
        self.all_button.setEnabled(True)
        self.values[self.current] = value
        self._update_list()
        self._update_ok()
        self._render(value)

    def _update_ok(self):
        missing = [path for path in self.previews if path not in self.values]
        self.ok_button.setEnabled(not missing)
        self.ok_button.setToolTip(f'Choose a no data value for {len(missing)} more TIFF{"s" if len(missing) > 1 else ""}' if missing else '')

    def _render(self, value):
        """Draws the current TIFF's preview: bands 1-3 as RGB (stretched unless 8-bit), or band 1 in grayscale, with no data pixels as a checkerboard."""

        data = self.data[self.current]
        empty = _nodata_pixels(data, value, self.previews[self.current].get('alpha'))
        bands = data[:3] if data.shape[0] >= 3 else data[:1]
        display = np.zeros(bands.shape, dtype=np.uint8)

        for index, band in enumerate(bands.astype(np.float64)):
            valid = band[~empty & np.isfinite(band)]

            if bands.dtype == np.uint8:
                display[index] = band
            elif valid.size:
                low, high = np.percentile(valid, (2, 98))
                display[index] = np.clip((np.nan_to_num(band) - low) / max(high - low, 1e-12) * 255, 0, 255)

        rgb = np.repeat(display, 3, axis=0) if display.shape[0] == 1 else display
        rgb = np.ascontiguousarray(np.moveaxis(rgb, 0, -1))
        rows, columns = np.indices(empty.shape)
        checker = np.where(((rows // 4 + columns // 4) % 2)[..., None] == 0, 205, 255).astype(np.uint8) # 4-pixel squares in the preview
        rgb = np.where(empty[..., None], checker, rgb).astype(np.uint8)
        height, width = empty.shape
        self.image.set_image(QImage(rgb.tobytes(), width, height, 3 * width, QImage.Format.Format_RGB888).copy())
        self.adjustSize() # fits previews of other shapes

    def _on_image_clicked(self, column, row):
        data = self.data[self.current]

        if not (0 <= row < data.shape[1] and 0 <= column < data.shape[2]):
            return

        pixel = data[:, row, column].tolist()
        alpha = self.previews[self.current].get('alpha')
        colors = [v for band, v in enumerate(pixel) if band != alpha] # a no data value is compared with the bands other than alpha
        self.clicked_pixel = colors
        same = len(set(colors)) == 1 or (all(isinstance(v, float) and math.isnan(v) for v in colors))
        values = ', '.join(f'{_format_nodata(v)} (alpha)' if band == alpha else _format_nodata(v) for band, v in enumerate(pixel))
        self.pixel_label.setText(f'Pixel values: {values}')
        self.use_pixel_button.setEnabled(same)
        self.use_pixel_button.setToolTip('' if same else 'This pixel\'s bands differ; a no data value is the same in every band')

    def _use_clicked_pixel(self):
        if self.clicked_pixel:
            self.value_input.setText(_format_nodata(self.clicked_pixel[0]))

    def _use_for_all(self):
        values = {} # applied to all or none, if it doesn't fit one TIFF's data type

        try:
            for path in self.previews:
                values[path] = self._parse(self.value_input.text(), path)
        except ValueError as e:
            self.value_error_label.setText(f'{posixpath.basename(path)}: {e}')
            self.value_error_label.setVisible(True)
            return

        self.values.update(values)
        self._update_list()
        self._update_ok()

MOSAIC_KEY = '' # band_choices' key for the mosaic being made, which gets one choice for all its TIFFs

def format_bands(bands):
    """A band choice as shown to the user: "R 4, G 3, B 2", or "band 4"."""

    if len(bands) == 3:
        return ', '.join(f'{color} {band}' for color, band in zip('RGB', bands))

    return f'band {bands[0]}'

def suggested_bands(count):
    """What a raster shows unless bands are chosen (and what the band window suggests): bands 1-3 as RGB with 3 or more bands, otherwise band 1."""

    return (1, 2, 3) if count >= 3 else (1,)

class BandPickerDialog(QDialog):
    """
    Chooses which bands each raster's tile layer shows: three bands as red, green and blue, or one band in a color map.
    Each raster's bands must be chosen before OK is enabled: the suggestion (bands 1-3, or band 1) is only shown in gray, as in the no data window,
    since for e.g. a multispectral raster it is often not what the user wants.
    """

    def __init__(self, parent, rasters, values=None):
        """rasters: {key: {'name', 'labels': [one per band, e.g. '4 – NIR']}}; values: {key: (red, green, blue) or (band,)} already chosen."""

        super().__init__(parent)
        self.setWindowTitle('Bands to show')
        self.setObjectName('bandPickerDialog')
        self.setStyleSheet(background_style('bandPickerDialog'))
        self.rasters = rasters
        self.values = dict(values or {})
        self.current = None
        layout = QHBoxLayout(self)

        self.raster_list = QListWidget()
        self.raster_list.setFixedWidth(240)
        self.raster_list.setTextElideMode(Qt.TextElideMode.ElideMiddle)
        self.raster_list.setStyleSheet(LIST_STYLE)

        for key in rasters:
            item = QListWidgetItem()
            item.setData(Qt.ItemDataRole.UserRole, key)
            self.raster_list.addItem(item)

        self.raster_list.currentItemChanged.connect(lambda item, _previous: self._show(item.data(Qt.ItemDataRole.UserRole)) if item else None)

        right = QVBoxLayout()
        self.name_label = QLabel('')
        self.rgb_radio = QRadioButton('Three bands as red, green and blue')
        self.single_radio = QRadioButton('One band, in a color map')
        self.rgb_radio.toggled.connect(self._on_mode_changed)
        self.color_combos = [QComboBox() for _ in range(3)]
        self.single_combo = QComboBox()
        combo_layout = QGridLayout()

        for row, (color, combo) in enumerate(zip(('Red:', 'Green:', 'Blue:'), self.color_combos)):
            combo_layout.addWidget(QLabel(color), row, 0)
            combo_layout.addWidget(combo, row, 1)

        combo_layout.addWidget(QLabel('Band:'), 3, 0)
        combo_layout.addWidget(self.single_combo, 3, 1)
        combo_layout.setColumnStretch(2, 1)
        self.single_label = combo_layout.itemAtPosition(3, 0).widget()

        for combo in self.color_combos + [self.single_combo]:
            combo.setMinimumWidth(200)
            combo.currentIndexChanged.connect(self._on_selection_changed)

        self.all_button = QPushButton('Use for all rasters')
        self.all_button.setToolTip('Give every raster in this list these bands')
        self.all_button.clicked.connect(self._use_for_all)
        self.error_label = QLabel('')
        self.error_label.setStyleSheet(ERROR_STYLE)
        self.error_label.setVisible(False)
        rule_label = QLabel('Bands that aren\'t 8-bit are each stretched between their minimum and maximum.\nOne band is drawn with the gnuplot2 color map.')

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        self.ok_button = buttons.button(QDialogButtonBox.StandardButton.Ok)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)
        self.ok_button.setStyleSheet(BUTTON_STYLE)

        for button in (self.all_button, buttons.button(QDialogButtonBox.StandardButton.Cancel)):
            button.setStyleSheet(SECONDARY_BUTTON_STYLE)

        right.addWidget(self.name_label)
        right.addWidget(self.rgb_radio)
        right.addWidget(self.single_radio)
        right.addLayout(combo_layout)
        right.addWidget(self.all_button, 0, Qt.AlignmentFlag.AlignLeft)
        right.addWidget(self.error_label)
        right.addWidget(rule_label)
        right.addStretch()
        right.addWidget(buttons)
        layout.addWidget(self.raster_list)
        layout.addLayout(right, 1)

        self.raster_list.setVisible(len(rasters) > 1)
        self.all_button.setVisible(len(rasters) > 1)
        self._update_list()
        self.raster_list.setCurrentRow(0)
        self._update_ok()

    def showEvent(self, event):
        super().showEvent(event)
        QTimer.singleShot(0, self._bring_to_front) # see NodataPickerDialog.showEvent

    def _bring_to_front(self):
        self.raise_()
        self.activateWindow()

    def _update_list(self):
        for row in range(self.raster_list.count()):
            item = self.raster_list.item(row)
            key = item.data(Qt.ItemDataRole.UserRole)
            item.setText(f'{self.rasters[key]["name"]}\n    bands: {format_bands(self.values[key]) if key in self.values else "not chosen"}')

    def _update_ok(self):
        missing = [key for key in self.rasters if key not in self.values]
        self.ok_button.setEnabled(not missing)
        self.ok_button.setToolTip(f'Choose the bands of {len(missing)} more raster{"s" if len(missing) > 1 else ""}' if missing else '')

    def _fill(self, combo, labels, suggested, chosen):
        """A band list whose first entry, in gray, is the suggestion: it stands for "not chosen yet"."""

        combo.blockSignals(True)
        combo.clear()
        combo.addItem(f'Suggested: {labels[suggested - 1]}')
        combo.setItemData(0, QColor('gray'), Qt.ItemDataRole.ForegroundRole)
        combo.addItems(labels) # entry i is band i
        combo.setCurrentIndex(chosen or 0)
        combo.blockSignals(False)

    def _show(self, key):
        self.current = key
        labels = self.rasters[key]['labels']
        chosen = self.values.get(key)
        suggested = suggested_bands(len(labels))
        rgb = len(chosen) == 3 if chosen else len(suggested) == 3
        self.name_label.setText(f'{self.rasters[key]["name"]}: {len(labels)} bands')

        for index, combo in enumerate(self.color_combos):
            self._fill(combo, labels, suggested[index] if len(suggested) == 3 else 1, chosen[index] if chosen and len(chosen) == 3 else None)

        self._fill(self.single_combo, labels, suggested[0], chosen[0] if chosen and len(chosen) == 1 else None)
        self.rgb_radio.blockSignals(True)
        self.rgb_radio.setChecked(rgb)
        self.single_radio.setChecked(not rgb)
        self.rgb_radio.blockSignals(False)
        self._on_mode_changed()

    def _on_mode_changed(self, *_):
        rgb = self.rgb_radio.isChecked()

        for combo in self.color_combos:
            combo.setEnabled(rgb)

        self.single_combo.setEnabled(not rgb)
        self._on_selection_changed()

    def _on_selection_changed(self, *_):
        if self.current is None:
            return

        combos = self.color_combos if self.rgb_radio.isChecked() else [self.single_combo]
        bands = tuple(combo.currentIndex() for combo in combos)

        if all(bands): # every band chosen (index 0 is the suggestion: not chosen)
            self.values[self.current] = bands
        else:
            self.values.pop(self.current, None)

        self.all_button.setEnabled(all(bands))
        self.error_label.setVisible(False)
        self._update_list()
        self._update_ok()

    def _use_for_all(self):
        bands = self.values.get(self.current)

        if not bands:
            return

        too_few = [raster['name'] for raster in self.rasters.values() if len(raster['labels']) < max(bands)] # applied to all or none

        if too_few:
            self.error_label.setText(f'{", ".join(too_few)} {"has" if len(too_few) == 1 else "have"} fewer than {max(bands)} bands')
            self.error_label.setVisible(True)
            return

        self.values.update({key: bands for key in self.rasters})
        self._update_list()
        self._update_ok()

class ClusterFileDialog(QDialog):
    """Browses cluster folders through the gateway and lets the user pick TIFFs or zip files of TIFFs, kept separate or merged into one mosaic."""

    def __init__(self, parent, start_path='', listing=None):
        """listing: the gateway's /ls answer for start_path, if already fetched (the plugin fetches it with progress shown), so it isn't listed again."""

        super().__init__(parent)
        self.setWindowTitle('Add remote rasters')
        self.nodata_values = {} # {TIFF path (a /vsizip/ path inside a zip): no data value chosen in the no data window}
        self.declared_nodata = {} # {TIFF path: the no data value its header declares, or None}, so a second Add doesn't read it again
        self.band_info = {} # {TIFF path: {'labels': [one per band], 'needs_choice'}}, read with the no data value
        self.band_choices = {} # {TIFF path, or MOSAIC_KEY for a mosaic: (red, green, blue) or (band,)}, chosen in the band window
        self.checked_paths = [] # the TIFFs of the last check, including those in selected zips
        self.previews = {} # {TIFF path: preview_tiff result}, so checking again only previews newly selected TIFFs
        self.resize(600, 520)
        self.setObjectName('clusterFileDialog')
        self.setStyleSheet(background_style('clusterFileDialog'))
        self.current_path = ''
        layout = QVBoxLayout(self)
        layout.setSpacing(8)

        title_label = QLabel('Choose TIFFs, or zip files of TIFFs, on the cluster')
        font = title_label.font()
        font.setBold(True)
        font.setPointSizeF(font.pointSizeF() * 1.15)
        title_label.setFont(font)
        hint_label = QLabel('Double-click a folder to open it. Select several files with Shift, Ctrl or ⌘.')
        hint_label.setWordWrap(True)

        path_layout = QHBoxLayout()
        up_button = QPushButton('⬆')
        up_button.setToolTip('Parent folder')
        up_button.clicked.connect(self._go_up)
        home_button = QPushButton('🏠')
        home_button.setToolTip('Home folder')
        home_button.clicked.connect(lambda: self._load(''))
        self.path_input = QLineEdit()
        self.path_input.setStyleSheet(INPUT_STYLE)
        self.path_input.returnPressed.connect(lambda: self._load(self.path_input.text().strip()))

        for button in (up_button, home_button):
            button.setStyleSheet(SECONDARY_BUTTON_STYLE)
            button.setFixedWidth(40)
            button.setCursor(Qt.CursorShape.PointingHandCursor)

        path_layout.addWidget(up_button)
        path_layout.addWidget(home_button)
        path_layout.addWidget(self.path_input)

        self.file_list = QListWidget()
        self.file_list.setStyleSheet(LIST_STYLE)
        self.file_list.setSelectionMode(QAbstractItemView.SelectionMode.ExtendedSelection)
        self.file_list.itemDoubleClicked.connect(self._on_item_double_clicked)
        self.file_list.itemSelectionChanged.connect(self._update_add_button)

        self.message_label = QLabel('')
        self.message_label.setWordWrap(True)
        self.message_label.setVisible(False)

        # Shown when several TIFFs, or zip files, are selected
        self.merge_container = QGroupBox('🧩 Several files selected')
        self.merge_container.setStyleSheet(BOX_STYLE)
        merge_layout = QHBoxLayout(self.merge_container)
        self.separate_radio = QRadioButton('Keep TIFFs separate')
        self.separate_radio.setChecked(True)
        self.merge_radio = QRadioButton('Merge into one mosaic named')
        self.merge_name_input = QLineEdit()
        self.merge_name_input.setPlaceholderText('name')
        self.merge_name_input.setEnabled(False)
        self.merge_name_input.setStyleSheet(INPUT_STYLE)
        self.merge_name_edited = False # once the user types a name, selecting other files doesn't replace it
        self.merge_radio.toggled.connect(self.merge_name_input.setEnabled)
        self.merge_radio.toggled.connect(lambda _checked: self._update_add_button())
        self.merge_name_input.textEdited.connect(self._on_merge_name_edited)
        merge_layout.addWidget(self.separate_radio)
        merge_layout.addWidget(self.merge_radio)
        merge_layout.addWidget(self.merge_name_input, 1)
        self.merge_container.setVisible(False)

        self.check_status_label = QLabel('') # why the last Add didn't go ahead (the file browser is shown again)
        self.check_status_label.setWordWrap(True)
        self.check_status_label.setStyleSheet(ERROR_STYLE)
        self.check_status_label.setVisible(False)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        self.add_button = buttons.button(QDialogButtonBox.StandardButton.Ok)
        self.add_button.setText('Add')
        self.add_button.setStyleSheet(BUTTON_STYLE)
        buttons.button(QDialogButtonBox.StandardButton.Cancel).setStyleSheet(SECONDARY_BUTTON_STYLE)
        self.add_button.setEnabled(False)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)

        layout.addWidget(title_label)
        layout.addWidget(hint_label)
        layout.addLayout(path_layout)
        layout.addWidget(self.file_list)
        layout.addWidget(self.message_label)
        layout.addWidget(self.merge_container)
        layout.addWidget(self.check_status_label)
        layout.addWidget(buttons)

        self._show_listing(start_path, listing or client.get('/ls', path=start_path))

    def _load(self, path):
        self._show_listing(path, client.get('/ls', path=path))

    def _show_listing(self, path, data):
        if 'error' in data:
            self.message_label.setText(f'Could not open {path or "home folder"}: {data["error"]}')
            self.message_label.setStyleSheet(ERROR_STYLE)
            self.message_label.setVisible(True)
            self.path_input.setText(self.current_path)
            return

        self.current_path = data['path']
        self.path_input.setText(self.current_path)
        self.file_list.clear()

        for entry in data['entries']:
            name = entry['name']

            if name.startswith('.'):
                continue

            if entry['is_dir']:
                item = QListWidgetItem(f'📁  {name}')
                item.setData(Qt.ItemDataRole.UserRole, ('dir', name))
            elif name.lower().endswith(('.tif', '.tiff')):
                item = QListWidgetItem(f'🛰️  {name}    ·  {_format_size(entry["size"])}')
                item.setData(Qt.ItemDataRole.UserRole, ('tiff', name))
            elif name.lower().endswith('.zip'):
                item = QListWidgetItem(f'🗜️  {name}    ·  {_format_size(entry["size"])}')
                item.setData(Qt.ItemDataRole.UserRole, ('zip', name))
            else:
                continue

            self.file_list.addItem(item)

        self.message_label.setText('' if self.file_list.count() else 'No folders, TIFFs or zip files here.')
        self.message_label.setStyleSheet('')
        self.message_label.setVisible(self.file_list.count() == 0)
        self._update_add_button()

    def _go_up(self):
        self._load(posixpath.dirname(self.current_path.rstrip('/')) or '/')

    def _on_item_double_clicked(self, item):
        kind, name = item.data(Qt.ItemDataRole.UserRole)

        if kind == 'dir':
            self._load(posixpath.join(self.current_path, name))
        else:
            self.accept()

    def _update_add_button(self):
        tiffs, zips = self.selected_paths(), self.selected_zips()
        can_merge = len(tiffs) + len(zips) > 1 or bool(zips)
        self.merge_container.setVisible(can_merge)

        if can_merge and not self.merge_name_edited:
            self.merge_name_input.setText(self._default_merge_name(tiffs, zips))

        self.add_button.setEnabled(bool(tiffs or zips) and not (self.merge_selected() and not self.merged_name()))

    def accept(self):
        if self.add_button.isEnabled(): # e.g. not while a mosaic name is missing (double-clicking a file also accepts)
            super().accept()

    def selected_nodata(self):
        """{TIFF path: no data value} for the selected TIFFs and the TIFFs in selected zips."""

        selected = set(self.selected_paths())
        zips = tuple(f'/vsizip/{zip_path}/' for zip_path in self.selected_zips())

        return {path: value for path, value in self.nodata_values.items() if path in selected or path.startswith(zips)}

    def _on_merge_name_edited(self, _text):
        self.merge_name_edited = True # even when cleared, so the field can be emptied to type a new name (Add waits for one)
        self._update_add_button()

    def _default_merge_name(self, tiffs, zips):
        """The first zip's name, or the selected TIFFs' common name prefix (e.g. ortho_1.tif, ortho_2.tif → ortho)."""

        if zips:
            return posixpath.splitext(posixpath.basename(zips[0]))[0]

        names = [posixpath.splitext(posixpath.basename(path))[0] for path in tiffs]

        return os.path.commonprefix(names).rstrip(' _-.') or 'merged'

    def selected_paths(self):
        """Selected TIFFs."""

        return [posixpath.join(self.current_path, item.data(Qt.ItemDataRole.UserRole)[1])
                for item in self.file_list.selectedItems() if item.data(Qt.ItemDataRole.UserRole)[0] == 'tiff']

    def selected_zips(self):
        return [posixpath.join(self.current_path, item.data(Qt.ItemDataRole.UserRole)[1])
                for item in self.file_list.selectedItems() if item.data(Qt.ItemDataRole.UserRole)[0] == 'zip']

    def merge_selected(self):
        return not self.merge_container.isHidden() and self.merge_radio.isChecked() # isHidden, not isVisible: the dialog is closed when this is read

    def merged_name(self):
        """The mosaic's name, usable as a file name (no extension)."""

        name = self.merge_name_input.text().strip().replace('/', '_')

        return name[:-len(posixpath.splitext(name)[1])] if name.lower().endswith(('.tif', '.tiff', '.vrt')) else name
