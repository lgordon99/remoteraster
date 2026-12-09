"""
RemoteRaster's dialogs: browsing the cluster for TIFFs and zip files of TIFFs, choosing no data values from low-resolution previews, and choosing
which bands a raster shows.
"""

# IMPORTS #
from qgis.PyQt.QtCore import QSize, QTimer, Qt, pyqtSignal
from qgis.PyQt.QtGui import QColor, QImage, QPalette, QPixmap
from qgis.PyQt.QtWidgets import (QAbstractItemView, QApplication, QComboBox, QDialog, QDialogButtonBox, QFrame, QGridLayout, QGroupBox, QHBoxLayout,
                                 QInputDialog, QLabel, QLineEdit, QListWidget, QListWidgetItem, QProgressBar, QPushButton, QRadioButton, QScrollArea,
                                 QVBoxLayout)
import base64
import bisect
import io
import math
import numpy as np
import os
import posixpath
import re
import zlib

from . import client
from .icons import IconGroupBox, icon, labelled
from .style import (BOX_STYLE, BUTTON_STYLE, ERROR_STYLE, GRADIENT, INPUT_STYLE, LIST_STYLE, PROGRESS_STYLE, SECONDARY_BUTTON_STYLE,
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

def format_nodata(value):
    """A no data value as typed: 255, not 255.0."""

    if value is None:
        return 'none'

    return str(int(value)) if float(value).is_integer() else str(value)

def _format_band_types(preview):
    """
    Each band's type as the TIFF marks it, e.g. "1 red, 2 green, 3 blue, 4 alpha", with the TIFF's own band names in quotes ("4 unmarked 'NIR'"),
    unless a name only repeats its type (some writers name the bands 'Red', 'Green', 'Blue').
    """

    types = preview.get('band_types')

    if not types: # a preview made by an earlier version
        return 'not read'

    descriptions = preview.get('band_descriptions') or [None] * len(types)
    return ', '.join(f'{number} {"unmarked" if kind == "undefined" else kind}'
                     + (f' \'{description}\'' if description and description.strip().lower() != kind.lower() else '')
                     for number, (kind, description) in enumerate(zip(types, descriptions), start=1))

def _decode_preview(preview):
    """The pixel values of a preview_tiff result: (bands, rows, columns)."""

    return np.load(io.BytesIO(zlib.decompress(base64.b64decode(preview['preview']))), allow_pickle=False)

def _nodata_pixels(data, value, alpha=None):
    """
    RemoteRaster's rule for no data pixels (as in the cluster's _valid_mask): alpha 0, or every band other than alpha equal to the no data value (NaN matches NaN).
    alpha: the alpha band's position (from 0), if any.
    """

    bands = data if alpha is None else np.delete(data, alpha, axis=0)
    empty = data[alpha] == 0 if alpha is not None else np.zeros(data.shape[1:], dtype=bool)

    if value is None or not len(bands):
        return empty

    if isinstance(value, float) and math.isnan(value):
        return empty | np.all(np.isnan(bands), axis=0)

    return empty | np.all(bands == value, axis=0)

def _hand_cursors(dialog):
    """Gives a dialog's buttons (its OK and Cancel too) the pointing hand cursor, like the panel's."""

    for button in dialog.findChildren(QPushButton):
        button.setCursor(Qt.CursorShape.PointingHandCursor)

def _list_item(icon_name, text):
    """A file browser entry: the emoji before its text where the system has it, else a drawn icon (see icons.labelled)."""

    text, item_icon = labelled(icon_name, text, 20, separator='  ')

    return QListWidgetItem(item_icon, text) if item_icon is not None else QListWidgetItem(text)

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
    and pixels matching the chosen no data value in every band are drawn as a checkerboard (they will be transparent and left out of the overviews).
    Each TIFF's no data value must be chosen (a number, or "none") before OK is enabled: the suggested no data value is only shown as a hint, since a wrong guess
    would make real pixels transparent in the copy.
    """

    def __init__(self, parent, previews, values=None):
        super().__init__(parent)
        self.setWindowTitle('No data values')
        self.setObjectName('nodataPickerDialog')
        self.setStyleSheet(background_style('nodataPickerDialog'))
        self.previews = previews # {path: preview_tiff result}
        self.values = dict(values or {}) # {path: no data value or None (chosen as none)}; TIFFs without an entry have no no data value chosen yet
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
        rule_label = QLabel('A pixel is no data when every band equals this no data value (an alpha band is left out),\nor when its alpha is 0. '
                            'Type none for no no data value. No data pixels are drawn as a checkerboard.')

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
        _hand_cursors(self)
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
            item.setText(f'{posixpath.basename(path)}\n    no data: {format_nodata(self.values[path]) if path in self.values else "not chosen"}')

    def _show(self, path):
        self.current = path
        self.clicked_pixel = None
        preview = self.previews[path]
        edges = ',  '.join(f'{"/".join(format_nodata(v) for v in value)} ({f"{fraction:.0%}" if fraction >= 0.01 else "<1%"})' for value, fraction in preview['edge_values'][:3])
        self.details_label.setText(f'{posixpath.basename(path)}: {preview["width"]:,} × {preview["height"]:,} pixels, {preview["count"]} {preview["dtype"]} band{"s" if preview["count"] > 1 else ""}\n'
                                   f'CRS: {preview.get("crs") or "none"}\n'
                                   f'Bands: {_format_band_types(preview)}\n'
                                   f'No data value in the TIFF: {format_nodata(preview["nodata"])}\n'
                                   f'Most common pixel values along the edges: {edges}')
        self.pixel_label.setText('Click the preview to see a pixel\'s values.')
        self.use_pixel_button.setEnabled(False)
        suggested = preview.get('suggested')
        self.value_input.setPlaceholderText('No suggestion' if suggested is None else f'Suggested: {format_nodata(suggested)}')
        self.value_input.blockSignals(True)
        self.value_input.setText(format_nodata(self.values[path]) if path in self.values else '')
        self.value_input.blockSignals(False)
        self._on_value_changed(self.value_input.text())

    def _parse(self, text, path):
        """The typed no data value as a number that fits the TIFF's data type (None for "none"); raises ValueError otherwise."""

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
        if not text.strip(): # not chosen yet: no no data value is drawn, and OK waits for one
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
            self.value_error_label.setText(str(e) if 'pixels are' in str(e) else 'Type a number, or none for no no data value')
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
        values = ', '.join(f'{format_nodata(v)} (alpha)' if band == alpha else format_nodata(v) for band, v in enumerate(pixel))
        self.pixel_label.setText(f'Pixel values: {values}')
        self.use_pixel_button.setEnabled(same)
        self.use_pixel_button.setToolTip('' if same else 'This pixel\'s bands differ; a no data value is the same in every band')

    def _use_clicked_pixel(self):
        if self.clicked_pixel:
            self.value_input.setText(format_nodata(self.clicked_pixel[0]))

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

def _gray_closed_text(combo, gray):
    """
    Grays the text of a closed dropdown (a suggestion, not a choice), not its open list: with a style sheet, the color reached the list too and
    overrode its items' own colors, so every band was gray, or none (the suggestion is gray there through its item's color).
    """

    palette = QApplication.palette(combo)

    if gray:
        for role in (QPalette.ColorRole.ButtonText, QPalette.ColorRole.Text, QPalette.ColorRole.WindowText):
            palette.setColor(role, QColor('gray'))

    combo.setPalette(palette)
    combo.view().setPalette(QApplication.palette(combo.view())) # the open list keeps the usual colors

def suggested_bands(count):
    """What a raster shows unless bands are chosen (as the tile server's tile_style): bands 1-3 as RGB with 3 or more bands, otherwise band 1."""

    return (1, 2, 3) if count >= 3 else (1,)

COLORS = ('red', 'green', 'blue')

def _band_color(kind, description):
    """
    The color a band holds: its marked type if that's red, green or blue, or else a color word in its name (e.g. 'Red', 'red_band', 'B4 (Red)'),
    or None. Whole words only, so 'Near-infrared' isn't red, and red edge bands are left out.
    """

    if kind in COLORS:
        return kind

    words = re.findall(r'[a-z]+', (description or '').lower())

    return None if 'edge' in words else next((color for color in COLORS if color in words), None)

def _band_colors(raster):
    """Each band's color (see _band_color) from a band window entry's 'types' and 'descriptions', where known."""

    count = len(raster['labels'])
    types = raster.get('types') or [None] * count
    descriptions = raster.get('descriptions') or [None] * count

    return [_band_color(kind, description) for kind, description in zip(types, descriptions)]

def suggested_rgb(raster):
    """
    The bands the window suggests as red, green and blue: for each color, the first band marked or named that color, or else bands 1, 2, 3
    (for fewer bands, the last one). raster: a band window entry ({'labels', 'types', 'descriptions'}).
    """

    colors, count = _band_colors(raster), len(raster['labels'])

    return tuple(next((band for band, color in enumerate(colors, start=1) if color == wanted), min(position, count))
                 for position, wanted in enumerate(COLORS, start=1))

def suggested_single_band(raster):
    """
    The band the window suggests showing alone: the first that isn't red, green, blue (marked or named; see _band_color) or alpha, e.g. an
    unmarked thermal or NIR band next to RGB, or else band 1.
    """

    types = raster.get('types') or [None] * len(raster['labels'])

    return next((band for band, (color, kind) in enumerate(zip(_band_colors(raster), types), start=1) if color is None and kind != 'alpha'), 1)

class BandPickerDialog(QDialog):
    """
    Chooses which bands each raster's tile layer shows: three bands as red, green and blue, or one band in a color map.
    Each raster's bands must be chosen before OK is enabled: the suggestion (see suggested_rgb and suggested_single_band) is only shown in gray, as in the no data window,
    since for e.g. a multispectral raster it is often not what the user wants.
    """

    def __init__(self, parent, rasters, values=None):
        """
        rasters: {key: {'name', 'labels': [one per band, e.g. '4 – NIR'], 'types': [each band's color interpretation, e.g. 'red', 'undefined'],
                        'descriptions': [each band's name in the TIFF, or '']}} ('types' and 'descriptions' guide the suggestions; see suggested_rgb);
        values: {key: (red, green, blue) or (band,)} already chosen.
        """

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
        self.color_labels = [QLabel(color) for color in ('Red:', 'Green:', 'Blue:')]
        self.single_label = QLabel('Band:')

        for row, (label, combo) in enumerate(zip(self.color_labels, self.color_combos)):
            combo_layout.addWidget(label, row, 0)
            combo_layout.addWidget(combo, row, 1)

        combo_layout.addWidget(self.single_label, 3, 0)
        combo_layout.addWidget(self.single_combo, 3, 1)
        combo_layout.setColumnStretch(2, 1)

        for combo in self.color_combos + [self.single_combo]:
            combo.setMinimumWidth(200)
            combo.currentIndexChanged.connect(self._on_selection_changed)

        self.choose_label = QLabel('Choose a band in each list: the suggestions are only shown as hints.')
        self.choose_label.setStyleSheet('color: #555555;')
        self.suggested_button = QPushButton('Use the suggested bands')
        self.suggested_button.clicked.connect(self._use_suggested)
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

        for button in (self.suggested_button, self.all_button, buttons.button(QDialogButtonBox.StandardButton.Cancel)):
            button.setStyleSheet(SECONDARY_BUTTON_STYLE)

        right.addWidget(self.name_label)
        right.addWidget(self.rgb_radio)
        right.addWidget(self.single_radio)
        right.addLayout(combo_layout)
        right.addWidget(self.choose_label)
        choice_buttons = QHBoxLayout()
        choice_buttons.addWidget(self.suggested_button)
        choice_buttons.addWidget(self.all_button)
        choice_buttons.addStretch()
        right.addLayout(choice_buttons)
        right.addWidget(self.error_label)
        right.addWidget(rule_label)
        right.addStretch()
        right.addWidget(buttons)
        layout.addWidget(self.raster_list)
        layout.addLayout(right, 1)

        self.raster_list.setVisible(len(rasters) > 1)
        self.all_button.setVisible(len(rasters) > 1)
        _hand_cursors(self)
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
        suggested = suggested_rgb(self.rasters[key])
        rgb = len(chosen) == 3 if chosen else len(suggested_bands(len(labels))) == 3
        self.name_label.setText(f'{self.rasters[key]["name"]}: {len(labels)} bands')

        for index, combo in enumerate(self.color_combos):
            self._fill(combo, labels, suggested[index], chosen[index] if chosen and len(chosen) == 3 else None)

        self._fill(self.single_combo, labels, suggested_single_band(self.rasters[key]), chosen[0] if chosen and len(chosen) == 1 else None)
        self.rgb_radio.blockSignals(True)
        self.rgb_radio.setChecked(rgb)
        self.single_radio.setChecked(not rgb)
        self.rgb_radio.blockSignals(False)
        self._on_mode_changed()

    def _on_mode_changed(self, *_):
        # Only the chosen mode's lists are shown: Red, Green and Blue, or Band
        rgb = self.rgb_radio.isChecked()

        for widget in self.color_labels + self.color_combos:
            widget.setVisible(rgb)

        self.single_label.setVisible(not rgb)
        self.single_combo.setVisible(not rgb)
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

        for combo in self.color_combos + [self.single_combo]: # a suggestion is gray, so it doesn't look chosen (an item's color only shows in the open list)
            _gray_closed_text(combo, combo.currentIndex() == 0)

        self.choose_label.setVisible(not all(bands))
        self.suggested_button.setVisible(not all(bands))

        self.all_button.setEnabled(all(bands))
        self.error_label.setVisible(False)
        self._update_list()
        self._update_ok()

    def _use_suggested(self):
        """Picks the suggested bands in the shown lists (see suggested_rgb and suggested_single_band), as if chosen one by one."""

        raster = self.rasters[self.current]
        combos = self.color_combos if self.rgb_radio.isChecked() else [self.single_combo]
        bands = (suggested_single_band(raster),) if len(combos) == 1 else suggested_rgb(raster)

        for combo, band in zip(combos, bands):
            combo.blockSignals(True)
            combo.setCurrentIndex(band)
            combo.blockSignals(False)

        self._on_selection_changed()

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
    """
    Browses cluster folders through the gateway and lets the user pick TIFFs, VRTs, or zip files of TIFFs, kept separate or merged into one mosaic.
    VRTs are handled as TIFFs are (used in place if they have overviews, otherwise copied).
    With folders_only, picks a folder instead (the remote working folder): only folders are listed, and chosen_folder() gives the choice.
    """

    CHECK_STATUS_MAX_HEIGHT = 130 # pixels; a longer message scrolls

    def __init__(self, parent, start_path='', folders_only=False, title=None, hint=None, styles=None):
        """
        start_path: the folder to open first; if it can't be opened (e.g. it was deleted, or is a new working folder), its nearest parent that can.
        title, hint: the window's heading and the line under it, in place of RemoteRaster's own (another plugin's folder choice).
        styles: another plugin's look, any of {'background' (a CSS background), 'button', 'secondary_button', 'input', 'list' (style sheets)}.
        """

        super().__init__(parent)
        self.setWindowTitle('Remote file browser')
        self.folders_only = folders_only
        self.nodata_values = {} # {TIFF path (a /vsizip/ path inside a zip): no data value chosen in the no data window}
        self.declared_nodata = {} # {TIFF path: the no data value its header declares, or None}, so a second Add doesn't read it again
        self.band_info = {} # {TIFF path: {'labels', 'types', 'descriptions', 'needs_choice', 'mask'} (the plugin's _band_info)}, read with the no data value
        self.is_cog = {} # {TIFF path: whether it's cloud-optimized already}, read with the no data value
        self.missing_codecs = {} # {TIFF path: the compression codec QGIS's GDAL lacks for it, e.g. ZSTD}; read on the cluster, and always copied
        self.band_choices = {} # {TIFF path, or MOSAIC_KEY for a mosaic: (red, green, blue) or (band,)}, chosen in the band window
        self.checked_paths = [] # the TIFFs of the last check, including those in selected zips
        self.copied = {} # {TIFF path: whether a COG copy was made from it as it is now}, so a second Add doesn't ask again
        self.previews = {} # {TIFF path: preview_tiff result}, so checking again only previews newly selected TIFFs
        self.resize(600, 520)
        self.setObjectName('clusterFileDialog')
        styles = {'background': GRADIENT, 'button': BUTTON_STYLE, 'secondary_button': SECONDARY_BUTTON_STYLE, 'input': INPUT_STYLE, 'list': LIST_STYLE,
                  **(styles or {})}
        self.setStyleSheet(f'QWidget#clusterFileDialog {{ background: {styles["background"]}; }}')
        self.current_path = ''
        self.listing = None # the folder being listed: {'path' (as asked for), 'stream', 'opened' (its first message came), 'done'}
        self.sort_keys = [] # the list's entries' sort keys, in order, so each new entry goes in its place
        self.select_when_listed = None # a folder just made, selected once its folder's listing shows it
        layout = QVBoxLayout(self)
        layout.setSpacing(8)

        title_label = QLabel(title or ('Choose the remote working folder' if folders_only else 'Choose TIFFs, VRTs, or zip files of TIFFs'))
        font = title_label.font()
        font.setBold(True)
        font.setPointSizeF(font.pointSizeF() * 1.15)
        title_label.setFont(font)
        if hint:
            hint_label = QLabel(hint)
        elif folders_only:
            hint_label = QLabel('Copies and mosaics are kept here. Double-click a folder to open it, then choose it (or select a folder in it). '
                                'New folder makes one in the folder shown.')
        else:
            hint_label = QLabel('Double-click a folder to open it. Select several files with Shift, Ctrl or ⌘.')

        hint_label.setWordWrap(True)

        path_layout = QHBoxLayout()
        # Drawn icons (icons.py), at one size: as text (⬆ and 🏠) each came from whatever font the system had, and on Linux the house was larger
        up_button = QPushButton()
        up_button.setIcon(icon('back'))
        up_button.setToolTip('Parent folder')
        up_button.clicked.connect(self._go_up)
        home_button = QPushButton()
        home_button.setIcon(icon('home'))
        home_button.setToolTip('Home folder')
        home_button.clicked.connect(lambda: self._load(''))
        self.path_input = QLineEdit()
        self.path_input.setStyleSheet(styles['input'])
        self.path_input.returnPressed.connect(lambda: self._load(self.path_input.text().strip()))
        new_folder_button = QPushButton('New folder')
        new_folder_button.setToolTip('Make a folder in the folder shown')
        new_folder_button.setStyleSheet(styles['secondary_button'])
        new_folder_button.clicked.connect(self._new_folder)

        for button in (up_button, home_button):
            button.setStyleSheet(styles['secondary_button'])
            button.setIconSize(QSize(16, 16))
            button.setFixedWidth(40)

        path_layout.addWidget(up_button)
        path_layout.addWidget(home_button)
        path_layout.addWidget(self.path_input)
        path_layout.addWidget(new_folder_button)

        self.file_list = QListWidget()
        self.file_list.setStyleSheet(styles['list'])
        self.file_list.setIconSize(QSize(20, 20))
        self.file_list.setSelectionMode(QAbstractItemView.SelectionMode.SingleSelection if folders_only else QAbstractItemView.SelectionMode.ExtendedSelection)
        self.file_list.itemDoubleClicked.connect(self._on_item_double_clicked)
        self.file_list.itemSelectionChanged.connect(self._update_add_button)

        self.message_label = QLabel('')
        self.message_label.setWordWrap(True)
        self.message_label.setVisible(False)

        # Shown when several TIFFs, or zip files, are selected
        self.merge_container = IconGroupBox('', 'puzzle') # titled with what's selected, e.g. "3 TIFFs selected" (see _update_add_button)
        self.merge_container.setStyleSheet(BOX_STYLE)
        merge_layout = QHBoxLayout(self.merge_container)
        self.separate_radio = QRadioButton('Keep TIFFs separate')
        self.separate_radio.setChecked(True)
        self.merge_radio = QRadioButton('Merge into one mosaic named')
        self.merge_name_input = QLineEdit()
        self.merge_name_input.setPlaceholderText('name')
        self.merge_name_input.setEnabled(False)
        self.merge_name_input.setStyleSheet(styles['input'])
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
        self.check_status_label.setTextInteractionFlags(Qt.TextInteractionFlag.TextSelectableByMouse) # e.g. to copy a path
        # Scrolls, so one line per TIFF (e.g. dozens without a CRS) doesn't push the buttons off the window
        self.check_status_area = QScrollArea()
        self.check_status_area.setWidget(self.check_status_label)
        self.check_status_area.setWidgetResizable(True)
        self.check_status_area.setFrameShape(QFrame.Shape.NoFrame)
        self.check_status_area.setHorizontalScrollBarPolicy(Qt.ScrollBarPolicy.ScrollBarAlwaysOff)
        self.check_status_area.setStyleSheet('QScrollArea, QScrollArea > QWidget > QWidget { background: transparent; }')
        self.check_status_area.setVisible(False)

        buttons = QDialogButtonBox(QDialogButtonBox.StandardButton.Ok | QDialogButtonBox.StandardButton.Cancel)
        self.add_button = buttons.button(QDialogButtonBox.StandardButton.Ok)
        self.add_button.setText('Choose' if folders_only else 'Add')
        self.add_button.setStyleSheet(styles['button'])
        buttons.button(QDialogButtonBox.StandardButton.Cancel).setStyleSheet(styles['secondary_button'])
        self.add_button.setEnabled(False)
        buttons.accepted.connect(self.accept)
        buttons.rejected.connect(self.reject)

        layout.addWidget(title_label)
        layout.addWidget(hint_label)
        layout.addLayout(path_layout)
        layout.addWidget(self.file_list)
        layout.addWidget(self.message_label)
        layout.addWidget(self.merge_container)
        layout.addWidget(self.check_status_area)
        layout.addWidget(buttons)
        _hand_cursors(self)

        self._load(start_path, fall_back=True)

    def show_check_status(self, text):
        """Shows why the last Add didn't go ahead (scrollable), or hides it if text is empty."""

        self.check_status_label.setText(text)
        self.check_status_area.setVisible(bool(text))
        self._fit_check_status()
        self.check_status_area.verticalScrollBar().setValue(0)

    def _fit_check_status(self):
        """
        Makes the status area as tall as its text's wrapped lines, up to CHECK_STATUS_MAX_HEIGHT (then it scrolls). A scroll area otherwise keeps the
        height a long message gave it, so a short message after it still needed scrolling.
        """

        if not self.check_status_label.text():
            return

        width = self.check_status_area.viewport().width() if self.check_status_area.isVisible() and self.isVisible() else self.width() - 30
        height = self.check_status_label.heightForWidth(max(1, width))
        self.check_status_area.setFixedHeight(min(self.CHECK_STATUS_MAX_HEIGHT, height))

    def keyPressEvent(self, event):
        # Enter in the path field opens that folder (its returnPressed); the line edit passes the key on, and the dialog would otherwise also press
        # its default button (Add), closing the browser
        if event.key() in (Qt.Key.Key_Return, Qt.Key.Key_Enter) and self.path_input.hasFocus():
            return

        super().keyPressEvent(event)

    def resizeEvent(self, event):
        super().resizeEvent(event)
        QTimer.singleShot(0, self._fit_check_status) # a new width wraps the text into more or fewer lines; later, once the layout has resized the area

    def _load(self, path, fall_back=False):
        """
        Lists a folder, streamed: entries are shown as they come, so a big folder can be browsed while the rest loads. The folder shown stays until
        the new one opens (on an error it stays, with the error). fall_back: if it can't be opened, try its parent, up to the home folder.
        """

        self._stop_listing()
        self.listing = {'path': path, 'stream': client.NdjsonStream('/ls_stream', {'path': path}), 'opened': False, 'done': False,
                        'fall_back': fall_back}
        listing = self.listing # each stream's messages are checked against the browser's current listing, so a left folder's are ignored
        listing['stream'].message.connect(lambda message: self._on_listing_message(listing, message))
        listing['stream'].failed.connect(lambda error: self._on_listing_message(listing, {'error': f'Lost contact with the gateway: {error}'}))
        listing['stream'].start()
        self._show_listing_status()

    def _stop_listing(self):
        if self.listing is not None and not self.listing['done']:
            self.listing['stream'].stop()

        self.listing = None

    def done(self, result):
        self._stop_listing() # e.g. Add while a big folder is still loading
        super().done(result)

    def _on_listing_message(self, listing, message):
        if listing is not self.listing:
            return

        if 'error' in message:
            listing['done'] = True

            if not listing['opened'] and listing['fall_back'] and listing['path'] not in ('', '/'):
                self._load(posixpath.dirname(listing['path'].rstrip('/')) if listing['path'].startswith('/') else '', fall_back=True)
                return

            where = self.current_path if listing['opened'] else listing['path'] or 'home folder'
            self.message_label.setText(f'Could not open {where}: {message["error"]}' if not listing['opened'] else f'Could not list all of {where}: {message["error"]}')
            self.message_label.setStyleSheet(ERROR_STYLE)
            self.message_label.setVisible(True)
            self.path_input.setText(self.current_path)
            return

        if 'path' in message: # opened: the folder shown changes now
            listing['opened'] = True
            self.current_path = message['path']
            self.path_input.setText(self.current_path)
            self.file_list.clear()
            self.sort_keys = []

        self._add_entries(message.get('entries', ()))
        listing['done'] = bool(message.get('done'))
        self._show_listing_status()
        self._update_add_button()

    def _add_entries(self, entries):
        """Puts a batch of a folder's entries in their places in the list (folders first, then by name), leaving the scroll and selection alone."""

        self.file_list.setUpdatesEnabled(False)

        for entry in entries:
            name = entry['name']

            if name.startswith('.'):
                continue

            if entry['is_dir']:
                item = _list_item('folder', name)
                item.setData(Qt.ItemDataRole.UserRole, ('dir', name))
            elif self.folders_only:
                continue
            elif name.lower().endswith(('.tif', '.tiff')):
                item = _list_item('satellite', f'{name}    ·  {_format_size(entry["size"])}')
                item.setData(Qt.ItemDataRole.UserRole, ('tiff', name))
            elif name.lower().endswith('.vrt'):
                item = _list_item('map', f'{name}    ·  {_format_size(entry["size"])}')
                item.setData(Qt.ItemDataRole.UserRole, ('vrt', name))
            elif name.lower().endswith('.zip'):
                item = _list_item('clamp', f'{name}    ·  {_format_size(entry["size"])}')
                item.setData(Qt.ItemDataRole.UserRole, ('zip', name))
            else:
                continue

            key = (not entry['is_dir'], name.lower(), name)
            position = bisect.bisect(self.sort_keys, key)
            self.sort_keys.insert(position, key)
            self.file_list.insertItem(position, item)

            if entry['is_dir'] and name == self.select_when_listed: # the folder just made: selected, so Choose picks it
                self.select_when_listed = None
                self.file_list.clearSelection()
                item.setSelected(True)
                self.file_list.scrollToItem(item)

        self.file_list.setUpdatesEnabled(True)

    def _new_folder(self):
        """Asks for a name, makes the folder in the folder shown, and shows it there, selected."""

        if not self.current_path:
            return

        name, ok = QInputDialog.getText(self, 'New folder', f'Name of the new folder in {self.current_path}:')
        name = name.strip()

        if not ok or not name:
            return

        if '/' in name or name in ('.', '..'):
            self._show_folder_error(f'"{name}" can\'t be a folder name: it can\'t contain / or be . or ..')
            return

        result = client.post('/mkdir', {'path': posixpath.join(self.current_path, name)})

        if 'error' in result:
            self._show_folder_error(f'Could not make {name}: {result["error"]}')
            return

        self.select_when_listed = name
        self._load(self.current_path) # listed again, so it appears in its place

    def _show_folder_error(self, text):
        self.message_label.setText(text)
        self.message_label.setStyleSheet(ERROR_STYLE)
        self.message_label.setVisible(True)

    def _show_listing_status(self):
        """'Loading...' with the count so far while a folder is listed; once it's done, nothing, or that it has nothing to show."""

        listing, count = self.listing, self.file_list.count()

        if listing is None or not listing['opened']:
            text = 'Loading...' if listing is not None else ''
        elif not listing['done']:
            text = f'Loading... {count:,} item{"s" if count != 1 else ""} so far'
        elif count:
            text = ''
        else:
            text = 'No folders here.' if self.folders_only else 'No folders, TIFFs, VRTs, or zip files here.'

        self.message_label.setText(text)
        self.message_label.setStyleSheet('')
        self.message_label.setVisible(bool(text))

    def _go_up(self):
        self._load(posixpath.dirname(self.current_path.rstrip('/')) or '/')

    def _on_item_double_clicked(self, item):
        kind, name = item.data(Qt.ItemDataRole.UserRole)

        if kind == 'dir':
            self._load(posixpath.join(self.current_path, name))
        else:
            self.accept()

    def _update_add_button(self):
        if self.folders_only: # the open folder can always be chosen
            self.add_button.setEnabled(bool(self.current_path))
            return

        tiffs, zips = self.selected_paths(), self.selected_zips()
        num_vrts = sum(path.lower().endswith('.vrt') for path in tiffs)
        counts = [f'{count} {kind}{"s" if count > 1 else ""}' for count, kind in ((len(tiffs) - num_vrts, 'TIFF'), (num_vrts, 'VRT'), (len(zips), 'zip file'))
                  if count]

        if len(counts) > 2:
            listed = f'{", ".join(counts[:-1])}, and {counts[-1]}'
        elif len(counts) == 2:
            listed = f'{counts[0]} and {counts[1]}'
        else:
            listed = counts[0] if counts else 'Nothing'

        self.merge_container.set_text(f'{listed} selected') # e.g. "3 TIFFs, 1 VRT, and 1 zip file selected"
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
        """
        A name for the selection: one file's own name, or the selected files' shared start followed by the range of the parts that differ, cut at a
        separator so they're whole (e.g. ortho_0003.tif ... ortho_0017.tif → ortho_0003-0017). Just the shared start (ortho_00) was the same for most
        selections in a series, and a mosaic whose name exists is reused, so another selection could get the earlier mosaic.
        """

        names = sorted(posixpath.splitext(posixpath.basename(path))[0] for path in tiffs + zips)

        if len(names) == 1:
            return names[0]

        common = os.path.commonprefix(names)
        cut = max(common.rfind(separator) for separator in ' _-.') + 1 # 0 when there's no separator: the whole names differ
        base = common[:cut].rstrip(' _-.')
        span = f'{names[0][cut:]}-{names[-1][cut:]}'

        return f'{base}_{span}' if base else span

    def chosen_folder(self):
        """With folders_only: the selected folder, or the open one if none is selected."""

        selected = [item.data(Qt.ItemDataRole.UserRole)[1] for item in self.file_list.selectedItems()]

        return posixpath.join(self.current_path, selected[0]) if selected else self.current_path

    def selected_paths(self):
        """Selected TIFFs and VRTs (rasters shown as they are or copied; not zip files)."""

        return [posixpath.join(self.current_path, item.data(Qt.ItemDataRole.UserRole)[1])
                for item in self.file_list.selectedItems() if item.data(Qt.ItemDataRole.UserRole)[0] in ('tiff', 'vrt')]

    def selected_zips(self):
        return [posixpath.join(self.current_path, item.data(Qt.ItemDataRole.UserRole)[1])
                for item in self.file_list.selectedItems() if item.data(Qt.ItemDataRole.UserRole)[0] == 'zip']

    def merge_selected(self):
        return not self.merge_container.isHidden() and self.merge_radio.isChecked() # isHidden, not isVisible: the dialog is closed when this is read

    def merged_name(self):
        """The mosaic's name, usable as a file name (no extension)."""

        name = self.merge_name_input.text().strip().replace('/', '_')

        return name[:-len(posixpath.splitext(name)[1])] if name.lower().endswith(('.tif', '.tiff', '.vrt')) else name
