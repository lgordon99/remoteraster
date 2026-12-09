"""
RemoteRaster's small icons. Where the system has an emoji font with the emoji (🔐, 📁, ...), the emoji is shown, as before; where it doesn't (some
Linux systems), an icon drawn here as SVG in a similar style. The file browser's back and home buttons always use the drawn ones, so they match.
Shared by the panel (plugin.py) and the dialogs (dialogs.py).
"""

# IMPORTS #
from qgis.PyQt.QtCore import Qt
from functools import lru_cache
from qgis.PyQt.QtGui import QFont, QFontDatabase, QFontMetrics, QIcon, QImage, QPainter, QPixmap
from qgis.PyQt.QtWidgets import QGroupBox, QStyle, QStyleOptionGroupBox
import math

# ICONS #
def _svg(body):
    return f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 32 32">{body}</svg>'

SVG = {
    # A padlock (the login)
    'lock': _svg('<path d="M10 14 V10.5 a6 6 0 0 1 12 0 V14" fill="none" stroke="#8e939b" stroke-width="3"/>'
                 '<rect x="5.5" y="13.5" width="21" height="16" rx="3.5" fill="#f6b51e" stroke="#c98a07" stroke-width="1.2"/>'
                 '<circle cx="16" cy="20" r="2.3" fill="#7a5205"/><rect x="15" y="21" width="2" height="4.5" rx="1" fill="#7a5205"/>'),
    # A folded map (rasters)
    'map': _svg('<path d="M3 7.5 L11 4.5 L21 7.5 L29 4.5 V24.5 L21 27.5 L11 24.5 L3 27.5 Z" fill="#8fd0f2" stroke="#3f8fc2" stroke-width="1.2" '
                'stroke-linejoin="round"/>'
                '<path d="M11 4.5 V24.5 M21 7.5 V27.5" stroke="#3f8fc2" stroke-width="1"/>'
                '<path d="M5 11 C7 9 10 10 10 13 C10 16 7 17 6 15 Z M14 12 C17 10 20 12 19 15 C18 18 14 18 13 16 Z M23 16 C25 14 28 15 27 18 '
                'C26 21 23 21 22 19 Z" fill="#62b84a"/>'),
    # A puzzle piece (tiles)
    'puzzle': _svg('<path d="M5 10 H11 a3.5 3.5 0 1 1 7 0 H24 V15.5 a3.5 3.5 0 1 1 0 7 V28 H5 Z" fill="#4cb050" stroke="#2e7d32" stroke-width="1.3" '
                   'stroke-linejoin="round"/>'),
    # A cloud (adding remote rasters)
    'cloud': _svg('<path d="M9 25 H24 a5.5 5.5 0 0 0 0.5 -11 a8 8 0 0 0 -15.3 -1.6 A6.3 6.3 0 0 0 9 25 Z" fill="#ffffff" stroke="#c4d6ea" '
                  'stroke-width="1.2"/>'),
    # A folder
    'folder': _svg('<path d="M3 8.5 a2 2 0 0 1 2 -2 H12 l3 3 H27 a2 2 0 0 1 2 2 V24.5 a2 2 0 0 1 -2 2 H5 a2 2 0 0 1 -2 -2 Z" fill="#4f9fe0"/>'
                   '<rect x="3" y="12" width="26" height="14.5" rx="2" fill="#7cc0f4"/>'),
    # A satellite (a TIFF, usually remote sensing imagery); light edges, so its blue panels show on a selected (blue) list row too
    'satellite': _svg('<g transform="rotate(-40 16 16)">'
                      '<rect x="0.5" y="12.5" width="9" height="7" fill="#4f8ef5" stroke="#e8f0ff" stroke-width="1.2"/>'
                      '<path d="M3.5 12.5 V19.5 M6.5 12.5 V19.5 M25.5 12.5 V19.5 M28.5 12.5 V19.5" stroke="#e8f0ff" stroke-width="0.8"/>'
                      '<rect x="22.5" y="12.5" width="9" height="7" fill="#4f8ef5" stroke="#e8f0ff" stroke-width="1.2"/>'
                      '<path d="M9.5 16 H12 M20 16 H22.5" stroke="#6b7280" stroke-width="1.5"/>'
                      '<rect x="12" y="10.5" width="8" height="11" rx="1.5" fill="#cfd4dc" stroke="#6b7280" stroke-width="1"/>'
                      '<path d="M16 10.5 V6.5" stroke="#6b7280" stroke-width="1.3"/><circle cx="16" cy="5.5" r="1.6" fill="#e0533d"/></g>'),
    # A clamp (a zip file: files pressed together)
    'clamp': _svg('<path d="M7 5 H21 V9.5 H12 V22.5 H21 V27 H7 Z" fill="#8d99a8" stroke="#5e6976" stroke-width="1" stroke-linejoin="round"/>'
                  '<rect x="18" y="2" width="9" height="2.6" rx="1.2" fill="#5e6976"/><rect x="21.2" y="4" width="2.6" height="13" fill="#c3c9d1"/>'
                  '<rect x="18.5" y="16.5" width="8" height="3" rx="0.8" fill="#5e6976"/>'),
    # The file browser's buttons, in the secondary buttons' blue (style.SECONDARY_BUTTON_STYLE)
    'back': _svg('<path d="M4 16 L16 5 V12 H28 V20 H16 V27 Z" fill="#1f5fa8"/>'),
    'home': _svg('<path d="M16 3 L30 16 H25.6 V29 H19.2 V21 H12.8 V29 H6.4 V16 H2 Z" fill="#1f5fa8"/>'),
}

EMOJI = {'lock': '🔐', 'map': '🗺️', 'puzzle': '🧩', 'cloud': '☁️', 'folder': '📁', 'satellite': '🛰️', 'clamp': '🗜️'}

@lru_cache(maxsize=None)
def _emoji_families():
    """The system's emoji fonts (e.g. Apple Color Emoji, Noto Color Emoji, Segoe UI Emoji), which Qt falls back to for emoji."""

    try:
        families = QFontDatabase.families() # Qt 6: a static method
    except TypeError:
        families = QFontDatabase().families() # Qt 5: needs an instance

    return tuple(family for family in families if any(word in family.lower() for word in ('emoji', 'symbola', 'twemoji', 'joypixels')))

@lru_cache(maxsize=None)
def emoji_available(name):
    """Whether one of the system's emoji fonts has this icon's emoji (its first character; the rest only asks for color)."""

    codepoint = ord(EMOJI[name][0])

    return any(QFontMetrics(QFont(family)).inFontUcs4(codepoint) for family in _emoji_families())

def labelled(name, text, size=16, separator=' '):
    """(text, icon) for a title, button or list entry: the emoji before the text where the system has it (icon None), else the text and a drawn icon."""

    if emoji_available(name):
        return f'{EMOJI[name]}{separator}{text}', None

    return text, icon(name, size)

def pixmap(name, size):
    """An icon as a pixmap of size × size pixels, drawn at twice that (and scaled down) so it stays sharp on high-resolution screens."""

    image = QImage.fromData(SVG[name].encode(), 'SVG')
    result = QPixmap.fromImage(image.scaled(size * 2, size * 2, Qt.AspectRatioMode.KeepAspectRatio, Qt.TransformationMode.SmoothTransformation))
    result.setDevicePixelRatio(2)

    return result

def icon(name, size=16):
    """An icon, the same in every state: Qt otherwise tints it on a selected list row, which washed out the file browser's icons."""

    image = pixmap(name, size)
    result = QIcon()

    for mode in (QIcon.Mode.Normal, QIcon.Mode.Active, QIcon.Mode.Selected):
        result.addPixmap(image, mode)

    return result

class IconGroupBox(QGroupBox):
    """
    A group box with an icon before its title: the emoji, as text, where the system has it; otherwise a drawn icon (a title can only be text),
    painted in room left for it by leading spaces.
    """

    ICON_SIZE = 20 # about the height of the bold title's capitals and descenders, as an emoji would be

    def __init__(self, title, icon_name, parent=None):
        super().__init__(parent)
        self.emoji = EMOJI[icon_name]
        self.icon_name = None if emoji_available(icon_name) else icon_name
        self.set_text(title)

    def set_text(self, title):
        """Sets the title's text, keeping the icon before it."""

        if self.icon_name is None:
            self.setTitle(f'{self.emoji} {title}')
            return

        bold = QFont(self.font())
        bold.setBold(True) # the boxes' titles are bold (style.BOX_STYLE)
        spaces = math.ceil((self.ICON_SIZE + 5) / max(1, QFontMetrics(bold).horizontalAdvance(' ')))
        self.setTitle(' ' * spaces + title)

    def paintEvent(self, event):
        super().paintEvent(event)

        if self.icon_name is None: # the emoji is in the title
            return
        option = QStyleOptionGroupBox()
        self.initStyleOption(option)
        label = self.style().subControlRect(QStyle.ComplexControl.CC_GroupBox, option, QStyle.SubControl.SC_GroupBoxLabel, self)

        painter = QPainter(self)
        painter.drawPixmap(label.left(), label.center().y() - self.ICON_SIZE // 2 + 1, pixmap(self.icon_name, self.ICON_SIZE))
        painter.end()
