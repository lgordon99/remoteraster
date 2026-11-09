"""
RemoteRaster's look, in GeoLABEL's style with RemoteRaster's colors (the blue and green of its icon): a gradient background,
translucent rounded section boxes, rounded buttons and fields. Shared by the panel (plugin.py) and the dialogs (dialogs.py).
"""

GRADIENT = 'qlineargradient(x1: 0, y1: 0, x2: 0, y2: 1, stop: 0 #6fa8e6, stop: 1 #b7e2c6)'

def background_style(object_name):
    """The gradient background, for one widget (by its object name) so its children keep their own backgrounds."""

    return f'QWidget#{object_name} {{ background: {GRADIENT}; }}'

PANEL_STYLE = background_style('remoterasterContainer')
BOX_STYLE = 'QGroupBox { border: none; font-weight: bold; background-color: rgba(240, 240, 240, 0.8); border-radius: 4px; margin-top: 25px; }'
BUTTON_STYLE = ('QPushButton { border: none; border-radius: 4px; padding: 6px 12px; background-color: #2a72c4; color: #ffffff; } '
                'QPushButton:hover { background-color: #1f5fa8; } '
                'QPushButton:disabled { color: #d0d8e0; background-color: #7a9bb8; }')
SECONDARY_BUTTON_STYLE = ('QPushButton { border: 1px solid #9fbfe3; border-radius: 4px; padding: 5px 12px; background-color: #ffffff; color: #1f5fa8; } '
                          'QPushButton:hover { background-color: #e3edf9; } '
                          'QPushButton:disabled { color: #9aa8b5; border-color: #d0d8e0; background-color: #f4f6f8; }')
INPUT_STYLE = ('QLineEdit { border: 1px solid #ced4da; border-radius: 4px; padding: 4px 8px; background-color: #ffffff; color: #2c3e50; } '
               'QLineEdit:hover, QLineEdit:focus { border-color: #1f5fa8; } '
               'QLineEdit:disabled { color: #9aa8b5; background-color: #f4f6f8; }')
PROGRESS_STYLE = ('QProgressBar { border: 1px solid #ced4da; border-radius: 4px; background-color: #ffffff; text-align: center; min-height: 18px; } '
                  'QProgressBar::chunk { border-radius: 3px; background-color: #8fc3a5; }')
LIST_STYLE = ('QListWidget { border: 1px solid #ced4da; border-radius: 6px; padding: 4px; background-color: #ffffff; color: #2c3e50; outline: none; } '
              'QListWidget::item { padding: 5px 8px; border-radius: 4px; } '
              'QListWidget::item:hover { background-color: #e3edf9; } '
              'QListWidget::item:selected { background-color: #2a72c4; color: #ffffff; }')
ERROR_STYLE = 'color: #b3261e;'
