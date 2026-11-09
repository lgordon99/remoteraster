def classFactory(iface):
    """QGIS plugin entry point."""

    from .plugin import RemoteRaster

    return RemoteRaster(iface)
