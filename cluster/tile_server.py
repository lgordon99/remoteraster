"""
Display tile server for RemoteRaster.
Runs in a Slurm job (submitted by the gateway) on a compute node, next to the data, and renders small Web Mercator map tiles
that QGIS shows as an XYZ layer through the SSH gateway's tunnel, so only screen-sized images cross the network.
Run: python tile_server.py  (prints "hostname port" first, then serves on that port)
"""

# IMPORTS #
import os

os.environ.setdefault('GDAL_CACHEMAX', '512') # MB; GDAL's default is a share of the node's RAM, which can exceed the job's memory limit

from fastapi import FastAPI
from fastapi.responses import Response
from functools import lru_cache
from rasterio.enums import ColorInterp
from rio_tiler.colormap import apply_cmap, cmap
from rio_tiler.errors import TileOutsideBounds
from rio_tiler.io import Reader
from rio_tiler.utils import render
import hmac
import numpy as np
import rasterio
import socket
import uvicorn

# GLOBAL #
app = FastAPI()
TILE_SIZE = 256
JPEG_QUALITY = 85
TOKEN = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '.tile_token')).read().strip() # written by the gateway; same secret as the plugin's
SINGLE_BAND_COLORMAP = cmap.get('gnuplot2') # rio-tiler's ColorMaps registry: look up by name with .get (it isn't subscriptable)
TRANSPARENT_TILE = render(np.zeros((1, TILE_SIZE, TILE_SIZE), dtype='uint8'), mask=np.zeros((TILE_SIZE, TILE_SIZE), dtype='uint8'), img_format='PNG')

# FUNCTIONS #
@lru_cache(maxsize=256) # caches the style for each TIFF
def tile_style(path, modification_time, bands):
    """
    How a TIFF is drawn. bands: the bands to show; 3 or more → the first three as RGB, 1 or 2 → the first as a single band.
    With none chosen: 3 or more bands as RGB from bands 1-3 (as the plugin's band window suggests), otherwise band 1 as a single band.
    Single bands use the gnuplot2 color map. Bands that aren't 8-bit are stretched between their own min and max.
    'alpha': the alpha band to read along with them, when the TIFF also has a no data value: rio-tiler then masks by the value alone and ignores
    the alpha band (without a value it uses the alpha band itself), but RemoteRaster's rule counts alpha 0 as no data too (see display_mask).
    modification_time is part of the cache key so a rewritten file is restyled.
    """

    with rasterio.open(path) as src:
        bands = tuple(band for band in bands if 1 <= band <= src.count)

        if bands:
            indexes = bands[:3] if len(bands) >= 3 else bands[:1]
        else:
            indexes = (1, 2, 3) if src.count >= 3 else (1,)

        if src.dtypes[0] == 'uint8':
            rescales = None
        else:
            # each band's min and max from the coarsest overview (fast; overview averaging can pull extremes in slightly)
            factor = (src.overviews(1) or [max(1, max(src.width, src.height) // 1024)])[-1]
            rescales = []

            for band in indexes:
                data = src.read(band, out_shape=(max(1, src.height // factor), max(1, src.width // factor)), masked=True)
                rescales.append((float(data.min()), float(data.max())) if data.count() else (0.0, 1.0))

        alpha = next((band for band, interpretation in enumerate(src.colorinterp, start=1) if interpretation == ColorInterp.alpha), None)

        return {'indexes': indexes, 'rescales': rescales, 'alpha': alpha if src.nodata is not None and alpha not in indexes else None}

def to_display(data, rescales):
    """Converts tile data to 8-bit for display, stretching each band between its min and max unless the data is already 8-bit."""

    if rescales is None:
        return data.astype('uint8')

    display = np.empty(data.shape, dtype='uint8')

    for band, (low, high) in enumerate(rescales):
        display[band] = np.clip((data[band].astype('float64') - low) / ((high - low) or 1) * 255, 0, 255)

    return display

def display_mask(image, num_drawn, alpha_values=None):
    """
    255 where a tile pixel has data, 0 where it doesn't (8-bit, as render expects). Not rio-tiler's image.mask, which is in the data's own type:
    for Float32 it is the type's minimum and maximum, never 0, so no data pixels came out opaque (and black, at the bottom of the color map).
    RemoteRaster's rule: a pixel is no data when every drawn band equals the no data value, or its alpha is 0. Without a no data value rio-tiler
    gives the alpha band as alpha_mask; with one, the alpha band is read along with the drawn bands (the first num_drawn) and given as alpha_values.
    """

    if image.alpha_mask is not None:
        return np.where(image.alpha_mask > 0, 255, 0).astype('uint8')

    empty = np.ma.getmaskarray(image.array)[:num_drawn].all(axis=0)

    if alpha_values is not None:
        empty |= alpha_values == 0

    return np.where(empty, 0, 255).astype('uint8')

# ROUTES #

@app.get('/health')
def health():
    return {'status': 'ok'}

@app.get('/tiles/{token}/{z}/{x}/{y}')
def tile(token: str, z: int, x: int, y: int, path: str, bands: str = '', v: str = ''):
    """
    One 256 x 256 Web Mercator tile of the TIFF at `path`. JPEG when every pixel has data, PNG with transparency otherwise.
    `bands`: comma-separated bands to show (see tile_style). `v` only busts QGIS's tile cache.
    """

    if not hmac.compare_digest(token, TOKEN): # if the token in the request is not the same as the token in the file
        return Response(status_code=403) # forbidden

    # Get the style for the TIFF
    try:
        style = tile_style(path, modification_time=os.stat(path).st_mtime, bands=tuple(int(band) for band in bands.split(',') if band.strip().isdigit()))
    except OSError:
        return Response(status_code=404) # not found

    # Get the tile data
    try:
        with Reader(path) as cog:
            image = cog.tile(x, y, z, tilesize=TILE_SIZE, indexes=style['indexes'] + ((style['alpha'],) if style['alpha'] else ()))
    except TileOutsideBounds:
        return Response(content=TRANSPARENT_TILE, media_type='image/png')

    num_drawn = len(style['indexes'])
    data = to_display(image.data[:num_drawn], style['rescales'])
    mask = display_mask(image, num_drawn, image.data[num_drawn] if style['alpha'] else None)

    if data.shape[0] == 1: # single band: gnuplot2 color map
        data, _ = apply_cmap(data, SINGLE_BAND_COLORMAP)
        data = data[:3]

    if mask.all(): # if all the pixels are data
        return Response(content=render(data, img_format='JPEG', quality=JPEG_QUALITY), media_type='image/jpeg')
    else:
        return Response(content=render(data, mask=mask, img_format='PNG'), media_type='image/png')

def free_port(first=9001, last=9099):
    """The first free port from 9001 on. A fixed range (not a random high port) because compute-node firewalls may block the ephemeral port range."""

    for port in range(first, last + 1):
        with socket.socket() as probe:
            try:
                probe.bind(('', port))
                return port
            except OSError: # in use, e.g. by another user's job on the same node
                continue

    raise RuntimeError(f'No free port between {first} and {last}')

if __name__ == '__main__':
    port = free_port()
    print(f'{socket.gethostname()} {port}', flush=True) # first line of tile_server.out: where the gateway forwards to
    uvicorn.run(app, host='0.0.0.0', port=port, log_level='warning')
