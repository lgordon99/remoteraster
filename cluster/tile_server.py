"""
Tile server for RemoteRaster.
Runs in a Slurm job (submitted by the gateway) on a compute node, next to the data, and renders small Web Mercator map tiles
that QGIS shows as an XYZ layer through the SSH gateway's tunnel, so only screen-sized images cross the network.
Run: python tile_server.py  (prints "hostname port" first, then serves on that port)
"""

# IMPORTS #
import os

os.environ.setdefault('GDAL_CACHEMAX', '512') # MB; GDAL's default is a share of the node's RAM, which can exceed the job's memory limit
os.environ.setdefault('GDAL_DISABLE_READDIR_ON_OPEN', 'EMPTY_DIR')

from fastapi import FastAPI, Request
from fastapi.responses import Response
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from rasterio.enums import ColorInterp
from rasterio.io import MemoryFile
from rasterio.transform import from_bounds
from rio_tiler.colormap import apply_cmap, cmap
from rio_tiler.errors import TileOutsideBounds
from rio_tiler.io import Reader
from rio_tiler.utils import render
import asyncio
import hmac
import numpy as np
import rasterio
import socket
import threading
import uvicorn
import warnings

# GLOBAL #
app = FastAPI(telemetry={'tracing': False, 'metrics': False, 'logs': False})
TILE_SIZE = 256

# morecantile's Web Mercator grid lists zoom levels 0 to 24 and works out deeper ones (to 30, the layers' last) from its scale, correctly, with a warning
warnings.filterwarnings('ignore', message='TileMatrix not found for level')
TOKEN = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), '.tile_token')).read().strip() # written by the gateway; same secret as the plugin's
JPEG_QUALITY = 85 # tiles with data in every pixel: several times smaller than a lossless PNG, for SSH connections that carry only ~0.35 MB/s
SINGLE_BAND_COLORMAP = cmap.get('gnuplot2') # rio-tiler's ColorMaps registry: look up by name with .get (it isn't subscriptable)
# QGIS stores tiles in its disk cache either way, but reuses them only with a freshness header: without one, every tile of an area seen
# before crossed the slow SSH connection again. A tile's URL never shows other content: it holds the session's token and a version that is new
# for each tile layer and changes with its bands or no data value (the plugin's VERSION_PROPERTY). Errors don't get it, so they're never reused
CACHE_HEADERS = {'Cache-Control': 'private, max-age=86400, immutable'}
TRANSPARENT_TILE = render(np.zeros((1, TILE_SIZE, TILE_SIZE), dtype='uint8'), mask=np.zeros((TILE_SIZE, TILE_SIZE), dtype='uint8'), img_format='PNG')
# Tiles render a few at a time, in the order they were asked for, each checking first that QGIS still wants it (see tile). Two per CPU, so one
# can wait on storage while another uses the CPU
RENDER_SLOTS = 2 * len(os.sched_getaffinity(0))
render_slots = None # an asyncio.Semaphore, made in the server's event loop on first use
# Tiles render in these threads, each keeping its own open Readers (see open_reader). As many as the slots, not Starlette's pool of up to 40,
# which would open each file in every thread it happened to use, with few reuses
render_pool = ThreadPoolExecutor(max_workers=RENDER_SLOTS)
OPEN_READERS = 32 # files each render thread keeps open
thread_state = threading.local()
skipped = {'tiles': 0} # requests QGIS gave up on before their turn came, reported by /health

# FUNCTIONS #
@lru_cache(maxsize=256) # one style for each TIFF, modification time and choice of bands
def tile_style(path, modification_time, bands):
    """
    How a TIFF is drawn. bands: the bands to show; 3 or more → the first three as RGB, 1 or 2 → the first as a single band.
    With none chosen: 3 or more bands as RGB from bands 1-3 (as the plugin's suggested_bands), otherwise band 1 as a single band.
    Single bands use the gnuplot2 color map. Bands that aren't 8-bit are stretched between their own min and max.
    'alpha': the alpha band to read along with them, when the TIFF also has a no data value: rio-tiler then masks by the no data value alone and ignores
    the alpha band (without a no data value it uses the alpha band itself), but RemoteRaster's rule counts alpha 0 as no data too (see display_mask).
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
            # each band's min and max from the coarsest overview, or a read about 1024 px across without overviews (fast; overview averaging can pull
            # extremes in slightly)
            factor = (src.overviews(1) or [max(1, max(src.width, src.height) // 1024)])[-1]
            rescales = []

            for band in indexes:
                data = src.read(band, out_shape=(max(1, src.height // factor), max(1, src.width // factor)), masked=True)
                rescales.append((float(data.min()), float(data.max())) if data.count() else (0.0, 1.0))

        alpha = next((band for band, interpretation in enumerate(src.colorinterp, start=1) if interpretation == ColorInterp.alpha), None)

        return {'indexes': indexes, 'rescales': rescales, 'alpha': alpha if src.nodata is not None and alpha not in indexes else None}

def open_reader(path, modification_time):
    """
    An open Reader for the TIFF at `path`, kept between tiles in this thread (Readers aren't thread-safe): opening one for every tile cost 25 to
    40% of a tile's render time (FASRC, netscratch), as GDAL's cached blocks and a mosaic's open sources went with it. Reopened when the file's
    modification time changes; the least recently used is closed when the thread has OPEN_READERS.
    """

    readers = getattr(thread_state, 'readers', None)

    if readers is None:
        readers = thread_state.readers = OrderedDict() # {path: (modification time, Reader)}, least recently used first

    entry = readers.pop(path, None)

    if entry is not None and entry[0] != modification_time:
        entry[1].close()
        entry = None

    if entry is None:
        while len(readers) >= OPEN_READERS:
            _, (_, oldest) = readers.popitem(last=False)
            oldest.close()

        entry = (modification_time, Reader(path))

    readers[path] = entry # last: the most recently used

    return entry[1]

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
    return {'status': 'ok', 'skipped_tiles': skipped['tiles']}

@app.get('/tiles/{token}/{z}/{x}/{y}')
async def tile(request: Request, token: str, z: int, x: int, y: int, path: str, bands: str = '', native_zoom: int = 0, v: str = ''):
    """
    One 256 x 256 Web Mercator tile of the TIFF at `path`: JPEG when every pixel has data (small, for slow connections), otherwise PNG, transparent
    where there's no data.
    `bands`: comma-separated bands to show (see tile_style). `native_zoom`: the zoom level matching the raster's resolution (the plugin's), from which
    tiles are always PNG. `v` only busts QGIS's tile cache.
    A pan or zoom asks for dozens of tiles at once, and QGIS gives up on (closes) those of a view it has left. Rendered regardless, they held up
    the ones on screen until QGIS's own requests timed out, so a tile whose connection has closed by its turn is skipped.
    """

    global render_slots

    if not hmac.compare_digest(token, TOKEN): # if the token in the request is not the same as the token in the file
        return Response(status_code=403) # forbidden

    if render_slots is None:
        render_slots = asyncio.Semaphore(RENDER_SLOTS)

    async with render_slots:
        if await request.is_disconnected():
            skipped['tiles'] += 1
            return Response(status_code=499) # client closed the request (nginx's code); nobody reads it

        # From the raster's own resolution on, its pixels are big enough to see, and JPEG's artifacts with them (even at quality 95), so those
        # tiles are lossless: 126 KB a tile against 19 KB as JPEG (FASRC mosaic, z21), about 18 s a screen against 3 s
        lossless = bool(native_zoom) and z >= native_zoom

        return await asyncio.get_running_loop().run_in_executor(render_pool, render_tile, path, z, x, y, bands, lossless)

def render_tile(path, z, x, y, bands, lossless=False):
    """A tile as an image response (see tile)."""

    # Get the style for the TIFF, and its open Reader
    try:
        modification_time = os.stat(path).st_mtime # each tile, so a rewritten file is never drawn from its old data (a stat takes about 10 µs)
        style = tile_style(path, modification_time=modification_time, bands=tuple(int(band) for band in bands.split(',') if band.strip().isdigit()))
        cog = open_reader(path, modification_time)
    except OSError:
        return Response(status_code=404) # not found

    # Get the tile data
    try:
        image = cog.tile(x, y, z, tilesize=TILE_SIZE, indexes=style['indexes'] + ((style['alpha'],) if style['alpha'] else ()))
    except TileOutsideBounds:
        return Response(content=TRANSPARENT_TILE, media_type='image/png', headers=CACHE_HEADERS)

    num_drawn = len(style['indexes'])
    data = to_display(image.data[:num_drawn], style['rescales'])
    mask = display_mask(image, num_drawn, image.data[num_drawn] if style['alpha'] else None)

    if data.shape[0] == 1: # single band: gnuplot2 color map
        data, _ = apply_cmap(data, SINGLE_BAND_COLORMAP)
        data = data[:3]

    if mask.all() and not lossless: # every pixel has data: no transparency needed
        return Response(content=render(data, img_format='JPEG', quality=JPEG_QUALITY), media_type='image/jpeg', headers=CACHE_HEADERS)

    return Response(content=render(data, mask=mask, img_format='PNG'), media_type='image/png', headers=CACHE_HEADERS)

@app.get('/backdrop/{token}')
async def backdrop(token: str, path: str, bands: str = '', size: int = 2048):
    """
    The whole raster as one small image, at most `size` pixels on its longest side, drawn like its tiles: a GeoTIFF in the raster's own CRS, JPEG
    compressed, with a mask where there's no data. The plugin shows it under the tile layer, from a local file, so a zoom shows a blurred picture
    while the new tiles arrive rather than a blank map: QGIS's XYZ layers only draw stretched lower-zoom tiles in preview renders.
    """

    global render_slots

    if not hmac.compare_digest(token, TOKEN):
        return Response(status_code=403)

    if render_slots is None:
        render_slots = asyncio.Semaphore(RENDER_SLOTS)

    async with render_slots:
        return await asyncio.get_running_loop().run_in_executor(render_pool, render_backdrop, path, bands, max(256, min(size, 8192)))

def render_backdrop(path, bands, size):
    """A backdrop as an image response (see backdrop)."""

    try:
        modification_time = os.stat(path).st_mtime
        style = tile_style(path, modification_time=modification_time, bands=tuple(int(band) for band in bands.split(',') if band.strip().isdigit()))
        cog = open_reader(path, modification_time)
    except OSError:
        return Response(status_code=404)

    image = cog.preview(indexes=style['indexes'] + ((style['alpha'],) if style['alpha'] else ()), max_size=size) # from the overviews
    num_drawn = len(style['indexes'])
    data = to_display(image.data[:num_drawn], style['rescales'])
    mask = display_mask(image, num_drawn, image.data[num_drawn] if style['alpha'] else None)

    if data.shape[0] == 1: # single band: gnuplot2 color map
        data, _ = apply_cmap(data, SINGLE_BAND_COLORMAP)
        data = data[:3]

    _, height, width = data.shape
    profile = {'driver': 'GTiff', 'width': width, 'height': height, 'count': 3, 'dtype': 'uint8', 'crs': image.crs,
               'transform': from_bounds(*image.bounds, width, height), 'compress': 'JPEG', 'photometric': 'YCBCR', 'jpeg_quality': JPEG_QUALITY,
               'tiled': True, 'blockxsize': 256, 'blockysize': 256}

    with MemoryFile() as memory_file:
        with memory_file.open(**profile) as dataset:
            dataset.write(data)
            dataset.write_mask(mask) # an internal mask (GDAL's default for GTiff), kept losslessly beside the JPEG pixels

        return Response(content=memory_file.read(), media_type='image/tiff')

@app.get('/style/{token}')
def style(token: str, path: str, bands: str = ''):
    """
    How the tiles of the TIFF at `path` are drawn, so the plugin can draw its data layer the same way without QGIS computing statistics (slow over
    SSH, especially for a mosaic): {'indexes': the bands drawn, 'rescales': each one's [min, max] stretch, or None for 8-bit (not stretched),
    'colormap': the single-band color map's 256 colors, [r, g, b] for values 0 to 255}.
    """

    if not hmac.compare_digest(token, TOKEN):
        return Response(status_code=403)

    try:
        style = tile_style(path, modification_time=os.stat(path).st_mtime, bands=tuple(int(band) for band in bands.split(',') if band.strip().isdigit()))
    except OSError:
        return Response(status_code=404)

    return {'indexes': list(style['indexes']), 'rescales': style['rescales'],
            'colormap': [[int(channel) for channel in SINGLE_BAND_COLORMAP[value][:3]] for value in range(256)]} # numpy integers aren't JSON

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
    # Idle connections stay open (uvicorn's default closes them after 5 s), so tiles after a pause don't each wait for a new SSH channel to this
    # server, and requests don't race a connection being closed
    uvicorn.run(app, host='0.0.0.0', port=port, log_level='warning', timeout_keep_alive=3600)
