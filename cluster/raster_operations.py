"""
Raster operations that RemoteRaster runs on the cluster as tasks (through remote_tasks.py, one Slurm job for each set of arguments; the functions
starting with _ are helpers that run inside them):
reading headers QGIS's GDAL can't, previews for choosing no data values, checking TIFFs can be merged, COG copies of TIFFs, mosaic VRTs of several
TIFFs, and setting no data values.
"""

# IMPORTS #
from concurrent.futures import ThreadPoolExecutor, as_completed
from rasterio.enums import ColorInterp, MaskFlags, Resampling
from rasterio.windows import Window
from xml.sax.saxutils import escape
import base64
import io
import math
import multiprocessing
import numpy as np
import os
import json
import rasterio
import re
import threading
import zipfile
import zlib

# SHARED HELPERS #
def _allocated_cpus():
    """
    CPUs this process may use: REMOTERASTER_CPUS if the runner sets a budget (several jobs sharing one machine without Slurm),
    otherwise the Slurm job's allocation on a compute node (os.cpu_count would count the whole node).
    """

    if os.environ.get('REMOTERASTER_CPUS', '').isdigit():
        return int(os.environ['REMOTERASTER_CPUS'])

    return len(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else os.cpu_count() or 1

def _report(progress, done, total, message):
    """Reports progress to the progress callback."""

    if progress is not None:
        progress(done, total, message)

def _stage(progress, start, end):
    """
    A progress callback for one stage of a task that fills start to end (fractions) of the task's bar, so the task's progress only moves forward.
    Each stage reports its own 0 to 100%; this maps that into its share of the overall bar.
    The result is reported out of 1000 because progress counts are whole numbers (the plugin's progress bar takes integers): 1000 gives steps of
    0.1%, where 100 would move in 1% steps and look stuck during a long stage.
    """

    if progress is None:
        return None

    return lambda done, total, message: progress(round(1000 * (start + (end - start) * done / max(total, 1))), 1000, message)

def _write_text(path, text):
    """Writes a file as .partial first, so it appears complete or not at all."""

    with open(path + '.partial', 'w') as f:
        f.write(text)

    os.replace(path + '.partial', path)

def _check_nodata(value, dtype, name):
    """Raises if a no data value can't be stored in a raster's data type (e.g. 256 or -1 in an 8-bit TIFF)."""

    if value is None or np.issubdtype(np.dtype(dtype), np.floating):
        return

    info = np.iinfo(np.dtype(dtype))

    if float(value) != int(value) or not info.min <= value <= info.max:
        raise ValueError(f'No data value {value} does not fit the {dtype} values of {name} ({info.min} to {info.max})')

def _alpha_band(colorinterp):
    """The position (from 0) of a raster's alpha band among its color interpretations, or None."""

    return next((index for index, interpretation in enumerate(colorinterp) if interpretation == ColorInterp.alpha), None)

def _has_internal_mask(src):
    """Whether a TIFF has an internal mask (not one GDAL derives from its alpha band or no data value)."""

    flags = src.mask_flag_enums[0]

    return MaskFlags.per_dataset in flags and MaskFlags.alpha not in flags and MaskFlags.nodata not in flags

def _is_cog(width, height, block, coarsest):
    """
    Whether a TIFF can be read quickly at any zoom as it is: tiled in blocks of at most 1024 pixels, with overviews down to at most 1024 pixels
    (coarsest: the long side of its coarsest overview, or of the image); or at most 1024 pixels itself.
    """

    tiled = block[0] > 1 and block[1] < width and max(block) <= 1024

    return max(width, height) <= 1024 or (tiled and coarsest <= 1024)

def _overview_factors(width, height):
    """Returns overview levels (2, 4, 8, ...) down to ~256 pixels across."""

    factors = []

    while max(width, height) // (2 ** (len(factors) + 1)) >= 256: # while the largest dimension is at least 256 pixels across
        factors.append(2 ** (len(factors) + 1))

    return factors

# READING HEADERS #
def read_headers(paths, progress=None):
    """
    What the plugin reads from TIFF headers with QGIS's own GDAL, for TIFFs that GDAL can't open (its build lacks their compression codec, e.g.
    ZSTD), read here instead, where rasterio's GDAL has the codecs. Several at once, since opening one mostly waits on storage.
    Returns {path: {'nodata', 'bands': {'labels', 'types', 'descriptions', 'needs_choice', 'mask'} (as the plugin's _band_info), 'is_cog'} or {'error'}}.
    """

    def read(path):
        with rasterio.open(path) as src:
            if src.crs is None or not (src.crs.is_geographic or src.crs.is_projected): # as the plugin checks: the tiles couldn't be placed
                raise ValueError('it has no coordinate reference system, so it can\'t be placed on the map')

            labels, types = [], []

            for number, (interpretation, description) in enumerate(zip(src.colorinterp, src.descriptions), start=1):
                gdal_name = interpretation.name.capitalize() # GDAL's names: Red, Alpha, Gray, Undefined, ...
                name = description or ('' if interpretation in (ColorInterp.undefined, ColorInterp.gray) else gdal_name)
                labels.append(f'{number} – {name}' if name else str(number))
                types.append(interpretation.name)

            overviews = src.overviews(1)
            coarsest = max(src.width, src.height) // (overviews[-1] if overviews else 1)

            return {'nodata': src.nodata,
                    'bands': {'labels': labels, 'types': types, 'descriptions': [description or '' for description in src.descriptions],
                              'needs_choice': _needs_band_choice(types), 'mask': _has_internal_mask(src)},
                    'is_cog': _is_cog(src.width, src.height, src.block_shapes[0], coarsest)}

    def read_or_error(path):
        try:
            return read(path)
        except Exception as e:
            return {'error': str(e) or type(e).__name__}

    results = {}
    _report(progress, 0, len(paths), f'Reading headers: 0 of {len(paths)}')

    with ThreadPoolExecutor(max_workers=max(1, min(len(paths), 2 * _allocated_cpus()))) as pool:
        futures = {pool.submit(read_or_error, path): path for path in paths}

        for done, future in enumerate(as_completed(futures), start=1):
            results[futures[future]] = future.result()
            _report(progress, done, len(paths), f'Reading headers: {done} of {len(paths)}')

    return results

def _needs_band_choice(types):
    """Whether the band window opens for a raster with these color interpretations (e.g. 'red', 'alpha'); the same rule as the plugin's _band_info."""

    if len(types) >= 4:
        return types[:3] != ['red', 'green', 'blue'] or not all(kind == 'alpha' for kind in types[3:])

    if len(types) == 3:
        return types != ['red', 'green', 'blue']

    return len(types) == 2 and types[1] != 'alpha'

# PREVIEWS #
def preview_tiff(path, max_size=600):
    """
    A small preview of a TIFF for choosing its no data value before its COG copy is made: every Nth pixel (nearest neighbor), so only a sample of the
    file is read. Returns its size, data type and declared no data value; the most common pixel values along the preview's edges (where fill values
    usually are); a suggested no data value (the declared one, or else the most common edge pixel value if it is the same in every band and covers at least
    a tenth of the edges); and the preview's raw pixel values, compressed (numpy .npy, zlib, base64). Edge pixel values and the suggestion leave out the alpha
    band ('alpha': its position from 0, or None), as the no data rule does (see _valid_mask). 'band_types': each band's color interpretation.
    max_size: the no data window shows previews at most 480 pixels across, and the result comes back over SSH at about 0.35 MB/s for all jobs together,
    so a larger preview mostly makes the window wait (1000 pixels was 2-4 MB per 4-band 8-bit TIFF).
    """

    with rasterio.Env(GDAL_NUM_THREADS='ALL_CPUS'), rasterio.open(path) as src:
        step = max(1, math.ceil(max(src.width, src.height) / max_size))
        data = src.read(out_shape=(src.count, math.ceil(src.height / step), math.ceil(src.width / step)), resampling=Resampling.nearest)
        details = {'width': src.width, 'height': src.height, 'count': src.count, 'dtype': src.dtypes[0], 'nodata': src.nodata, 'crs': _describe_crs(src.crs),
                   'alpha': _alpha_band(src.colorinterp),
                   'band_types': [interpretation.name for interpretation in src.colorinterp], # e.g. red, green, blue, alpha, gray, undefined
                   'band_descriptions': list(src.descriptions)} # names the TIFF gives its bands, if any

    bands = data if details['alpha'] is None else np.delete(data, details['alpha'], axis=0)
    edges = np.concatenate([bands[:, 0, :], bands[:, -1, :], bands[:, :, 0], bands[:, :, -1]], axis=1).T # every edge pixel: (pixels, bands other than alpha)
    values, counts = np.unique(edges, axis=0, return_counts=True)
    order = np.argsort(-counts)[:5]
    edge_values = [[values[i].tolist(), round(float(counts[i] / len(edges)), 3)] for i in order]
    suggested = details['nodata']

    if suggested is None and edge_values and len(set(edge_values[0][0])) == 1 and edge_values[0][1] >= 0.1:
        suggested = edge_values[0][0][0]

    buffer = io.BytesIO()
    np.save(buffer, data)

    return {**details, 'suggested': suggested, 'edge_values': edge_values, 'preview': base64.b64encode(zlib.compress(buffer.getvalue(), 6)).decode()}

def _describe_crs(crs):
    """A CRS as people know it: its name and authority code (e.g. WGS 84 / UTM zone 33S (EPSG:32733)), or None if there isn't one."""

    if not crs:
        return None

    match = re.match(r'\s*\w+\["([^"]*)"', crs.to_wkt()) # the WKT's first quoted string is the CRS's name
    name = match.group(1) if match else crs.to_string()
    authority = crs.to_authority()

    return f'{name} ({authority[0]}:{authority[1]})' if authority and authority[1] not in name else name

# CHECKING TIFFS CAN BE MERGED #
def check_merge_sources(paths, nodata=None, progress=None):
    """
    Checks TIFFs before they are merged into a mosaic VRT: same CRS, band count and data type, north-up, and no data values that fit.
    Returns {path: whether it can be used in place}. Used in place: a COG (tiled, with overviews down to at most 1024 pixels) that isn't inside a zip.
    The others, TIFFs in zips included, need a COG copy first, so the mosaic can be read quickly at any zoom.
    """

    infos = _scan_tiffs(paths, progress, 'Checking TIFFs can be merged')

    for info in infos:
        _check_nodata((nodata or {}).get(info['path']), info['dtype'], os.path.basename(info['path']))

    def is_cog(info):
        return _is_cog(info['width'], info['height'], info['block'], info['coarsest'])

    # A TIFF in a zip is always copied, even a COG stored without zip compression, which GDAL could read in place: such zips are uncommon, and
    # a copy keeps one rule for every zip and lets the zip be moved or deleted afterwards
    return {info['path']: is_cog(info) and not info['path'].startswith('/vsizip/') for info in infos}

def _scan_tiffs(paths, progress, message):
    """Reads the headers of TIFFs to merge, several at once (opening one mostly waits on storage). Returns their details in the given order."""

    def scan(path):
        with rasterio.open(path) as src:
            if src.transform.b or src.transform.d:
                raise ValueError(f'{os.path.basename(path)} is rotated; only north-up TIFFs can be merged')

            overviews = src.overviews(1)

            return {'path': path,
                    'crs': src.crs,
                    'count': src.count,
                    'dtype': src.dtypes[0],
                    'nodata': src.nodata,
                    'width': src.width,
                    'height': src.height,
                    'transform': src.transform,
                    'bounds': src.bounds,
                    'res': src.res,
                    'block': src.block_shapes[0],
                    'colorinterp': src.colorinterp,
                    'descriptions': src.descriptions,
                    'alpha': _alpha_band(src.colorinterp),
                    'overviews': overviews,
                    'coarsest': max(src.width, src.height) // (overviews[-1] if overviews else 1), # long side of the coarsest overview (or the image)
                    'mask': _has_internal_mask(src)}

    infos = [None] * len(paths)
    _report(progress, 0, len(paths), f'{message}: 0 of {len(paths)}')

    with ThreadPoolExecutor(max_workers=max(1, min(len(paths), 2 * _allocated_cpus()))) as pool:
        futures = {pool.submit(scan, path): index for index, path in enumerate(paths)}

        for done, future in enumerate(as_completed(futures), start=1):
            infos[futures[future]] = future.result() # in the given order, whatever order they finish in
            _report(progress, done, len(paths), f'{message}: {done} of {len(paths)}')

    first = infos[0]

    for info in infos[1:]:
        tiff_name = os.path.basename(info['path'])

        if info['crs'] != first['crs']:
            raise ValueError(f'{tiff_name} has a different CRS ({info["crs"]}) from {os.path.basename(first["path"])} ({first["crs"]}); merged TIFFs must share a CRS')

        if info['count'] != first['count'] or info['dtype'] != first['dtype']:
            raise ValueError(f'{tiff_name} has {info["count"]} {info["dtype"]} bands, but {os.path.basename(first["path"])} has {first["count"]} {first["dtype"]}; merged TIFFs must match')

    return infos

# COG COPIES #
def make_cog(src_path, dst_path, nodata=None, progress=None, reencode=False, extract=False):
    """
    A COG copy of one TIFF at dst_path, with an optional no data value. Returns dst_path, or None after an extract stage that left work to do.
    An existing copy is reused if its original hasn't changed since (same size and modification time); if only the requested no data value differs,
    the no data value is set in the copy and its overviews rebuilt, instead of copying again. What the copy was made from is recorded in <copy>.source.json.
    reencode: convert it even if it's a COG already (e.g. its compression is one QGIS's GDAL can't read, so its data layer couldn't be opened).
    A TIFF in a zip is copied in two jobs. Read from inside the zip, a compressed member is decompressed again from a saved point at every jump
    back (e.g. to its tile index), which read 27 times a member's size and kept one core busy for hours, so it's extracted first, in one sequential
    pass. That pass runs on one core whatever the job has (a deflate stream can only be decompressed in order), so it's a job of its own, with
    1 CPU (extract=True): it extracts the member into extracted/ (see _extract_path) and, if the member is a COG with no no data value, moves it
    into cogs/ as the copy, which is then done. Otherwise a second job, with the CPUs of any copy, makes the copy from the extracted file as from
    a TIFF not inside a zip (below), then deletes it. Every member is extracted, even one the zip stores as is, which GDAL could read straight from the zip:
    such zips are uncommon, and one rule for every member is simpler than saving that one pass.
    """

    record_path = source_record_path(dst_path)
    state = {'source': src_path, **_source_state(src_path)}

    try:
        with open(record_path) as f:
            record = json.load(f)
    except (OSError, ValueError):
        record = None

    if record is not None and os.path.exists(dst_path) and all(record.get(key) == value for key, value in state.items()):
        if nodata is not None and record.get('nodata') != nodata:
            if extract: # rebuilding the overviews uses every core: the second job's work
                return None

            with rasterio.open(dst_path) as copy:
                _check_nodata(nodata, copy.dtypes[0], os.path.basename(src_path))

            _set_nodata(dst_path, nodata, progress=progress)
            _write_text(record_path, json.dumps({**record, 'nodata': nodata}))

        return dst_path

    os.makedirs(os.path.dirname(dst_path), exist_ok=True)
    name = src_path.rsplit('/', 1)[-1]
    from_zip = src_path.startswith('/vsizip/')
    source = _extract_path(dst_path) if from_zip else src_path

    if from_zip and (extract or not os.path.exists(source)): # a second job whose extract is gone (e.g. deleted by hand) extracts it again
        os.makedirs(os.path.dirname(source), exist_ok=True)
        partial_path = source + '.partial'

        try:
            _extract_member(src_path, partial_path, progress, name)
            os.replace(partial_path, source) # appears complete or not at all
        finally:
            if os.path.exists(partial_path):
                os.remove(partial_path)

    with rasterio.open(source) as src: # the header only
        keep = _dataset_is_cog(src) and not reencode
        value = nodata if nodata is not None else src.nodata
        _check_nodata(value, src.dtypes[0], name)

    if extract and not (keep and value is None):
        return None # the second job makes the copy from the extract

    if os.path.exists(dst_path): # made from an earlier version of the original
        os.remove(dst_path)

    # A COG is kept as it is (its tiles, compression and overviews), with the no data value's mask added if it has a no data value: converting it again would only
    # rewrite every tile and overview. A COG not inside a zip gets a copy only for a chosen no data value (originals are never written to) or a codec QGIS can't
    # read (reencode), so it's copied byte for byte first; an extract is moved. Any other TIFF is converted
    try:
        if keep and from_zip:
            _keep_as_copy(source, dst_path, value, progress, name)
        elif keep:
            _copy_cog(source, dst_path, value, progress, name)
        else:
            make_cog_copy(source, dst_path, progress, name=name, nodata=nodata)
    finally:
        if from_zip and os.path.exists(source): # its copy is made, or it failed: a new attempt extracts again
            os.remove(source)

    with rasterio.open(dst_path) as copy:
        _write_text(record_path, json.dumps({**state, 'nodata': copy.nodata}))

    return dst_path

def source_record_path(dst_path):
    """The small JSON file next to a COG copy recording what it was made from: <copy>.source.json."""

    return dst_path + '.source.json'

def _source_state(src_path):
    """Size and modification time of a TIFF's file (for a TIFF inside a zip, the zip's), to tell whether a copy of it is still current."""

    path = src_path[len('/vsizip/'):].split('.zip/')[0] + '.zip' if src_path.startswith('/vsizip/') else src_path
    info = os.stat(path)

    return {'size': info.st_size, 'mtime': int(info.st_mtime)}

def _extract_path(dst_path):
    """
    Where a zip member is extracted for its copy at dst_path (<working folder>/cogs/<copy>): <working folder>/extracted/<copy>. Beside cogs/, on the
    same file system, so a COG's extract moves into cogs/ as a rename; cogs/ only ever holds copies.
    """

    return os.path.join(os.path.dirname(os.path.dirname(dst_path)), 'extracted', os.path.basename(dst_path))

def _extract_member(src_path, out_path, progress, name, chunk=64 * 2 ** 20):
    """Writes a zip member to a file of its own, in one sequential pass (a compressed member can only be read as one stream)."""

    zip_path, _, member = src_path[len('/vsizip/'):].partition('.zip/')

    with zipfile.ZipFile(zip_path + '.zip') as archive:
        total = archive.getinfo(member).file_size
        done = 0
        _report(progress, 0, total, f'Extracting {name} from the zip')

        with archive.open(member) as stream, open(out_path, 'wb') as out:
            while True:
                data = stream.read(chunk)

                if not data:
                    break

                out.write(data)
                done += len(data)
                _report(progress, done, total, f'Extracting {name} from the zip')

def _dataset_is_cog(src):
    overviews = src.overviews(1)

    return _is_cog(src.width, src.height, src.block_shapes[0], max(src.width, src.height) // (overviews[-1] if overviews else 1))

def _keep_as_copy(path, dst_path, value, progress, name):
    """
    Moves a byte-for-byte copy of a COG (path: an extract in extracted/, or a partial copy in cogs/) to dst_path as its COG copy, keeping its tiles,
    compression and overviews: converting it again would only rewrite every tile and overview. With a no data value it gets the no data value, its mask and the mask's
    overviews, as any copy with a no data value does (see _write_nodata_mask); one with only an alpha band is masked by it, as COGs used in place are.
    """

    if value is not None:
        _set_nodata(path, value, progress=progress, name=name)

    os.replace(path, dst_path)

def _copy_cog(src_path, dst_path, value, progress, name):
    """The COG copy of a TIFF not inside a zip that is a COG already: copied byte for byte, then kept as it is (see _keep_as_copy)."""

    partial_path = dst_path + '.partial.tif'

    try:
        _copy_file(src_path, partial_path, _stage(progress, 0, 1 if value is None else 0.3), name)
        _keep_as_copy(partial_path, dst_path, value, _stage(progress, 0.3, 1), name)
    finally:
        if os.path.exists(partial_path):
            os.remove(partial_path)

def _copy_file(src_path, out_path, progress, name, chunk=64 * 2 ** 20):
    """Copies a file byte for byte, in one sequential pass."""

    total = os.path.getsize(src_path)
    done = 0
    _report(progress, 0, total, f'Copying {name}')

    with open(src_path, 'rb') as source, open(out_path, 'wb') as out:
        while True:
            data = source.read(chunk)

            if not data:
                break

            out.write(data)
            done += len(data)
            _report(progress, done, total, f'Copying {name}')

def make_cog_copy(src_path, dst_path, progress=None, name=None, nodata=None):
    """
    Writes a cloud-optimized copy of src_path: 512 x 512 tiles, lossless DEFLATE compression, and internal overviews,
    so any view, zoomed in or out, needs only a small part of the file. Pixel values are unchanged.
    `name` labels the progress messages (default: the source's file name). `nodata`: the copy's no data value, if the TIFF doesn't declare
    the right one; set before the overviews are built, so they leave those pixels out without being built twice.
    """

    partial_path = dst_path + '.partial.tif'
    name = name or src_path.rsplit('/', 1)[-1]

    # GDAL_NUM_THREADS is read when a file is opened, so the source is opened inside it too: multithreaded decoding of a compressed source
    with rasterio.Env(GDAL_NUM_THREADS='ALL_CPUS'), rasterio.open(src_path) as src:
        profile = _cog_profile(src.profile)

        if nodata is not None:
            _check_nodata(nodata, src.dtypes[0], name)
            profile['nodata'] = nodata

        photometric = str(profile.get('photometric', '')).lower()

        # JPEG color encoding is stored as plain RGB; a source with only RGB color interpretations is marked as RGB
        if photometric == 'ycbcr' or ('photometric' not in profile and src.count >= 3 and src.colorinterp[:3] == (ColorInterp.red, ColorInterp.green, ColorInterp.blue)):
            profile['photometric'] = 'rgb'

        _write_cog_pixels(lambda window: src.read(window=window),
                          profile,
                          partial_path,
                          _strip_rows(src.width, src.count, src.dtypes[0], src.block_shapes[0][0]),
                          _stage(progress, 0, 0.5),
                          name,
                          src.colorinterp,
                          src.descriptions)
        factors = _overview_factors(src.width, src.height)

    # The copy and the source are closed first: every full-resolution tile is on disk (the file's growth from here on is the overviews),
    # and GDAL's cache of the source is freed, so the overview process's own cache fits in the job's memory
    _build_overviews_with_progress(partial_path, factors, _stage(progress, 0.5, 1), f'Building overviews for {name}')
    os.replace(partial_path, dst_path) # appears complete or not at all

def _cog_profile(profile):
    """A rasterio profile for a COG copy: 512 x 512 tiles, lossless DEFLATE with a predictor, pixel interleaving, BigTIFF when needed, multithreaded compression."""

    return {**profile,
            'driver': 'GTiff',
            'tiled': True,
            'blockxsize': 512,
            'blockysize': 512,
            'compress': 'deflate',
            'predictor': 2 if np.issubdtype(np.dtype(profile['dtype']), np.integer) else 3,
            'interleave': 'pixel',
            'BIGTIFF': 'IF_SAFER',
            'num_threads': 'ALL_CPUS'} # compresses tiles on all the cores Slurm allocated

def _strip_rows(width, count, dtype, block_rows=512):
    """
    Rows per strip: whole output tile rows, as tall as the source's blocks (rounded up to 512) so each source block is decoded once, at most ~256 MB
    (but always at least one tile row).
    """

    row_bytes = width * count * np.dtype(dtype).itemsize
    strip_rows = 512 * math.ceil(block_rows / 512)

    return max(512, min(strip_rows, 512 * (256 * 2 ** 20 // (row_bytes * 512))))

def _write_cog_pixels(read_strip, profile, path, strip_rows, progress, name, colorinterp=None, descriptions=None):
    """
    Writes a COG's full resolution strip by strip; read_strip(window) returns a strip's pixels. The next strip is read while the current one is compressed and written.
    With a no data value, it also writes the internal mask (see _valid_mask; alpha 0 is no data in it too), so no second pass is needed. With only
    an alpha band it writes none: the alpha band masks the copy already, in tiles, in QGIS and in mosaics (as for COGs kept as they are).
    colorinterp: the bands' color interpretations (a profile doesn't carry them), e.g. so an alpha band stays marked as alpha and keeps making pixels transparent.
    descriptions: the bands' names (e.g. 'NIR'; a profile doesn't carry them either), shown in the band window.
    """

    width, height = profile['width'], profile['height']
    windows = [Window(0, row, width, min(strip_rows, height - row)) for row in range(0, height, strip_rows)]
    nodata = profile.get('nodata')
    alpha = _alpha_band(colorinterp or ())

    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(path, 'w', **profile) as dst, ThreadPoolExecutor(max_workers=1) as reader:
        if colorinterp:
            dst.colorinterp = colorinterp

        for band, description in enumerate(descriptions or (), start=1):
            if description:
                dst.set_band_description(band, description)

        _report(progress, 0, height, f'Making a cloud-optimized copy of {name}') # shown right away: the first strip can take a while (e.g. a mosaic of many tiles)
        next_read = reader.submit(read_strip, windows[0])

        for index, window in enumerate(windows):
            data = next_read.result()

            if index + 1 < len(windows):
                next_read = reader.submit(read_strip, windows[index + 1])

            dst.write(data, window=window)

            if nodata is not None:
                dst.write_mask(_valid_mask(data, nodata, alpha), window=window)

            _report(progress, window.row_off + window.height, height, f'Making a cloud-optimized copy of {name}')

def _valid_mask(data, nodata, alpha=None):
    """
    RemoteRaster's no data rule as a GDAL mask (0 no data, 255 data): a pixel is no data when its alpha is 0, or when every band other than alpha
    equals nodata (NaN matches NaN). The alpha band is left out of the every-band rule: an RGBA fill is often e.g. (255, 255, 255, 0), whose alpha
    isn't the fill's pixel value. alpha: the alpha band's position in data (from 0), if any.
    """

    bands = data if alpha is None else np.delete(data, alpha, axis=0)
    empty = np.zeros(data.shape[1:], dtype=bool)

    if nodata is not None and len(bands):
        empty |= np.all(np.isnan(bands), axis=0) if isinstance(nodata, float) and math.isnan(nodata) else np.all(bands == nodata, axis=0)

    if alpha is not None:
        empty |= data[alpha] == 0

    return np.where(empty, 0, 255).astype(np.uint8)

def _set_nodata(path, value, progress=None, name=None):
    """
    Sets a COG copy's no data value, rewrites its internal mask from it (see _write_nodata_mask) and recomputes its overviews so they leave the no
    data pixels out, with the same read-ahead and progress as making a COG copy. name: the raster's name in progress messages (default: the file's).
    """

    name = name or os.path.basename(path)

    with rasterio.open(path, 'r+') as src:
        src.nodata = value
        factors = src.overviews(1)

    _write_nodata_mask(path, value, _stage(progress, 0, 0.4 if factors else 1), name)

    if factors:
        # The file already holds overviews, about a quarter of it (1/3 of the full resolution), so the full resolution is about 3/4 of the file
        _build_overviews_with_progress(path, factors, _stage(progress, 0.4, 1), f'Rebuilding overviews for {name}', full_resolution_size=os.path.getsize(path) * 3 // 4)

def _write_nodata_mask(path, value, progress, name):
    """
    Writes a TIFF's internal mask from its no data value and alpha band (see _valid_mask), strip by strip (all valid if it has neither). GDAL prefers the mask to
    the no data value, and builds overviews of it, so a mosaic's zoomed-out reads use the TIFF's overviews: a mask GDAL computes from NODATA_VALUES has no
    overviews, so reading through it took every source's full resolution. Overviews must be rebuilt afterwards.
    """

    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True, GDAL_NUM_THREADS='ALL_CPUS'), rasterio.open(path, 'r+') as dst:
        strip_rows = _strip_rows(dst.width, dst.count, dst.dtypes[0], dst.block_shapes[0][0])
        alpha = _alpha_band(dst.colorinterp)

        for row in range(0, dst.height, strip_rows):
            window = Window(0, row, dst.width, min(strip_rows, dst.height - row))
            empty = value is None and alpha is None
            mask = np.full((window.height, window.width), 255, np.uint8) if empty else _valid_mask(dst.read(window=window), value, alpha)
            dst.write_mask(mask, window=window)
            _report(progress, row + window.height, dst.height, f'Writing the no data mask of {name}')

def _build_overviews_with_progress(path, factors, progress, message, poll_seconds=5, full_resolution_size=None):
    """
    Builds (or rebuilds) a TIFF's internal overviews, reporting estimated progress, with the file read ahead of GDAL so it finds the tiles in memory.
    rasterio's build_overviews has no progress callback and holds Python's GIL while GDAL works, so it runs in a separate process while this one
    reads ahead and estimates progress. Overview levels 1/2, 1/4, 1/8 ... are each made from the previous one, so GDAL reads about 4/3 of the
    full-resolution data (1 + 1/4 + 1/16 + ...): progress is the overview process's bytes read against that (Linux), or else the file's growth
    against the third that new overviews add. Held at 99% until the overviews are done.
    full_resolution_size: the full-resolution data's size; default the file's size (a file without overviews yet).
    """

    file_size = os.path.getsize(path)
    full_resolution_size = full_resolution_size or file_size
    _report(progress, 0, 1000, message)

    context = multiprocessing.get_context('spawn') # not fork: a forked copy of a process with GDAL's worker threads running can hang
    results, send_results = context.Pipe(duplex=False)
    builder = context.Process(target=_build_overviews, args=(path, factors, send_results), daemon=True)
    builder.start()
    send_results.close()
    stop = threading.Event()
    reader = threading.Thread(target=_read_ahead, args=(path, builder.pid, stop), daemon=True)
    reader.start()

    try:
        while builder.is_alive():
            builder.join(poll_seconds)

            if builder.is_alive():
                read = _bytes_read_by(builder.pid)

                if read is not None:
                    fraction = read / (full_resolution_size * 4 / 3)
                else:
                    fraction = (os.path.getsize(path) - file_size) / max(1, full_resolution_size / 3)

                _report(progress, max(0, min(990, int(fraction * 1000))), 1000, message)
    finally:
        stop.set()
        reader.join()

    error = results.recv() if results.poll() else f'the overview process ended unexpectedly (exit code {builder.exitcode})'

    if error:
        raise RuntimeError(f'Building overviews failed: {error}')

    _report(progress, 1000, 1000, message)

def _build_overviews(path, factors, results):
    """Builds a TIFF's internal overviews (averaged), compressed on all allocated CPUs, in a separate process; sends None, or the error, on `results`."""

    # Lets go of the job's output: srun waits for every process holding it, and gives up after 60 s, losing the job's last output (its result)
    devnull = os.open(os.devnull, os.O_WRONLY)
    os.dup2(devnull, 1)
    os.dup2(devnull, 2)

    try:
        # GDAL_OVR_CHUNK_MAX_SIZE: larger chunks of the image per step keep a few more CPUs busy (tested: same output and memory)
        with rasterio.Env(GDAL_NUM_THREADS='ALL_CPUS', GDAL_OVR_CHUNK_MAX_SIZE=128_000_000, GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(path, 'r+') as dst: # the mask's overviews too
            dst.build_overviews(factors, Resampling.average)
    except Exception as e:
        results.send(f'{type(e).__name__}: {e}')
        return

    results.send(None)

def _bytes_read_by(pid):
    """Bytes a process has read so far (Linux /proc/<pid>/io), or None where that isn't available."""

    try:
        with open(f'/proc/{pid}/io') as f:
            for line in f:
                if line.startswith('rchar:'):
                    return int(line.split()[1])
    except (OSError, ValueError):
        pass

    return None

def _read_ahead(path, reader_pid, stop, chunk=64 * 2 ** 20, window=2 * 2 ** 30, write_zone=64 * 2 ** 20):
    """
    Keeps the part of a file just ahead of where another process is reading in the node's file cache, by reading it in large chunks first.
    GDAL reads a TIFF's tiles one at a time, which on a network filesystem is slow (each small read waits on the storage); one stream of large
    reads is many times faster (netscratch: ~35 MB/s vs ~635 MB/s). Follows the reader's actual position (Linux /proc), so it covers whatever
    GDAL reads next: the full resolution, then each overview level it has just written. Positions within `write_zone` of the end of the file are
    where GDAL appends new tiles, not reads, and are ignored. Where positions aren't available, reads the file once from start to end.
    """

    fd = os.open(path, os.O_RDONLY)

    try:
        if _read_positions(reader_pid, path) is None: # e.g. macOS: one pass over the file
            position = 0

            while not stop.is_set() and (data := os.pread(fd, chunk, position)):
                position += len(data)

            return

        streak_start = ahead_end = 0 # the range read ahead since the reader's last jump

        while not stop.is_set():
            size = os.fstat(fd).st_size
            reads = [position for position in (_read_positions(reader_pid, path) or []) if position < size - write_zone]

            if not reads:
                stop.wait(0.2)
                continue

            position = max(reads)

            if position < streak_start or position > ahead_end: # the reader jumped (e.g. to an overview level just written): start again there
                streak_start = ahead_end = position

            end = min(size, position + window)

            if ahead_end >= end: # far enough ahead
                stop.wait(0.2)
                continue

            data = os.pread(fd, min(chunk, end - ahead_end), ahead_end)

            if not data:
                stop.wait(0.2)
                continue

            ahead_end += len(data)
    finally:
        os.close(fd)

def _read_positions(pid, path):
    """Where a process is in a file: the offsets of its open handles on `path` (Linux /proc/<pid>/fdinfo), or None where that isn't available."""

    target = os.path.realpath(path)
    positions = []

    try:
        fds = os.listdir(f'/proc/{pid}/fd')
    except OSError:
        return None

    for fd in fds:
        try:
            if os.path.realpath(os.readlink(f'/proc/{pid}/fd/{fd}')) != target:
                continue

            with open(f'/proc/{pid}/fdinfo/{fd}') as f:
                positions += [int(line.split()[1]) for line in f if line.startswith('pos:')]
        except (OSError, ValueError): # closed meanwhile
            continue

    return positions

# MOSAICS #
GDAL_DATA_TYPES = {'uint8': 'Byte', 'int8': 'Int8', 'uint16': 'UInt16', 'int16': 'Int16', 'uint32': 'UInt32', 'int32': 'Int32',
                   'uint64': 'UInt64', 'int64': 'Int64', 'float32': 'Float32', 'float64': 'Float64'}

def write_mosaic_vrt(sources, vrt_path, nodata=None, progress=None):
    """
    Writes a mosaic VRT of TIFFs (in drawing order: later ones are drawn over earlier ones wherever they have data). No pixels are copied.
    Each TIFF gets a small wrapper VRT in the folder next to vrt_path (<name>/), and its no data pixels are left out in one of three ways:
    - its internal mask (COG copies have one from their no data value, by the every-band rule): the mosaic uses it (UseMaskBand), so overlapping TIFFs
      never mix bands;
    - otherwise its alpha band, if it has one (a COG used in place; its no data value, if any, is then not used);
    - otherwise its no data value (a COG used in place): its wrapper gets a mask of it by the every-band rule, built from the bands' masks of a
      companion VRT (<wrapper>.nodata.vrt) that declares the no data value per band, read from the TIFF's overviews when zoomed out. An all-bands
      mask from NODATA_VALUES has no overviews, so every zoomed-out read went through the full resolution of every TIFF.
    Every TIFF's pixels are therefore taken or left whole (UseMaskBand): declared per band (NODATA), a pixel that was no data in only some bands
    showed the TIFF below in those bands.
    nodata: {path: no data value} chosen by the user; otherwise a TIFF's declared no data value, or its internal mask.
    The mosaic declares no no data value: a no data value can't tell a pixel left out from a real one that equals it (e.g. black pixels of a TIFF filled with
    255, in a mosaic whose no data value was 0, showed as no data). Its own no data pixels are marked by a mask instead (see below), or, if its bands include
    alpha, by alpha 0. Its overviews are virtual: read from the TIFFs' own overviews (OverviewList), and its mask's from their masks' overviews.
    Reuses an existing vrt_path. Returns vrt_path.
    """

    if os.path.exists(vrt_path):
        return vrt_path

    folder = vrt_path[:-len('.vrt')]
    os.makedirs(folder, exist_ok=True)
    infos = _scan_tiffs(sources, progress, 'Writing the mosaic')
    first = infos[0]
    data_type = GDAL_DATA_TYPES[first['dtype']]

    for info in infos:
        chosen = (nodata or {}).get(info['path'])
        info['use_mask'] = info['mask'] and (chosen is None or chosen == info['nodata']) # a different chosen no data value overrides the TIFF's mask
        info['use_alpha'] = not info['use_mask'] and info['alpha'] is not None # e.g. an RGBA COG used in place: its alpha band is its mask
        info['nodata'] = chosen if chosen is not None else info['nodata']
        _check_nodata(info['nodata'], info['dtype'], os.path.basename(info['path']))

    # Pixels left out, and gaps between TIFFs, are filled with 0. A mosaic with an alpha band gets alpha 0 there, which marks them as no data; one
    # without gets a mask: where any TIFF has data, by its own rule (rasterio, rio-tiler and GDAL use it; QGIS shows it as an alpha band)
    has_mask = _alpha_band(first['colorinterp']) is None
    mask_sources = []

    x_res, y_res = min(info['res'][0] for info in infos), min(info['res'][1] for info in infos)
    left, top = min(info['bounds'].left for info in infos), max(info['bounds'].top for info in infos)
    right, bottom = max(info['bounds'].right for info in infos), min(info['bounds'].bottom for info in infos)
    width, height = math.ceil(round((right - left) / x_res, 6)), math.ceil(round((top - bottom) / y_res, 6))
    srs = f'<SRS>{escape(first["crs"].to_wkt())}</SRS>'
    sources_xml = [[] for _ in range(first['count'])]

    for index, info in enumerate(infos):
        stem = os.path.splitext(os.path.basename(info['path'].rstrip('/')))[0]
        wrapper_path = os.path.join(folder, f'{index + 1:03d}_{stem}.vrt') # numbered: the drawing order, and unique
        source = _source_xml(info['path'], folder)
        props = f'<SourceProperties RasterXSize="{info["width"]}" RasterYSize="{info["height"]}" DataType="{data_type}" BlockXSize="{info["block"][1]}" BlockYSize="{info["block"][0]}"/>'
        rect = f'<SrcRect xOff="0" yOff="0" xSize="{info["width"]}" ySize="{info["height"]}"/><DstRect xOff="0" yOff="0" xSize="{info["width"]}" ySize="{info["height"]}"/>'
        lines = [f'<VRTDataset rasterXSize="{info["width"]}" rasterYSize="{info["height"]}">', f'  {srs}',
                 f'  <GeoTransform>{", ".join(repr(value) for value in info["transform"].to_gdal())}</GeoTransform>']

        header = list(lines)

        def band_lines(nodata=None):
            return [line for band in range(1, info['count'] + 1)
                    for line in (f'  <VRTRasterBand dataType="{data_type}" band="{band}">',
                                 *([f'    <NoDataValue>{nodata!r}</NoDataValue>'] if nodata is not None else []),
                                 f'    <ColorInterp>{info["colorinterp"][band - 1].name.capitalize()}</ColorInterp>',
                                 f'    <SimpleSource>{source}<SourceBand>{band}</SourceBand>{props}{rect}</SimpleSource>',
                                 '  </VRTRasterBand>')]

        lines += band_lines()

        if info['use_mask'] or info['use_alpha']: # its internal mask (a COG copy's, of its no data value and alpha band, or e.g. a JPEG COG's own), or its alpha band
            mask_band = 'mask,1' if info['use_mask'] else str(info['alpha'] + 1)
            lines += ['  <MaskBand><VRTRasterBand dataType="Byte">',
                      f'    <SimpleSource>{source}<SourceBand>{mask_band}</SourceBand>{rect}</SimpleSource>',
                      '  </VRTRasterBand></MaskBand>']
        elif info['nodata'] is not None:
            # A TIFF used in place with a no data value but no mask (originals are never written to): a mask by the every-band rule, so the mosaic
            # takes or leaves each of its pixels whole, as for copies. Declared per band (in GDAL, each band's mask is its own), the bands of an
            # overlap mixed: a pixel that is no data in only some bands showed the TIFF below in those. A companion VRT declares the no data value
            # per band, and the mask is data where any of its bands' masks is (NODATA 0 keeps what an earlier band set). Unlike NODATA_VALUES,
            # whose mask has no overviews, it's read from the TIFF's overviews when zoomed out
            # GDAL gives a VRT with one source that source's overviews only when its mask is a simple source too, so these list the TIFF's own
            # (without them, every zoomed-out read went through the TIFF's full resolution)
            nodata_path = wrapper_path[:-len('.vrt')] + '.nodata.vrt'
            _write_text(nodata_path, '\n'.join(header + band_lines(info['nodata']) + ['</VRTDataset>']) + '\n')
            if info['overviews']: # none for a TIFF of at most 1024 pixels
                lines.insert(len(header), f'  <OverviewList resampling="nearest">{" ".join(str(factor) for factor in info["overviews"])}</OverviewList>')

            lines += ['  <MaskBand><VRTRasterBand dataType="Byte">',
                      *(f'    <ComplexSource><SourceFilename relativeToVRT="1">{escape(os.path.basename(nodata_path))}</SourceFilename>'
                        f'<SourceBand>mask,{band}</SourceBand>{rect}<NODATA>0</NODATA></ComplexSource>' for band in range(1, info['count'] + 1)),
                      '  </VRTRasterBand></MaskBand>']

        lines.append('</VRTDataset>')
        _write_text(wrapper_path, '\n'.join(lines) + '\n')

        dst = (f'<DstRect xOff="{(info["bounds"].left - left) / x_res!r}" yOff="{(top - info["bounds"].top) / y_res!r}" '
               f'xSize="{info["width"] * info["res"][0] / x_res!r}" ySize="{info["height"] * info["res"][1] / y_res!r}"/>')

        masking = '<UseMaskBand>true</UseMaskBand>' if info['use_mask'] or info['use_alpha'] or info['nodata'] is not None else ''

        def complex_source(source_band, masking):
            return (f'    <ComplexSource resampling="nearest"><SourceFilename relativeToVRT="1">{escape(os.path.basename(folder))}/{escape(os.path.basename(wrapper_path))}</SourceFilename>'
                    f'<SourceBand>{source_band}</SourceBand>{props}<SrcRect xOff="0" yOff="0" xSize="{info["width"]}" ySize="{info["height"]}"/>{dst}'
                    f'{masking}</ComplexSource>')

        for band in range(1, info['count'] + 1):
            sources_xml[band - 1].append(complex_source(band, masking))

        # The TIFF's part of the mosaic's mask: its wrapper's mask (internal, alpha, from its no data value, or all valid without any). NODATA 0
        # keeps what's already there, so the mask is data where any TIFF has data
        mask_sources.append(complex_source('mask,1', '<NODATA>0</NODATA>'))

    lines = [f'<VRTDataset rasterXSize="{width}" rasterYSize="{height}">', f'  {srs}',
             f'  <GeoTransform>{left!r}, {x_res!r}, 0, {top!r}, 0, {-y_res!r}</GeoTransform>',
             f'  <OverviewList resampling="nearest">{" ".join(str(factor) for factor in _overview_factors(width, height))}</OverviewList>'] # zoomed-out reads use the TIFFs' overviews

    for band in range(1, first['count'] + 1):
        lines.append(f'  <VRTRasterBand dataType="{data_type}" band="{band}">')
        # The band's name (e.g. NIR) from the first TIFF that has one, so the band window shows it for the mosaic too
        description = next((info['descriptions'][band - 1] for info in infos if info['descriptions'][band - 1]), None)

        if description:
            lines.append(f'    <Description>{escape(description)}</Description>')

        lines += [f'    <ColorInterp>{first["colorinterp"][band - 1].name.capitalize()}</ColorInterp>', *sources_xml[band - 1], '  </VRTRasterBand>']

    if has_mask:
        lines += ['  <MaskBand><VRTRasterBand dataType="Byte">', *mask_sources, '  </VRTRasterBand></MaskBand>']

    lines.append('</VRTDataset>')
    _write_text(vrt_path, '\n'.join(lines) + '\n')

    return vrt_path

def _source_xml(path, vrt_dir):
    """A VRT SourceFilename element: relative to the VRT for files in its folder (so the folder can be moved), absolute otherwise."""

    if os.path.dirname(path) == vrt_dir:
        return f'<SourceFilename relativeToVRT="1">{escape(os.path.basename(path))}</SourceFilename>'

    return f'<SourceFilename relativeToVRT="0">{escape(path)}</SourceFilename>'

# SETTING NO DATA VALUES #
def set_copy_nodata(path, value, progress=None):
    """Sets the no data value of a COG copy, rewriting its mask and rebuilding its overviews, keeping its <copy>.source.json in step (so adding its original again reuses it)."""

    _set_nodata(path, value, progress=progress)

    try:
        with open(source_record_path(path)) as f:
            record = json.load(f)
    except (OSError, ValueError):
        return

    _write_text(source_record_path(path), json.dumps({**record, 'nodata': value}))
