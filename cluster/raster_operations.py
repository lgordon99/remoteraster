"""
Raster operations that RemoteRaster runs on the cluster (through remote_tasks.py, one Slurm job per call):
COG copies of TIFFs, mosaic VRTs of several TIFFs, previews for choosing no data values, and setting no data values.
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

def _allocated_cpus():
    """
    CPUs this process may use: RR_CPUS if the runner sets a budget (several jobs sharing one machine without Slurm),
    otherwise the Slurm job's allocation on a compute node (os.cpu_count would count the whole node).
    """

    if os.environ.get('RR_CPUS', '').isdigit():
        return int(os.environ['RR_CPUS'])

    return len(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else os.cpu_count() or 1

def _report(progress, done, total, message):
    """Reports progress to the progress callback."""

    if progress is not None:
        progress(done, total, message)

def _stage(progress, start, end):
    """
    A progress callback for one stage of a task that fills start to end (fractions) of the task's bar, so the task's progress only moves forward:
    each stage reports its own 0 to 100%, and with several jobs the plugin averages their fractions, so the combined bar went back at each new stage.
    """

    if progress is None:
        return None

    return lambda done, total, message: progress(round(1000 * (start + (end - start) * done / max(total, 1))), 1000, message)

def _overview_factors(width, height):
    """Returns overview levels (2, 4, 8, ...) down to ~256 pixels across."""

    factors = []

    while max(width, height) // (2 ** (len(factors) + 1)) >= 256: # while the largest dimension is at least 256 pixels across
        factors.append(2 ** (len(factors) + 1))

    return factors

def set_nodata(path, value, rebuild_overviews=False, progress=None):
    """
    Sets the no data value. rebuild_overviews: recompute existing overviews so they leave the no data pixels out (used for GeoLABEL's COG copies),
    with the same read-ahead and progress as making a COG copy.
    """

    with rasterio.open(path, 'r+') as src:
        src.nodata = value
        factors = src.overviews(1)

    if rebuild_overviews: # a COG copy: its mask follows the value
        _write_nodata_mask(path, value, _stage(progress, 0, 0.4 if factors else 1), os.path.basename(path))

    if rebuild_overviews and factors:
        # The file already holds overviews, about a quarter of it (1/3 of the full resolution), so the full resolution is about 3/4 of the file
        _build_overviews_with_progress(path, factors, _stage(progress, 0.4, 1), f'Rebuilding overviews for {os.path.basename(path)}', full_resolution_size=os.path.getsize(path) * 3 // 4)

def set_mosaic_nodata(path, value, progress=None):
    """Sets a mosaic VRT's no data value, the value of its no data pixels; its TIFFs keep their own values (in their wrappers). Only the small VRT file is rewritten."""

    with open(path) as f:
        text = re.sub(r'\s*<NoDataValue>[^<]*</NoDataValue>', '', f.read())

    if value is not None:
        text = re.sub(r'(<VRTRasterBand [^>]*>)', lambda match: f'{match.group(1)}\n    <NoDataValue>{value!r}</NoDataValue>', text)

    _write_text(path, text)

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
    """Rows per strip: whole output tile rows, as tall as the source's blocks (rounded up to 512) so each source block is decoded once, at most ~256 MB."""

    row_bytes = width * count * np.dtype(dtype).itemsize
    strip_rows = 512 * math.ceil(block_rows / 512)

    return max(512, min(strip_rows, 512 * (256 * 2 ** 20 // (row_bytes * 512))))

def _write_full_resolution(read_strip, profile, path, strip_rows, progress, name, colorinterp=None):
    """
    Writes a COG's full resolution strip by strip; read_strip(window) returns a strip's pixels. The next strip is read while the current one is compressed and written.
    With a no data value or an alpha band, it also writes the internal mask (see _valid_mask), so no second pass is needed.
    colorinterp: the bands' color interpretations (a profile doesn't carry them), e.g. so an alpha band stays marked as alpha and keeps making pixels transparent.
    """

    width, height = profile['width'], profile['height']
    windows = [Window(0, row, width, min(strip_rows, height - row)) for row in range(0, height, strip_rows)]
    nodata = profile.get('nodata')
    alpha = _alpha_band(colorinterp or ())

    with rasterio.Env(GDAL_TIFF_INTERNAL_MASK=True), rasterio.open(path, 'w', **profile) as dst, ThreadPoolExecutor(max_workers=1) as reader:
        if colorinterp:
            dst.colorinterp = colorinterp

        _report(progress, 0, height, f'Creating a COG copy of {name}') # shown right away: the first strip can take a while (e.g. a mosaic of many tiles)
        next_read = reader.submit(read_strip, windows[0])

        for index, window in enumerate(windows):
            data = next_read.result()

            if index + 1 < len(windows):
                next_read = reader.submit(read_strip, windows[index + 1])

            dst.write(data, window=window)

            if nodata is not None or alpha is not None:
                dst.write_mask(_valid_mask(data, nodata, alpha), window=window)

            _report(progress, window.row_off + window.height, height, f'Creating a COG copy of {name}')

def _alpha_band(colorinterp):
    """The position (from 0) of a raster's alpha band among its color interpretations, or None."""

    return next((index for index, interpretation in enumerate(colorinterp) if interpretation == ColorInterp.alpha), None)

def _valid_mask(data, nodata, alpha=None):
    """
    RemoteRaster's no data rule as a GDAL mask (0 no data, 255 data): a pixel is no data when its alpha is 0, or when every band other than alpha
    equals nodata (NaN matches NaN). The alpha band is left out of the every-band rule: an RGBA fill is often e.g. (255, 255, 255, 0), whose alpha
    isn't the fill value. alpha: the alpha band's position in data (from 0), if any.
    """

    bands = data if alpha is None else np.delete(data, alpha, axis=0)
    empty = np.zeros(data.shape[1:], dtype=bool)

    if nodata is not None and len(bands):
        empty |= np.all(np.isnan(bands), axis=0) if isinstance(nodata, float) and math.isnan(nodata) else np.all(bands == nodata, axis=0)

    if alpha is not None:
        empty |= data[alpha] == 0

    return np.where(empty, 0, 255).astype(np.uint8)

def _write_nodata_mask(path, value, progress, name):
    """
    Writes a TIFF's internal mask from its no data value and alpha band (see _valid_mask), strip by strip (all valid if it has neither). GDAL prefers the mask to
    the value, and builds overviews of it, so a mosaic's zoomed-out reads use the TIFF's overviews: a mask GDAL computes from NODATA_VALUES has no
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

def _check_nodata(value, dtype, name):
    """Raises if a no data value can't be stored in a raster's data type (e.g. 256 or -1 in an 8-bit TIFF)."""

    if value is None or np.issubdtype(np.dtype(dtype), np.floating):
        return

    info = np.iinfo(np.dtype(dtype))

    if float(value) != int(value) or not info.min <= value <= info.max:
        raise ValueError(f'No data value {value} does not fit the {dtype} values of {name} ({info.min} to {info.max})')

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

        _write_full_resolution(lambda window: src.read(window=window), profile, partial_path, _strip_rows(src.width, src.count, src.dtypes[0], src.block_shapes[0][0]),
                               _stage(progress, 0, 0.55), name, src.colorinterp)
        factors = _overview_factors(src.width, src.height)

    # The copy and the source are closed first: every full-resolution tile is on disk (the file's growth from here on is the overviews),
    # and GDAL's cache of the source is freed, so the overview process's own cache fits in the job's memory
    _build_overviews_with_progress(partial_path, factors, _stage(progress, 0.55, 1), f'Building overviews for {name}')
    os.replace(partial_path, dst_path) # appears complete or not at all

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

def _source_state(src_path):
    """Size and modification time of a TIFF's file (for a TIFF inside a zip, the zip's), to tell whether a copy of it is still current."""

    path = src_path[len('/vsizip/'):].split('.zip/')[0] + '.zip' if src_path.startswith('/vsizip/') else src_path
    info = os.stat(path)

    return {'size': info.st_size, 'mtime': int(info.st_mtime)}

def source_record_path(dst_path):
    """The small JSON file next to a COG copy recording what it was made from: <copy>.source.json."""

    return dst_path + '.source.json'

def set_copy_nodata(path, value, progress=None):
    """Sets the no data value of a COG copy and rebuilds its overviews, keeping its <copy>.source.json in step (so adding its original again reuses it)."""

    set_nodata(path, value, rebuild_overviews=True, progress=progress)

    try:
        with open(source_record_path(path)) as f:
            record = json.load(f)
    except (OSError, ValueError):
        return

    _write_text(source_record_path(path), json.dumps({**record, 'nodata': value, 'mask': True, 'alpha_rule': True}))

def make_cog(src_path, dst_path, nodata=None, progress=None):
    """
    A COG copy of one TIFF at dst_path, with an optional no data value. Returns dst_path.
    An existing copy is reused if its original hasn't changed since (same size and modification time); if only the requested no data value differs,
    the value is set in the copy and its overviews rebuilt, instead of copying again. What the copy was made from is recorded in <copy>.source.json.
    """

    record_path = source_record_path(dst_path)
    state = {'source': src_path, **_source_state(src_path)}

    try:
        with open(record_path) as f:
            record = json.load(f)
    except (OSError, ValueError):
        record = None

    if record is not None and os.path.exists(dst_path) and all(record.get(key) == value for key, value in state.items()):
        if not record.get('colorinterp'): # made before copies kept their bands' color interpretations: only the header changes (first: the mask needs alpha)
            with rasterio.open(src_path) as src, rasterio.open(dst_path, 'r+') as copy:
                if copy.colorinterp != src.colorinterp:
                    copy.colorinterp = src.colorinterp

            record = {**record, 'colorinterp': True}

        with rasterio.open(dst_path) as copy:
            has_alpha = _alpha_band(copy.colorinterp) is not None

        if nodata is not None and record.get('nodata') != nodata:
            with rasterio.open(dst_path) as copy:
                _check_nodata(nodata, copy.dtypes[0], os.path.basename(src_path))

            set_nodata(dst_path, nodata, rebuild_overviews=True, progress=progress)
            record = {**record, 'nodata': nodata, 'mask': True, 'alpha_rule': True}
        elif (record.get('nodata') is not None and not record.get('mask')) or (has_alpha and not record.get('alpha_rule')):
            # Made before copies had masks, or before the mask followed the alpha band: given one, so mosaics read its overviews
            set_nodata(dst_path, record.get('nodata'), rebuild_overviews=True, progress=progress)
            record = {**record, 'mask': True, 'alpha_rule': True}

        # 'alpha_rule': its mask (if any) follows _valid_mask's rule; without an alpha band the rule hasn't changed
        _write_text(record_path, json.dumps({**record, 'alpha_rule': True}))

        return dst_path

    os.makedirs(os.path.dirname(dst_path), exist_ok=True)

    if os.path.exists(dst_path): # made from an earlier version of the original
        os.remove(dst_path)

    make_cog_copy(src_path, dst_path, progress, nodata=nodata)

    with rasterio.open(dst_path) as copy:
        # 'mask': it has the internal mask of its value and alpha band; 'colorinterp': its bands' color interpretations are the original's (e.g. alpha);
        # 'alpha_rule': the mask leaves alpha out of the every-band rule and counts alpha 0 as no data (see _valid_mask)
        has_mask = copy.nodata is not None or _alpha_band(copy.colorinterp) is not None
        _write_text(record_path, json.dumps({**state, 'nodata': copy.nodata, 'mask': has_mask, 'colorinterp': True, 'alpha_rule': True}))

    return dst_path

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
                    'alpha': _alpha_band(src.colorinterp),
                    'coarsest': max(src.width, src.height) // (overviews[-1] if overviews else 1), # long side of the coarsest overview (or the image)
                    'mask': MaskFlags.per_dataset in src.mask_flag_enums[0] and MaskFlags.alpha not in src.mask_flag_enums[0] and MaskFlags.nodata not in src.mask_flag_enums[0]} # an internal mask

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

def _readable_in_place(path):
    """Whether GDAL can read a TIFF without decompressing a stream first: a plain file, or a zip member stored without compression (TIFFs are compressed already)."""

    if not path.startswith('/vsizip/'):
        return True

    zip_path, _, member = path[len('/vsizip/'):].partition('.zip/')

    with zipfile.ZipFile(zip_path + '.zip') as archive:
        return archive.getinfo(member).compress_type == zipfile.ZIP_STORED

def check_merge_sources(paths, nodata=None, progress=None):
    """
    Checks TIFFs before they are merged into a mosaic VRT: same CRS, band count and data type, north-up, and no data values that fit.
    Returns {path: True if it can be used in place}: a COG (tiled, with overviews down to at most 1024 pixels) that is a plain file or a stored zip member.
    The others need a COG copy first, so the mosaic can be read quickly at any zoom.
    """

    infos = _scan_tiffs(paths, progress, 'Checking TIFFs can be merged')

    for info in infos:
        _check_nodata((nodata or {}).get(info['path']), info['dtype'], os.path.basename(info['path']))

    def in_place(info):
        tiled = info['block'][0] > 1 and info['block'][1] < info['width'] and max(info['block']) <= 1024
        small = max(info['width'], info['height']) <= 1024

        return (small or (tiled and info['coarsest'] <= 1024)) and _readable_in_place(info['path'])

    return {info['path']: in_place(info) for info in infos}

GDAL_DATA_TYPES = {'uint8': 'Byte', 'int8': 'Int8', 'uint16': 'UInt16', 'int16': 'Int16', 'uint32': 'UInt32', 'int32': 'Int32',
                   'uint64': 'UInt64', 'int64': 'Int64', 'float32': 'Float32', 'float64': 'Float64'}

def _source_xml(path, vrt_dir):
    """A VRT SourceFilename element: relative to the VRT for files in its folder (so the folder can be moved), absolute otherwise."""

    if os.path.dirname(path) == vrt_dir:
        return f'<SourceFilename relativeToVRT="1">{escape(os.path.basename(path))}</SourceFilename>'

    return f'<SourceFilename relativeToVRT="0">{escape(path)}</SourceFilename>'

def _write_text(path, text):
    """Writes a file as .partial first, so it appears complete or not at all."""

    with open(path + '.partial', 'w') as f:
        f.write(text)

    os.replace(path + '.partial', path)

def write_mosaic_vrt(sources, vrt_path, nodata=None, progress=None):
    """
    Writes a mosaic VRT of TIFFs (in drawing order: later ones are drawn over earlier ones wherever they have data). No pixels are copied.
    Each TIFF gets a small wrapper VRT in the folder next to vrt_path (<name>/), and its no data pixels are left out in one of three ways:
    - its internal mask (COG copies have one from their no data value, by the every-band rule): the mosaic uses it (UseMaskBand), so overlapping TIFFs
      never mix bands;
    - otherwise its alpha band, if it has one (a COG used in place; its no data value, if any, is then not used);
    - otherwise its no data value, per band (NODATA): where it overlaps another TIFF, a pixel that is no data in only some bands shows the other TIFF's
      values in those bands. An all-bands mask from NODATA_VALUES would avoid that, but GDAL has no overviews of it, so every zoomed-out read went
      through the full resolution of every TIFF.
    nodata: {path: value} chosen by the user; otherwise a TIFF's declared value, or its internal mask. The mosaic's no data value is the most common one.
    Its overviews are virtual: read from the TIFFs' own overviews (OverviewList). Reuses an existing vrt_path. Returns vrt_path.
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
        info['use_mask'] = info['mask'] and (chosen is None or chosen == info['nodata']) # a different chosen value overrides the TIFF's mask
        info['use_alpha'] = not info['use_mask'] and info['alpha'] is not None # e.g. an RGBA COG used in place: its alpha band is its mask
        info['nodata'] = chosen if chosen is not None else info['nodata']
        _check_nodata(info['nodata'], info['dtype'], os.path.basename(info['path']))

    values = [info['nodata'] for info in infos if info['nodata'] is not None]
    mosaic_nodata = max(values, key=lambda value: (values.count(value), -values.index(value))) if values else None # most common; ties: first in drawing order

    if mosaic_nodata is None and any(info['use_mask'] or info['use_alpha'] for info in infos): # pixels masked out are filled with 0; marked as no data so they stay transparent
        mosaic_nodata = 0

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

        for band in range(1, info['count'] + 1):
            lines += [f'  <VRTRasterBand dataType="{data_type}" band="{band}">',
                      f'    <ColorInterp>{info["colorinterp"][band - 1].name.capitalize()}</ColorInterp>',
                      f'    <SimpleSource>{source}<SourceBand>{band}</SourceBand>{props}{rect}</SimpleSource>',
                      '  </VRTRasterBand>']

        if info['use_mask'] or info['use_alpha']: # a COG copy's mask of its no data value and alpha band, e.g. a JPEG COG's own, or the alpha band
            mask_band = 'mask,1' if info['use_mask'] else str(info['alpha'] + 1)
            lines += ['  <MaskBand><VRTRasterBand dataType="Byte">',
                      f'    <SimpleSource>{source}<SourceBand>{mask_band}</SourceBand>{rect}</SimpleSource>',
                      '  </VRTRasterBand></MaskBand>']

        lines.append('</VRTDataset>')
        _write_text(wrapper_path, '\n'.join(lines) + '\n')

        dst = (f'<DstRect xOff="{(info["bounds"].left - left) / x_res!r}" yOff="{(top - info["bounds"].top) / y_res!r}" '
               f'xSize="{info["width"] * info["res"][0] / x_res!r}" ySize="{info["height"] * info["res"][1] / y_res!r}"/>')

        if info['use_mask'] or info['use_alpha']:
            masking = '<UseMaskBand>true</UseMaskBand>'
        elif info['nodata'] is not None: # per band (see above)
            masking = f'<NODATA>{info["nodata"]!r}</NODATA>'
        else:
            masking = ''

        for band in range(1, info['count'] + 1):
            sources_xml[band - 1].append(f'    <ComplexSource resampling="nearest"><SourceFilename relativeToVRT="1">{escape(os.path.basename(folder))}/{escape(os.path.basename(wrapper_path))}</SourceFilename>'
                                         f'<SourceBand>{band}</SourceBand>{props}<SrcRect xOff="0" yOff="0" xSize="{info["width"]}" ySize="{info["height"]}"/>{dst}'
                                         f'{masking}</ComplexSource>')

    lines = [f'<VRTDataset rasterXSize="{width}" rasterYSize="{height}">', f'  {srs}',
             f'  <GeoTransform>{left!r}, {x_res!r}, 0, {top!r}, 0, {-y_res!r}</GeoTransform>',
             f'  <OverviewList resampling="nearest">{" ".join(str(factor) for factor in _overview_factors(width, height))}</OverviewList>'] # zoomed-out reads use the TIFFs' overviews

    for band in range(1, first['count'] + 1):
        lines.append(f'  <VRTRasterBand dataType="{data_type}" band="{band}">')

        if mosaic_nodata is not None: # also the value of pixels no TIFF covers
            lines.append(f'    <NoDataValue>{mosaic_nodata!r}</NoDataValue>')

        lines += [f'    <ColorInterp>{first["colorinterp"][band - 1].name.capitalize()}</ColorInterp>', *sources_xml[band - 1], '  </VRTRasterBand>']

    lines.append('</VRTDataset>')
    _write_text(vrt_path, '\n'.join(lines) + '\n')

    return vrt_path

def _describe_crs(crs):
    """A CRS as people know it: its name and authority code (e.g. WGS 84 / UTM zone 33S (EPSG:32733)), or None if there isn't one."""

    if not crs:
        return None

    match = re.match(r'\s*\w+\["([^"]*)"', crs.to_wkt()) # the WKT's first quoted string is the CRS's name
    name = match.group(1) if match else crs.to_string()
    authority = crs.to_authority()

    return f'{name} ({authority[0]}:{authority[1]})' if authority and authority[1] not in name else name

def preview_tiff(path, max_size=600):
    """
    A small preview of a TIFF for choosing its no data value before its COG copy is made: every Nth pixel (nearest neighbor), so only a sample of the
    file is read. Returns its size, data type and declared no data value; the most common pixel values along the preview's edges (where fill values
    usually are); a suggested no data value (the declared one, or else the most common edge value if it is the same in every band and covers at least
    a tenth of the edges); and the preview's raw values, compressed (numpy .npy, zlib, base64). Edge values and the suggestion leave out the alpha
    band ('alpha': its position from 0, or None), as the no data rule does (see _valid_mask). 'band_types': each band's color interpretation.
    max_size: the no data window shows previews at most 480 pixels across, and the result comes back over SSH at about 0.5 MB/s for all jobs together,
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

