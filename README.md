# RemoteRaster

A QGIS plugin for viewing large rasters stored on a Slurm cluster without downloading them.

You log in to the cluster over SSH, browse its folders, and add TIFFs (or zip files of TIFFs) to the map. Each raster is shown as a tile layer. The tiles are rendered on the cluster, next to the data, so only screen-sized images cross the network. This keeps viewing fast even over slow connections, such as from Europe to a cluster in Boston.

> **Status:** experimental (0.1.0). It needs a Slurm cluster; support for machines without a scheduler is planned.

## Requirements

- QGIS 3.22 or later, on macOS, Linux or Windows.
- SSH access to a Linux cluster with Slurm (`sbatch`, `srun`, `squeue`). Login works with SSH keys (including the SSH agent), passwords, and keyboard-interactive prompts such as two-factor codes.
- Internet access on the cluster's login node, the first time only. RemoteRaster downloads a standalone Python and its packages into `~/.remoteraster_runtime` on the cluster.

Nothing has to be installed by hand. On first use, the plugin also sets up its local gateway's Python environment in `~/.remoteraster_runtime` on your computer.

## Using it

1. Click the RemoteRaster toolbar button to open the panel.
2. Enter your username and the cluster's login node, either `host` or `host:port`, and click **Log in**. Answer any password or code prompts.
3. The first time in a project, choose a **working folder** on the cluster. COG copies and mosaics are kept there, so a scratch file system is a good choice. Projects that use the same working folder share their copies.
4. Click **Add rasters...**, browse to the TIFFs or zip files, and select one or more.
   - **Keep TIFFs separate:** each TIFF becomes its own layer.
   - **Merge into one mosaic named ...:** the TIFFs, including every TIFF inside the selected zips, become one layer.
   - When you click **Add**, any TIFF that doesn't declare a no data value opens the no data window, so you can choose one before anything is made. See [No data](#no-data).
   - Then rasters with 4 or more bands that aren't just RGB and alpha (e.g. R, G, B, NIR) open the band window, to choose which bands to show. See [Display](#display).
5. The layers appear in the Layers panel, in the selected group if there is one. The tile server starts on the cluster the first time and shows its time left in the panel.

Right-click a RemoteRaster layer for:
- **Zoom to raster:** a tile layer's own extent is the whole world, so QGIS's usual zoom to layer doesn't help.
- **Choose bands...:** which bands the tile layer shows. See [Display](#display).
- **Set no data on the cluster...**
- **Add data layer (original pixels):** each added raster comes with a data layer, named after the raster (the tile layer is `<name> (XYZ tiles)`), a regular GDAL layer that reads the full-resolution pixels through the SSH connection. It's added switched off below the tile layer, for the Identify tool and processing algorithms, not for display. This action adds it back if you removed it.

**Saved projects** keep their RemoteRaster layers, and their login (username and host), working folder and last browsed folder. Nothing is kept in QGIS's own settings, so a new project starts empty. When you reopen a project, the panel asks you to log in. The layers stay switched off until the tile server is running, then come back on.

**Opening another project**, or starting a new one, logs out: the cluster jobs are cancelled and the connection closed, since the next project may use another user, cluster or working folder.

**Disconnect**, unloading the plugin, or quitting QGIS cancels the cluster jobs and closes the connection.

## How it works

**Gateway.** The plugin runs a small local web server (`gateway/gateway.py`, at `127.0.0.1:9100`). It holds one SSH connection to the cluster and does everything through it:
- **Streaming files to QGIS's GDAL,** with HTTP range requests, at `/file/<token>/<path>`. A secret token in each URL keeps other local programs out.
- **Listing folders,** and the TIFFs inside zip files.
- **Running tasks** from `cluster/raster_operations.py` as Slurm jobs, many in parallel over a single SSH channel, and relaying their progress.
- **Running the tile server** (`cluster/tile_server.py`, rio-tiler) as a Slurm job, and forwarding `127.0.0.1:9101` to it. The tile server job has 1 CPU, 4 GB and an 8 h limit. When it ends, the gateway submits a new one, and the tile layers keep working.

All scheduler-specific code is in `gateway/runners.py`.

**COG copies.** Large TIFFs are often stored as full-width rows without overviews, so any view, and especially a zoomed-out one, reads most of the file. Each TIFF you add separately is therefore copied once into the working folder as a cloud-optimized GeoTIFF (COG): 512 × 512 tiles, lossless DEFLATE compression, and overviews. Pixel values are unchanged, and so are the bands' color interpretations, so an alpha band still makes pixels transparent.
- **Naming:** copies go in `cogs/` and are named after their original, prefixed with a hash of its full path (`cogs/<hash>_<name>.tif`). The same TIFF added from any QGIS project reuses its copy, and two TIFFs with the same name never collide.
- **Change detection:** each copy records its original's size and modification time in `<copy>.source.json`. If the original changes, it is copied again.
- **Resources:** each copy is one Slurm job with 16 CPUs, 8 GB and a 2 h limit, and copies run in parallel. Overview building reads ahead of GDAL, which helps on network file systems.

**Mosaics.** Merging writes `mosaics/<name>.vrt`, a small GDAL VRT that places each TIFF, so no merged copy of the pixels is written.
- **Used in place:** TIFFs that are already cloud-optimized are used where they are. This applies to plain files and to TIFFs stored uncompressed inside a zip. The others get a COG copy first, including TIFFs in compressed zips, which are converted straight from the zip.
- **Overlaps and resolution:** where TIFFs overlap, the later one in name order wins wherever it has data. The mosaic uses the finest resolution among them.
- **Overviews:** zoomed-out views read each TIFF's own overviews.
- **Requirements:** the TIFFs must share a CRS, band count and data type, and be north-up.
- **Keep originals in place:** don't move, rename or delete TIFFs (or zips) that a mosaic uses in place.
- **Reuse:** a mosaic name that already exists is reused.

## No data

**The rule.** A pixel is no data only when **every band** equals the no data value. With a value of 0, a black pixel (0, 0, 0) is no data, but (0, 12, 40) is not. No data pixels are transparent, and overviews leave them out.

**Alpha bands.** A band marked as alpha (as in RGBA orthomosaics) is left out of the every-band rule, and a pixel whose alpha is 0 is no data too, with or without a no data value. So an RGBA fill of (255, 255, 255, 0) is no data with a value of 255, and without any value. COG copies carry this in their internal mask, so tiles, overviews and mosaics agree. A COG used in place in a mosaic is masked by its alpha band if it has one (its no data value is then not used).

**Choosing values before copying.** Many orthomosaics fill the area around the image with a value (often 0 or 255) without declaring it as no data. So when you click **Add**, RemoteRaster checks every selected TIFF:
- **Previews:** RemoteRaster reads the value each TIFF declares from its header, without a job, and those TIFFs keep it. Only the TIFFs that declare none get a low-resolution preview (about 600 pixels across), one short job each, and open the no data window. Cancel returns to the file browser.
- **Inspecting:** click a pixel to see its values. Pixels matching the chosen value are drawn as a checkerboard.
- **Choosing a value:** each TIFF needs a value before **OK** is enabled. Type a number, or `none` for no value, or click **Use for all TIFFs** to give every TIFF the typed value. The box shows a suggested value in gray, a value that fills at least a tenth of the TIFF's edges, if there is one, but it isn't filled in for you.
- **When it's applied:** the values are written as the copies are made, so overviews are built only once.

**In a mosaic,** each TIFF keeps its own value, through a small wrapper VRT in `mosaics/<name>/`. COG copies carry their value as an internal mask, so where they overlap they never mix bands. A COG used in place with a no data value but no mask is masked band by band, so where it overlaps another TIFF, a pixel that is no data in only some bands shows the other TIFF's values in those bands. The mosaic's own value is the most common one, and gaps between TIFFs are set to it.

**Set no data on the cluster...** changes a layer's value later:
- **Copy:** writes the value into the copy and rebuilds its overviews.
- **Mosaic:** only rewrites the mosaic's value, which takes seconds.

## Display

**Bands.** A tile layer shows either three bands as red, green and blue, or one band with the gnuplot2 color map. By default, rasters with 3 or more bands show bands 1 to 3 as RGB, and others show band 1.
- **Choosing bands:** right-click a layer and choose **Choose bands...**, for example 4, 3, 2 for false color, or band 4 alone. Saved projects keep the choice.
- **When you're asked:** rasters with 4 or more bands where a band after the third isn't alpha open the band window when you add them, since bands 1 to 3 would only be a guess. A mosaic gets one choice for all its TIFFs. As with no data values, nothing is chosen for you: the suggestion is shown in gray, and **OK** is enabled once every raster has its bands.

**Stretch.** 8-bit bands are drawn as they are. Other bands are each stretched between their own minimum and maximum.

**Tile formats and zoom.** Tiles are JPEG where every pixel has data, and PNG with transparency elsewhere. Each layer's maximum zoom matches the raster's resolution, and QGIS enlarges tiles beyond it.

## Development

Link the repository into QGIS's plugin folder, for example on macOS:

```
ln -s /path/to/remoteraster ~/Library/Application\ Support/QGIS/QGIS3/profiles/default/python/plugins/remoteraster
```

Layout:
- **Plugin (runs in QGIS):** `plugin.py` (the panel, layers and projects), `dialogs.py` (the file browser and the no data window), `client.py` (calls to the gateway), `runtime.py` (the gateway's local environment and process).
- **Gateway (runs locally, in its own environment):** `gateway/gateway.py`, `gateway/runners.py`.
- **On the cluster:** `cluster/raster_operations.py` (the tasks), `cluster/remote_tasks.py` (runs one task in a job), `cluster/tile_server.py`, `cluster/setup_env.sh` and `cluster/runtime.sh` (the cluster environment). They're uploaded to `<working folder>/.remoteraster/` when needed.

## Known issues

- Closing a mosaic's data layer can log `ERROR 4: Failed to open /vsicurl/... .vrt to write`. QGIS computes statistics, which GDAL tries to save inside the VRT, but the file is read-only. Nothing is lost.
