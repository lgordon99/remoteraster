# RemoteRaster

A QGIS plugin for viewing large rasters stored on a Slurm cluster without downloading them.

You log in to the cluster over SSH, browse its folders, and add TIFFs, VRTs, or zip files of TIFFs, to the map. Each raster is shown as a tile layer. The tiles are rendered on the cluster, next to the data, so only screen-sized images cross the network. This keeps viewing fast even over slow connections.

> **Note:** RemoteRaster is still in development (0.1.0). If something doesn't work, please [open an issue](https://github.com/lgordon99/remoteraster/issues) (see [Reporting problems](#reporting-problems)).

## Requirements

- QGIS 3.22 or later, on macOS, Linux or Windows.
- SSH access to a Linux cluster with Slurm (`sbatch`, `srun`, `squeue`). Login works with SSH keys (including the SSH agent), passwords, and keyboard-interactive prompts such as two-factor codes.
- Internet access on the cluster's login node, the first time only. RemoteRaster downloads a standalone Python and its packages into `~/.remoteraster_runtime` on the cluster.

Besides RemoteRaster itself (see [Installing](#installing)), nothing has to be installed by hand. On first use, the plugin also sets up its local gateway's Python environment in `~/.remoteraster_runtime` on your computer.

## Installing

1. **Get the code:** [download it as a zip](https://github.com/lgordon99/remoteraster/archive/main.zip) and unzip it, or clone it with Git:
   ```bash
   git clone https://github.com/lgordon99/remoteraster.git
   ```
2. **Link it into QGIS's plugins folder:** open a terminal (Terminal on macOS and Linux, PowerShell on Windows) and run the commands for your system below. First replace `PATH_TO_REMOTERASTER` with the path to the code, absolute or relative to your current folder (write `$HOME/...` rather than `~/...`, since `~` isn't expanded inside quotes).

   The commands turn the path into an absolute one first: a link stores its target as typed, and a relative one would be read from the plugins folder, giving a broken link. A path that doesn't exist stops the commands before a link is made. Running them again, e.g. after downloading the code to a new folder, replaces an existing link; after a `git pull` in the same folder, nothing needs relinking.

   macOS:
   ```bash
   if [ -d "$HOME/Library/Application Support/QGIS/QGIS4" ]; then qgisDir=QGIS4; else qgisDir=QGIS3; fi
   mkdir -p "$HOME/Library/Application Support/QGIS/$qgisDir/profiles/default/python/plugins"
   target="$(cd "PATH_TO_REMOTERASTER" && pwd)" && ln -sfn "$target" "$HOME/Library/Application Support/QGIS/$qgisDir/profiles/default/python/plugins/remoteraster"
   ```

   Linux:
   ```bash
   if [ -d "$HOME/.local/share/QGIS/QGIS4" ]; then qgisDir=QGIS4; else qgisDir=QGIS3; fi
   mkdir -p "$HOME/.local/share/QGIS/$qgisDir/profiles/default/python/plugins"
   target="$(cd "PATH_TO_REMOTERASTER" && pwd)" && ln -sfn "$target" "$HOME/.local/share/QGIS/$qgisDir/profiles/default/python/plugins/remoteraster"
   ```

   Windows (PowerShell):
   ```powershell
   $qgisDir = if (Test-Path "$env:APPDATA\QGIS\QGIS4") { "QGIS4" } else { "QGIS3" }
   New-Item -ItemType Directory -Force -Path "$env:APPDATA\QGIS\$qgisDir\profiles\default\python\plugins"
   $link = "$env:APPDATA\QGIS\$qgisDir\profiles\default\python\plugins\remoteraster"
   $target = (Resolve-Path "PATH_TO_REMOTERASTER" -ErrorAction Stop).Path
   if (Test-Path $link) { (Get-Item $link).Delete() }
   New-Item -ItemType Junction -Path $link -Target $target
   ```
3. **Enable it:** restart QGIS, open **Plugins → Manage and Install Plugins… → Installed**, and check **RemoteRaster**.
4. Click the RemoteRaster toolbar button and follow [Using it](#using-it). The first login takes a few minutes longer: your computer downloads the gateway's Python environment, and the cluster's login node downloads its own into `~/.remoteraster_runtime`. Both need internet access, that time only.

**Updating:** with Git, run `git pull` in the code's folder and restart QGIS. With a downloaded zip, download it again and link the new folder (step 2).

**From a zip of the plugin:** if you were sent `remoteraster-<version>.zip` (made by `tools/build_zip.py`), install it instead with **Plugins → Manage and Install Plugins… → Install from ZIP**. A newer zip installed the same way replaces the old one. Don't use **Install from ZIP** for GitHub's zip of the code: its folder is named `remoteraster-main`, not `remoteraster`, and QGIS would install the plugin under that name.

### Reporting problems

Please report problems in [GitHub Issues](https://github.com/lgordon99/remoteraster/issues), saying what you were doing and what happened. RemoteRaster logs what it does under **View → Panels → Log Messages**, in the RemoteRaster tab; include that log too (its first line gives the RemoteRaster, QGIS, GDAL and Python versions and the operating system). Jobs left on the cluster after a problem can be checked with `squeue --me`.

## Using it

1. Click the RemoteRaster toolbar button to open the panel.
2. Enter your username and the cluster's login node, either `host` or `host:port`, and click **Log in**. Answer any password or code prompts.
   - **Account** (optional): the Slurm account to charge jobs to (`-A`). Leave it empty to use your default account. Some clusters require one, refusing jobs without it (for example with `AssocMaxSubmitJobLimit`). It's checked when you log in, and saved with the project.
   - **Partition** (optional): a Slurm partition for every job (`-p`), instead of RemoteRaster choosing one (see [Partitions](#how-it-works)). It's used as it is, even a requeue or GPU partition, and jobs aren't moved from it when it's full. If its time limit is shorter than a job asks for, the job asks for the partition's limit. It's checked when you log in, and saved with the project.
3. The first time in a project, choose a **working folder** on the cluster. COG copies and mosaics are kept there, so a scratch file system is a good choice. Projects that use the same working folder share their copies. Type its path, or click **Browse...** to pick it in the remote file browser, where **New folder** makes one. A typed folder that doesn't exist yet is created.
4. Click **Add rasters...**, browse to the TIFFs or zip files, and select one or more.
   - **Keep TIFFs separate:** each TIFF becomes its own layer.
   - **Merge into one mosaic named ...:** the TIFFs, including every TIFF inside the selected zips, become one layer.
   - When you click **Add**, any TIFF that doesn't declare a no data value, and has no alpha band, opens the no data window, so you can choose one before anything is made. See [No data](#no-data).
   - Then rasters whose bands to show aren't clear open the band window: 4 or more bands that aren't red, green, blue and alpha (e.g. R, G, B, NIR, or unmarked bands with alpha), 3 bands not marked as red, green and blue, or 2 bands where the second isn't alpha. See [Display](#display).
5. The layers appear at the top of the Layers panel, outside any group. Choose a job length in the panel's Tile server section to start the tile server; it shows its time left there.

Right-click a RemoteRaster layer for:
- **Zoom to raster:** a tile layer's own extent is the whole world, so QGIS's usual zoom to layer doesn't help.
- **Choose bands...:** which bands the tile layer shows. See [Display](#display).
- **Set no data on the cluster...** (not for mosaics)
- **Backdrop while tiles load:** under each tile layer lies a small image of the whole raster (about 2048 px on its longest side), drawn like its tiles and kept on your computer (`~/.remoteraster_runtime/backdrops`). QGIS draws it at once at any zoom, so after a zoom you see a blurred picture until the new tiles arrive, rather than a blank map. It's hidden from the Layers panel and follows its tile layer: switched on and off, moved and removed with it, and made again when you change its bands or no data value. It's not drawn while the tile layer is partly transparent, since the layers below would then show through less than you set.
- **Add data layer (original pixels):** each added raster comes with a data layer, named after the raster (the tile layer is `<name> (XYZ tiles)`), a regular GDAL layer that reads the full-resolution pixels through the SSH connection. It's added switched off below the tile layer, for the Identify tool and processing algorithms, not for display. It's drawn like the tiles, with the same bands, stretch and color map, and follows **Choose bands...**, so there's no need to open its Properties: for a big mosaic, QGIS computes statistics there, which can freeze it for minutes. This action adds it back if you removed it.

**Saved projects** keep their RemoteRaster layers, and their login (username and host), working folder and last browsed folder. Nothing is kept in QGIS's own settings, so a new project starts empty. When you reopen a project, the panel asks you to log in. The layers stay switched off until the tile server is running, then come back on.

**Opening another project**, or starting a new one, logs out: the cluster jobs are cancelled and the connection closed, since the next project may use another user, cluster or working folder.

**Disconnect**, unloading the plugin, or quitting QGIS cancels the cluster jobs and closes the connection. That's every job of yours whose name starts with `remoteraster_`, including ones still queued and ones left by an earlier session, and also those of any other RemoteRaster session you have open with the same user.

## How it works

**Gateway.** The plugin runs a small local web server (`gateway/gateway.py`, at `127.0.0.1:2000`, or the next free port if another program uses it). It holds one SSH connection to the cluster and does everything through it:
- **Streaming files to QGIS's GDAL,** with HTTP range requests, at `/file/<token>/<path>`. The gateway only answers requests that carry its secret token (in file URLs, and in a header for everything else), so other programs on your computer, and web pages open in your browser, can't use it.
- **Listing folders,** and the TIFFs inside zip files.
- **Running tasks** from `cluster/raster_operations.py` as Slurm jobs, many in parallel over a single SSH channel, and relaying their progress.
- **Running the tile server** (`cluster/tile_server.py`, rio-tiler) as a Slurm job, and forwarding `127.0.0.1:3000` (or the next free port) to it. The tile server job has 4 CPUs, 4 GB and a time limit of 1 to 8 hours. It never starts on its own: when there are rasters to show, the panel's Tile server section asks you to choose a **Time**, and choosing one starts it. A shorter job charges less of your fairshare and can also start in partitions with short limits. When it ends, its tile layers are switched off and you're asked to choose a length again; the length isn't saved, so each start is your choice.

**Partitions.** Unless you choose one when you log in, each job is submitted once to every partition that would take it (`-p davies,sapphire,shared`), and Slurm starts it in whichever can run it first. These are the partitions whose time limit allows the job's (30 minutes for previews and checks, 2 hours for copies, the length you choose, 1 to 8 hours, for the tile server), leaving out preemptible (requeue) partitions and partitions with only GPU nodes. Each is checked with `sbatch --test-only` once per login for each kind of job, because one partition refusing a job, e.g. for a minimum memory request, could make Slurm refuse it in the whole list. A partition the cluster won't take in a list (some test partitions) isn't used. If that check doesn't work on a cluster, the partitions are tried one by one, the default first: a job still waiting 10 seconds after Slurm queued it is cancelled and submitted to the next, and in the last one it waits as long as it takes. If the cluster limits how many jobs each user can submit, RemoteRaster runs at most that many at once, counting the jobs you already have, and starts the rest as they finish; a job refused for a limit anyway (some clusters set one per partition) tries again every 30 seconds, for up to an hour. All scheduler-specific code is in `gateway/runners.py`.

**COG copies.** Large TIFFs are often stored as full-width rows without overviews, so any view, and especially a zoomed-out one, reads most of the file. Each TIFF you add separately is therefore copied once into the working folder as a cloud-optimized GeoTIFF (COG): 512 × 512 tiles, lossless DEFLATE compression, and overviews. Pixel values are unchanged, and so are the bands' color interpretations, so an alpha band still makes pixels transparent. A TIFF that is already a COG is shown where it is, with no copy, unless you chose a no data value for it (copies carry the no data value as an internal mask; a COG's copy is then the file as it is, with the mask added) or it's inside a zip file. Don't move, rename or delete a TIFF shown this way. VRTs are handled the same way: one with overviews down to 1024 pixels (its own `<OverviewList>`, or those of its single source) is shown as it is, and one without is copied, since every zoomed-out view would otherwise read all its sources at full resolution.
- **Naming:** copies go in `cogs/` and are named after their original, prefixed with a hash of its full path (`cogs/<hash>_<name>.tif`). The same TIFF added from any QGIS project reuses its copy, and two TIFFs with the same name never collide.
- **Change detection:** each copy records its original's size and modification time in `<copy>.source.json`. If the original changes, it is copied again.
- **Resources:** each copy is one Slurm job with 16 CPUs, 8 GB and a 2 h limit (a TIFF in a zip first gets an extraction job of 1 CPU and 2 GB), and copies run in parallel. Overview building reads ahead of GDAL, which helps on network file systems.

**Mosaics.** Merging writes `mosaics/<name>.vrt`, a small GDAL VRT that places each TIFF, so no merged copy of the pixels is written.
- **Used in place:** TIFFs that are already cloud-optimized are used where they are, if they're not inside a zip. The others get a COG copy first, including every TIFF in a zip. A TIFF in a zip is first extracted in one pass, since reading a compressed one in place jumps back and forth and decompresses it many times over. Extraction runs on one core however many a job has, so it's a job of its own, with 1 CPU and 2 GB. If the TIFF is already a COG and has no no data value, the extracted TIFF is the copy, as it is. Otherwise a second job, of a copy's size, makes the copy from the extracted file (adding the no data value's mask to a COG, or converting anything else), then deletes it.
- **Overlaps and resolution:** where TIFFs overlap, the later one in name order wins wherever it has data. The mosaic uses the finest resolution among them.
- **Overviews:** zoomed-out views read each TIFF's own overviews.
- **Requirements:** the TIFFs must share a CRS, band count and data type, and be north-up.
- **Keep originals in place:** don't move, rename or delete TIFFs that a mosaic uses in place.
- **Reuse:** a mosaic name that already exists is reused.

## No data

**The rule.** A pixel is no data only when **every band** equals the no data value. With a no data value of 0, a black pixel (0, 0, 0) is no data, but (0, 12, 40) is not. No data pixels are transparent, and overviews leave them out.

**Alpha bands.** A band marked as alpha (as in RGBA orthomosaics) is left out of the every-band rule, and a pixel whose alpha is 0 is no data too, with or without a no data value. So an RGBA fill of (255, 255, 255, 0) is no data with a no data value of 255, and without any no data value. COG copies with a no data value carry both in their internal mask, so tiles, overviews and mosaics agree; a copy with only an alpha band is masked by the alpha band itself. A COG used in place in a mosaic is masked by its alpha band if it has one (its no data value is then not used).

**Choosing no data values before copying.** Many orthomosaics fill the area around the image with one pixel value (often 0 or 255) without declaring it as no data. So when you click **Add**, RemoteRaster checks every selected TIFF:
- **Previews:** RemoteRaster reads the no data value each TIFF declares from its header, without a job, and those TIFFs keep it. TIFFs with an alpha band aren't asked either, since alpha 0 already marks their fill, and nor are TIFFs with a mask of their own (e.g. JPEG TIFFs, or RemoteRaster mosaics); if one has an opaque fill, set its no data value afterwards from the layer's menu. Only the other TIFFs that declare none get a low-resolution preview (about 600 pixels across), one short job each, and open the no data window. Cancel returns to the file browser.
- **Inspecting:** click a pixel to see its values. Pixels matching the chosen no data value are drawn as a checkerboard.
- **Choosing a no data value:** each TIFF needs a no data value before **OK** is enabled. Type a number, or `none` for no no data value, or click **Use for all TIFFs** to give every TIFF the typed no data value. The box shows a suggested no data value in gray, a pixel value that fills at least a tenth of the TIFF's edges, if there is one, but it isn't filled in for you.
- **When it's applied:** the no data values are written as the copies are made, so overviews are built only once.

**In a mosaic,** each TIFF keeps its own no data value, through a small wrapper VRT in `mosaics/<name>/`. COG copies carry their no data value as an internal mask, so where they overlap they never mix bands. A COG used in place with a no data value but no mask gets one in its wrapper, made by the same every-band rule and read from the COG's own overviews, so it never mixes bands either. The mosaic itself declares no no data value, since a no data value can't tell a pixel left out from a real one that equals it. Instead, a mosaic gets a mask of where any TIFF has data, which QGIS shows as an extra alpha band; one with an alpha band of its own marks its gaps with alpha 0. Identify then shows real pixel values everywhere, and 0 with alpha 0 in gaps.

**Set no data on the cluster...** changes a layer's no data value later:
- **Copy:** writes the no data value into the copy and rebuilds its overviews.
- **Mosaic:** not offered, since a no data value for the whole mosaic would hide real pixels equal to it in every TIFF. To change one TIFF's no data value, remove the mosaic, delete its VRT in `mosaics/`, and add it again: copies are reused, and one given a new no data value is changed in place, without copying again.
- **COG used in place:** your original is never written to, so it gets a COG copy with the no data value (an existing one is reused), and the layer switches to the copy.

## Display

**Bands.** A tile layer shows either three bands as red, green and blue, or one band with the gnuplot2 color map. By default, rasters with 3 or more bands show bands 1 to 3 as RGB, and others show band 1.
- **Choosing bands:** right-click a layer and choose **Choose bands...**, for example 4, 3, 2 for false color, or band 4 alone. Saved projects keep the choice.
- **When you're asked:** the band window opens when you add a raster whose default would only be a guess: 4 or more bands, unless they're marked as red, green and blue in that order followed only by alpha; 3 bands not marked as red, green and blue in that order (unmarked bands may be e.g. elevation, slope and aspect); or 2 bands where the second isn't alpha, which would never be shown. A mosaic gets one choice for all its TIFFs. As with no data values, nothing is chosen for you: the suggestion is shown in gray, and **OK** is enabled once every raster has its bands.

**Stretch.** 8-bit bands are drawn as they are. Other bands are each stretched between their own minimum and maximum.

**Tile formats and zoom.** Tiles with data in every pixel are JPEG (quality 85), several times smaller than PNG, which matters on slow SSH connections. Tiles with no data in some pixels are PNG, which is lossless and keeps the transparency. From the zoom level that matches the raster's resolution, every tile is PNG, so the pixels you see are exact. The copies on the cluster are always lossless. Tile layers go to zoom level 30, the deepest tile level QGIS supports, so the raster's pixels show as sharp squares rather than the blur QGIS gives tiles it enlarges.

## Development

Clone the repository and link it into QGIS's plugins folder as in [Installing](#installing), so QGIS runs your working copy; reload the plugin (e.g. with the Plugin Reloader plugin) or restart QGIS after a change.

To make a zip for testers, run `python tools/build_zip.py`. It writes `dist/remoteraster-<version>.zip` with only the plugin's files (no `.git`, `docs/`, `CLAUDE.md` or caches), using the files as they are on disk. Raise `version` in `metadata.txt` for each new zip.

Layout:
- **Plugin (runs in QGIS):** `plugin.py` (the panel, layers and projects), `dialogs.py` (the file browser and the no data window), `client.py` (calls to the gateway), `runtime.py` (the gateway's local environment and process), `style.py` and `icons.py` (colors, and the system's emoji as icons, or drawn SVG icons where it has no emoji font).
- **Gateway (runs locally, in its own environment):** `gateway/gateway.py`, `gateway/runners.py`.
- **On the cluster:** `cluster/raster_operations.py` (the tasks), `cluster/remote_tasks.py` (runs one task in a job), `cluster/tile_server.py`, `cluster/setup_env.sh` and `cluster/runtime.sh` (the cluster environment). They're uploaded to `<working folder>/code/` when needed.

## Known issues

- Closing a mosaic's data layer can log `ERROR 4: Failed to open /vsicurl/... .vrt to write`. QGIS computes statistics, which GDAL tries to save inside the VRT, but the file is read-only. Nothing is lost.

## License

RemoteRaster is released under the [MIT License](LICENSE).
