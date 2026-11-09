# Notes for working on RemoteRaster

RemoteRaster was split out of GeoLABEL (`../geolabel`), a QGIS plugin for active-learning labeling. It contains GeoLABEL's remote-TIFF features without the project folder, site groups or site table. GeoLABEL still has its own copy of this code. The plan is for GeoLABEL to depend on RemoteRaster (`plugin_dependencies=RemoteRaster`) and call it for remote TIFFs, then delete its copy. That step hasn't been done yet.

## Working with the author
- **American spelling** (center, color, neighbor), in code, comments and docs.
- **Explain before editing:** for design-level changes, explain what you want to change and why, and get a go-ahead first. Small requested fixes can go straight ahead.
- **Code style:** match the existing style. Comments explain why, not what; there's a blank line after control blocks; f-strings; descriptive names.

## Decisions and why
- **Everything is stored in the project, nothing in QGIS's settings:** the login (username, host), the working folder (with the user@host it was chosen for) and the last browsed folder are project entries (scope `RemoteRaster`). Opening or starting another project logs out (`_on_project_cleared`), since it may use another login. The URL token is made anew each time and never saved, since project files get shared; a gateway left running by an earlier QGIS is stopped through `/shutdown`, since its token is unknown.
- **One working folder per project,** chosen at its first login. Copies are named `cogs/<sha1(original path)[:10]>_<name>.tif`, so every project with that working folder reuses them. Each copy has `<copy>.source.json` ({source, size, mtime, nodata}). A changed original is copied again; a different requested no data value runs `set_nodata` with an overview rebuild instead of copying again.
- **Slurm only for now,** but everything scheduler-specific is in `gateway/runners.py` (`Runner` interface, `SlurmRunner`). A planned `DirectRunner` for machines without a scheduler would:
  - start processes over SSH, with a CPU budget (`RR_CPUS`, which `_allocated_cpus()` already reads);
  - keep track of process groups so they can be cancelled;
  - kill jobs when the SSH channel closes;
  - never be chosen when `sbatch` exists, since heavy work on a login node breaks cluster rules.
- **The every-band no data rule:** a pixel is no data only when every band equals the value. rasterio's and rio-tiler's masks work this way, but GDAL's per-band no data in a VRT doesn't. So COG copies with a no data value also get an internal mask of it (written with the pixels; `set_copy_nodata` rewrites it), which GDAL prefers to the value and builds overviews of. A mosaic's wrapper VRT points at that mask (`<SourceBand>mask,1</SourceBand>`), and the mosaic's ComplexSource uses `<UseMaskBand>true</UseMaskBand>`, so overlapping TIFFs never mix bands. Copies whose `<copy>.source.json` lacks `"mask": true` (made before masks) get one the next time they're used.
- **Alpha bands in the rule:** a band whose color interpretation is alpha is left out of the every-band rule, and alpha 0 is no data too (`_valid_mask`), because RGBA fills are often e.g. (255, 255, 255, 0), whose alpha isn't the fill value. Copies with an alpha band get an internal mask even without a no data value, so mosaics respect alpha. rio-tiler ignores the alpha band when there's a no data value, so the tile server reads it along with the drawn bands (`tile_style`'s `alpha`). An in-place COG with an alpha band but no internal mask is masked in a mosaic by its alpha band (its no data value is then not used). Copies whose record lacks `"alpha_rule": true` are checked the next time they're used, and those with an alpha band get the new mask and overviews.
- **Why not `NODATA_VALUES`:** mosaics used to give each wrapper `NODATA_VALUES` metadata (an all-bands mask) instead. That mask has no overviews, so every zoomed-out read of a mosaic went through every source's full resolution: 17 GB read for a 1/64 view of two 236 MB COGs, against 0.6 MB with internal masks (GDAL 3.10.3). In-place COGs with a no data value but no mask therefore use per-band `<NODATA>` in the mosaic, accepting that, where they overlap another TIFF, a pixel that is no data in only some bands shows the other TIFF's values in those bands.
- **Mosaic overviews:** the mosaic needs an `<OverviewList>` element, otherwise GDAL gives a multi-source VRT no overviews. With it, overview reads use each source's own overviews, as long as each source's mask has overviews too (see above).
- **Which sources are used in place:** COG sources (tiled, with overviews down to 1024 px or less) that are plain files or stored (uncompressed) zip members are used in place. Compressed zip members can only be read as one stream, so they get COG copies, converted straight from `/vsizip/`.
- **VRT paths for QGIS:** the gateway rewrites VRT `SourceFilename`s into `/vsicurl/` gateway URLs when it serves a `.vrt`, so QGIS's GDAL can follow them. Zip members become `/vsizip//vsicurl/<url-of-zip>/<member>`, with only the zip path URL-quoted.
- **Overview building** runs in a spawned process. rasterio holds the GIL, so a thread couldn't report progress. Progress comes from `/proc/<pid>/io` rchar. A read-ahead thread follows GDAL's file offset from `/proc/<pid>/fdinfo`, because netscratch reads are about 35 MB/s tile by tile against about 635 MB/s sequentially. The child redirects stdout and stderr to /dev/null; otherwise srun's "Abandoning IO" loses the job's result.
- **All jobs share one SSH channel:** the gateway starts every job of a task in the background in one shell script, because sshd's MaxSessions (10) would refuse one channel per job. Each output line is prefixed with the job's index; `RR_EXIT <status>` marks a job's end.
- **Ports:** the gateway is on 9100 and tiles on 9101. GeoLABEL uses 9000 and 9001, so the two can run side by side until GeoLABEL switches over.
- **Saved projects:** tile and file URLs carry the token and are rebuilt from layer properties when a project opens (and when the plugin loads with one open), so a project saved by someone else, or in an earlier session, still works.

## Testing
There's no automated test suite yet. The end-to-end check during development used:
- a Docker container with sshd and stand-in Slurm commands (`srun`, `sbatch --wrap`, `squeue`, `scancel`, `sinfo`) that run jobs as local processes;
- QGIS's Python, run headless with a stub `iface`, driving the plugin through login, copies, a mosaic, tiles, no data, project save and reopen, a tile server restart, and unload.

That setup would be a good basis for CI and for JOSS reviewers. The cluster-side tasks can also be tested directly in a `python:3.12-slim` container with `rasterio==1.4.4` (GDAL 3.10.3, as on the cluster).
