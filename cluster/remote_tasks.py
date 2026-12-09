"""
Runs one task (a function of a module next to this script, e.g. raster_operations.make_cog) on the cluster, inside a Slurm job.
Run: python remote_tasks.py <module> <task> <args.json>
Prints NDJSON: {"job_id", "compute_node"} first, {"progress", "total", "step"} lines while working, then {"result"} (a small result),
{"result_file": <path of the result's gzipped JSON>} (a large one) or {"error": ...}.
"""

# IMPORTS #
import gzip
import importlib
import inspect
import json
import os
import sys
import traceback

# GDAL's default cache is a share of the machine's RAM, which can exceed the job's memory limit: a quarter of the job's memory, at most 2 GB
memory_mb = int(os.environ.get('SLURM_MEM_PER_NODE') or os.environ.get('REMOTERASTER_MEMORY_MB') or 2048)
os.environ.setdefault('GDAL_CACHEMAX', str(max(256, min(2048, memory_mb // 4))))
# TIFFs are read without sidecar files (.ovr, .msk, .aux.xml), as the tile server reads them: e.g. the mosaic check doesn't count overviews only
# in a .ovr, which the tile server wouldn't use. Also saves listing big folders on network file systems
os.environ.setdefault('GDAL_DISABLE_READDIR_ON_OPEN', 'EMPTY_DIR')

INLINE_RESULT_BYTES = 64_000 # larger results go to a file (see main)

def emit(message):
    print(json.dumps(message), flush=True)

def main():
    module_name, task, args_path = sys.argv[1], sys.argv[2], sys.argv[3]

    if os.environ.get('SLURM_JOB_ID'): # logged by the plugin, and cancelled by the gateway on logout
        emit({'job_id': os.environ['SLURM_JOB_ID'], 'compute_node': os.environ.get('SLURMD_NODENAME')})

    with open(args_path) as f:
        args = json.load(f)

    try: # not needed once read; deleted now so it doesn't linger if the job or the gateway's connection is killed later (the gateway's rm -f is a backup)
        os.remove(args_path)
    except OSError:
        pass

    try:
        function = getattr(importlib.import_module(module_name), task) if not task.startswith('_') else None

        if not callable(function):
            raise ValueError(f'{module_name} has no task {task}')

        if 'progress' in inspect.signature(function).parameters:
            args['progress'] = lambda done, total, message: emit({'progress': done, 'total': total, 'step': message})

        result = function(**args)
        text = json.dumps(result)

        # Small results (e.g. a copy's path) are printed: a file written on a compute node can take seconds to appear on the login node,
        # which held up each job's result after the job had finished
        if len(text) <= INLINE_RESULT_BYTES:
            print(f'{{"result": {text}}}', flush=True)
            return

        # A large one (a preview is a few MB) is written to a file the gateway reads over SFTP, not printed: it can outlast srun's output relay,
        # which abandons it 60 s after the job ends and still exits 0. Gzipped, since SSH is slow: a preview's base64 text shrinks by about a quarter
        result_path = args_path[:-len('.json')] + '.result.json.gz'

        with gzip.open(result_path + '.tmp', 'wt', compresslevel=6) as f:
            f.write(text)

        os.replace(result_path + '.tmp', result_path)
        emit({'result_file': result_path})
    except Exception as e:
        emit({'error': f'{type(e).__name__}: {e}', 'traceback': traceback.format_exc()})
        sys.exit(1)

if __name__ == '__main__':
    main()
