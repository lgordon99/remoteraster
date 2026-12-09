"""
The plugin's side of the gateway (gateway/gateway.py, at 127.0.0.1:2000 or the next free port): requests, NDJSON streams, and running cluster tasks with progress.
"""

# IMPORTS #
from qgis.core import Qgis, QgsMessageLog
from qgis.PyQt.QtCore import QEventLoop, QObject, pyqtSignal
from urllib.parse import quote
import json
import os
import requests
import threading

from . import runtime

# GLOBAL #
# The ports are chosen when the gateway starts (runtime.start_gateway), so these are functions
def gateway_url():
    return runtime.hosted_url or f'http://{runtime.HOST}:{runtime.gateway_port}'

def gateway_headers():
    """Sent with every request to the gateway, which refuses requests without its token (see its RequestCheck)."""

    return {'X-RemoteRaster-Token': runtime.token}

def tile_server_url():
    return f'http://{runtime.HOST}:{runtime.tile_port}'

def file_url_prefix():
    """GDAL reads cluster files through the gateway: <prefix><token><path>."""

    return f'/vsicurl/{gateway_url()}/file/'

# CLASSES #
class NdjsonStream(QObject):
    """POSTs to a gateway endpoint on a background thread and emits each NDJSON line on the main thread, so QGIS stays responsive while it waits."""

    message = pyqtSignal(object)
    failed = pyqtSignal(str)
    finished = pyqtSignal() # after the last message or failure

    def __init__(self, endpoint, payload=None):
        super().__init__()

        self._url = gateway_url() + endpoint
        self._payload = payload or {}
        self._stopped = False

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def stop(self):
        """Stops relaying messages and closes the connection (when the next line arrives), e.g. a listing the file browser has moved on from."""

        self._stopped = True

    def _run(self):
        try:
            response = requests.post(self._url, json=self._payload, headers=gateway_headers(), stream=True, timeout=(10, None))

            for line in response.iter_lines():
                if self._stopped:
                    response.close()
                    return

                if line:
                    self.message.emit(json.loads(line.decode('utf-8')))
        except Exception as e:
            self.failed.emit(str(e) or type(e).__name__)
        finally:
            self.finished.emit()

class BackgroundCall(QObject):
    """Runs a blocking call on a background thread and emits its result on the main thread, without waiting for it (unlike the plugin's _in_thread)."""

    finished = pyqtSignal(object) # the call's result, or {'error'} if it raised

    def __init__(self, function, *args):
        super().__init__()

        self._function = function
        self._args = args

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        try:
            result = self._function(*self._args)
        except Exception as e:
            result = {'error': str(e) or type(e).__name__}

        self.finished.emit(result)

# FUNCTIONS #
def log(message, level=Qgis.Info):
    QgsMessageLog.logMessage(message, 'RemoteRaster', level=level)

def get(endpoint, timeout=60, **params):
    """GET from the gateway; returns its JSON, or {'error'} if it can't be reached."""

    try:
        return requests.get(gateway_url() + endpoint, params=params, headers=gateway_headers(), timeout=timeout).json()
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

def post(endpoint, payload=None, timeout=60):
    """POST to the gateway; returns its JSON, or {'error'} if it can't be reached."""

    try:
        return requests.post(gateway_url() + endpoint, json=payload or {}, headers=gateway_headers(), timeout=timeout).json()
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

def tile_style(token, path, bands='', timeout=120):
    """How the tile server draws a raster (see its /style), for its data layer; {'error'} if it can't be reached. The first time for a raster it
    reads the raster's coarsest overviews on the cluster (every TIFF's, for a mosaic), so it can take a while."""

    try:
        response = requests.get(f'{tile_server_url()}/style/{token}', params={'path': path, 'bands': bands}, timeout=timeout)
        response.raise_for_status()

        return response.json()
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

def save_backdrop(token, path, bands, file_path, timeout=300):
    """
    Saves the tile server's backdrop of a raster (see its /backdrop: the whole raster, small, drawn like its tiles; a GeoTIFF) to file_path.
    Returns {'file': file_path} or {'error'}. Written beside it first and then renamed, so a half-written file is never shown.
    """

    try:
        response = requests.get(f'{tile_server_url()}/backdrop/{token}', params={'path': path, 'bands': bands}, timeout=timeout)
        response.raise_for_status()
        os.makedirs(os.path.dirname(file_path), exist_ok=True)

        with open(f'{file_path}.part', 'wb') as file:
            file.write(response.content)

        os.replace(f'{file_path}.part', file_path)

        return {'file': file_path}
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

def status():
    """{'connected', 'username', 'host', 'workdir', 'runner', 'account', 'partition'}; {'connected': False} if the gateway isn't running."""

    try:
        return requests.get(gateway_url() + '/status', headers=gateway_headers(), timeout=2).json()
    except Exception:
        return {'connected': False}

def file_source(token, path):
    """A GDAL data source that reads a cluster file through the gateway."""

    return f'{file_url_prefix()}{token}{quote(path)}'

def gdal_source(token, path):
    """Like file_source, but also for a TIFF inside a zip (/vsizip//n/x.zip/a.tif), which GDAL reads through the zip's URL."""

    if not path.startswith('/vsizip/'):
        return file_source(token, path)

    inner = path[len('/vsizip/'):]
    end = inner.lower().index('.zip/') + len('.zip')

    return f'/vsizip/{file_source(token, inner[:end])}{inner[end:]}' # only the zip's path is part of the URL

def run_tasks(task, args_list, progress, summary=None, labels=None, cpus=1, memory='4G', time_limit='0-00:30', job_resources=None):
    """
    Runs a cluster task (a function of cluster/raster_operations.py) as one job per entry of args_list,
    all in parallel, and waits for them in a nested event loop, so QGIS keeps drawing while they run. Returns [{'result': ...} or {'error': ...}] in order.
    progress(done, total, message): with one job, its own messages; with several, a combined bar ("<summary>: 1 of 3 done"); total 0 means waiting.
    job_resources: each job's {'cpus', 'memory', 'job_name'} in place of cpus, memory and the task's name (e.g. 1 CPU, named extract, for a copy that
    is only extracted from a zip). Jobs of each size and name go to the gateway as a task of their own (a task's jobs share their resources); the others start once the first has prepared the cluster,
    so it isn't prepared twice at once, and choose their partitions at the same time as the first.
    """

    num_jobs = len(args_list)
    given_labels = bool(labels)
    labels = labels or [f'{task} {index + 1}' for index in range(num_jobs)]
    summary = summary or task.replace('_', ' ').capitalize()
    outcomes = [None] * num_jobs
    fractions = [0.0] * num_jobs # each job's progress, 0 to 1
    started = [False] * num_jobs # allocated by the scheduler: from then on the bar shows a percentage, not the busy bar of waiting
    last_step = {} # {'text'}: the one job's last progress message, kept when the scheduler reports something later
    where = {} # {'text'}: where the jobs run, from the gateway, e.g. " on the shared partition", or "" when they may start in any of several
    loop = QEventLoop()
    groups = {} # {(cpus, memory, job name): [the jobs' indexes]}, in the jobs' order

    for index in range(num_jobs):
        resources = (job_resources or [{}] * num_jobs)[index]
        groups.setdefault((resources.get('cpus', cpus), resources.get('memory', memory), resources.get('job_name', task)), []).append(index)

    streams = [(NdjsonStream('/task', {'task': task, 'args_list': [args_list[index] for index in indexes],
                                       'cpus': group_cpus, 'memory': group_memory, 'time': time_limit, 'job_name': job_name}), indexes)
               for (group_cpus, group_memory, job_name), indexes in groups.items()]
    running = {'streams': len(streams), 'rest_started': False}

    def show_jobs():
        num_finished = sum(outcome is not None for outcome in outcomes)

        if num_finished == 0 and not any(started):
            progress(0, 0, f'{summary}: waiting for {num_jobs} jobs{where.get("text", "")}...')
        else:
            progress(round(1000 * sum(fractions)), 1000 * num_jobs, f'{summary}: {num_finished} of {num_jobs} done')

    def described(step):
        """A message from the gateway or the scheduler (e.g. "Waiting for a job on ...") with what the job is for in front."""

        if step: # e.g. "Making preview: waiting for a job on ...", without the raster's name, which made the line long
            return f'{summary}: {step[:1].lower()}{step[1:]}'

        return f'{summary} ({labels[0]})' if num_jobs == 1 and given_labels else summary # alone, with one job, which raster it is for

    def start_rest():
        if not running['rest_started']:
            running['rest_started'] = True

            for stream, _ in streams[1:]:
                stream.start()

    def on_message(message, indexes):
        index = indexes[message['index']] if message.get('index') is not None else None # the stream's job number → the job's in args_list

        if message.get('prepared'): # the cluster is prepared: the other sizes' partitions can be chosen while this one's are
            start_rest()
            return

        if 'where' in message: # where the jobs will run
            log(f'{task}: waiting for {num_jobs} job{"s" if num_jobs > 1 else ""}{message["where"]}')
            where['text'] = message['where']

            if num_jobs > 1: # the gateway's own "Waiting for 3 jobs on ..." would be followed by the same in the combined bar's words
                show_jobs()
                return

        if index is None: # preparing the cluster, shared by the stream's jobs
            if 'error' in message: # none of them ran
                for job in indexes:
                    outcomes[job] = outcomes[job] or {'error': message['error']}

                stream_ended()
            elif 'done' in message:
                log(f'{task}: the gateway reported {len(indexes)} job{"s" if len(indexes) > 1 else ""} done')
                stream_ended()
            elif message.get('preparing'): # e.g. "uploading the scripts...": a busy bar, so the percentage is only ever the task's own
                progress(0, 0, described(message.get('step', task)))
            elif 'progress' in message:
                progress(message['progress'], message.get('total', 100), message.get('step', task))
            elif 'step' in message:
                progress(0, 0, described(message['step']))

            return

        if outcomes[index] is not None:
            return

        if 'job_id' in message:
            log(f'Job {message["job_id"]} ({task}, {labels[index]}) running on {message.get("compute_node")}')

        if 'job_id' in message or 'progress' in message or 'allocated' in message.get('step', '').lower(): # e.g. "Job 123 has been allocated resources"
            started[index] = True

        if 'result' in message:
            outcomes[index] = {'result': message['result']}
            fractions[index] = 1.0
        elif 'error' in message:
            if message.get('traceback'):
                log(message['traceback'], Qgis.Critical)

            outcomes[index] = {'error': message['error']}
            fractions[index] = 1.0
        elif 'progress' in message and message.get('total'):
            fractions[index] = message['progress'] / message['total']

        if num_jobs == 1: # one job: show its own messages
            if 'progress' in message and outcomes[index] is None: # the task's own messages say what it does
                last_step['text'] = message.get('step', task)
                progress(message['progress'], message.get('total', 100), last_step['text'])
            elif started[index] and outcomes[index] is None: # running: the percentage stays, and scheduler lines aren't shown
                progress(round(1000 * fractions[index]), 1000, last_step.get('text') or described(''))
            elif 'step' in message: # the scheduler's while waiting, e.g. "Job 123 queued and waiting for resources"
                progress(0, 0, described(message['step']))
        else:
            show_jobs()

    def stream_ended():
        start_rest() # e.g. the first ended before preparing the cluster: the others report why

        if all(outcome is not None for outcome in outcomes):
            loop.quit()

    def on_finished():
        running['streams'] -= 1
        start_rest()

        if running['streams'] <= 0:
            loop.quit()

    def on_failed(error, indexes):
        for job in indexes:
            outcomes[job] = outcomes[job] or {'error': f'Lost contact with the gateway: {error}'}

    for stream, indexes in streams:
        stream.message.connect(lambda message, indexes=indexes: on_message(message, indexes))
        stream.failed.connect(lambda error, indexes=indexes: on_failed(error, indexes))
        stream.finished.connect(on_finished)

    streams[0][0].start()
    loop.exec()
    log(f'{task}: ' + ', '.join(f'{labels[index]} {"no outcome" if outcome is None else "error" if "error" in outcome else "done"}' for index, outcome in enumerate(outcomes)))

    return [outcome or {'error': 'The task ended without a result'} for outcome in outcomes]
