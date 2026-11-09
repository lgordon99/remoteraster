"""
The plugin's side of the gateway (gateway/gateway.py, at 127.0.0.1:9100): requests, NDJSON streams, and running cluster tasks with progress.
"""

# IMPORTS #
from qgis.core import Qgis, QgsMessageLog
from qgis.PyQt.QtCore import QEventLoop, QObject, pyqtSignal
from urllib.parse import quote, unquote
import json
import requests
import threading

from .runtime import GATEWAY_PORT, HOST, TILE_PORT

# GLOBAL #
GATEWAY_URL = f'http://{HOST}:{GATEWAY_PORT}'
TILE_SERVER_URL = f'http://{HOST}:{TILE_PORT}'
FILE_URL_PREFIX = f'/vsicurl/{GATEWAY_URL}/file/' # GDAL reads cluster files through the gateway: <prefix><token><path>

# CLASSES #
class NdjsonStream(QObject):
    """POSTs to a gateway endpoint on a background thread and emits each NDJSON line on the main thread, so QGIS stays responsive while it waits."""

    message = pyqtSignal(object)
    failed = pyqtSignal(str)
    finished = pyqtSignal() # after the last message or failure

    def __init__(self, endpoint, payload=None):
        super().__init__()

        self._url = GATEWAY_URL + endpoint
        self._payload = payload or {}

    def start(self):
        threading.Thread(target=self._run, daemon=True).start()

    def _run(self):
        try:
            response = requests.post(self._url, json=self._payload, stream=True, timeout=(10, None))

            for line in response.iter_lines():
                if line:
                    self.message.emit(json.loads(line.decode('utf-8')))
        except Exception as e:
            self.failed.emit(str(e) or type(e).__name__)
        finally:
            self.finished.emit()

# FUNCTIONS #
def log(message, level=Qgis.Info):
    QgsMessageLog.logMessage(message, 'RemoteRaster', level=level)

def get(endpoint, timeout=60, **params):
    """GET from the gateway; returns its JSON, or {'error'} if it can't be reached."""

    try:
        return requests.get(GATEWAY_URL + endpoint, params=params, timeout=timeout).json()
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

def post(endpoint, payload=None, timeout=60):
    """POST to the gateway; returns its JSON, or {'error'} if it can't be reached."""

    try:
        return requests.post(GATEWAY_URL + endpoint, json=payload or {}, timeout=timeout).json()
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

def status():
    """{'connected', 'username', 'host', 'workdir', 'runner'}; {'connected': False} if the gateway isn't running."""

    try:
        return requests.get(GATEWAY_URL + '/status', timeout=2).json()
    except Exception:
        return {'connected': False}

def file_source(token, path):
    """A GDAL data source that reads a cluster file through the gateway."""

    return f'{FILE_URL_PREFIX}{token}{quote(path)}'

def gdal_source(token, path):
    """Like file_source, but also for a TIFF inside a zip (/vsizip//n/x.zip/a.tif), which GDAL reads through the zip's URL."""

    if not path.startswith('/vsizip/'):
        return file_source(token, path)

    inner = path[len('/vsizip/'):]
    end = inner.lower().index('.zip/') + len('.zip')

    return f'/vsizip/{file_source(token, inner[:end])}{inner[end:]}' # only the zip's path is part of the URL

def path_from_source(source):
    """The cluster path of a data source made by file_source (None for other sources)."""

    if not source.startswith(FILE_URL_PREFIX):
        return None

    _, _, path = source[len(FILE_URL_PREFIX):].partition('/')

    return unquote('/' + path)

def run_tasks(task, args_list, progress, summary=None, labels=None, cpus=1, memory='4G', time_limit='0-00:30', module=None, module_path=None):
    """
    Runs a cluster task (a function of cluster/raster_operations.py, or of `module`, uploaded from module_path) as one job per entry of args_list,
    all in parallel, and waits for them in a nested event loop, so QGIS keeps drawing while they run. Returns [{'result': ...} or {'error': ...}] in order.
    progress(done, total, message): with one job, its own messages; with several, a combined bar ("<summary>: 1 of 3 done"); total 0 means waiting.
    """

    num_jobs = len(args_list)
    given_labels = bool(labels)
    labels = labels or [f'{task} {index + 1}' for index in range(num_jobs)]
    summary = summary or task.replace('_', ' ').capitalize()
    outcomes = [None] * num_jobs
    fractions = [0.0] * num_jobs # each job's progress, 0 to 1
    started = [False] * num_jobs # allocated by the scheduler: from then on the bar shows a percentage, not the busy bar of waiting
    last_step = {} # {'text'}: the one job's last progress message, kept when the scheduler reports something later
    where = {} # {'text'}: where the jobs run (e.g. a partition), from the gateway
    loop = QEventLoop()
    stream = NdjsonStream('/task', {'task': task, 'args_list': args_list, 'module': module, 'module_path': module_path,
                                    'cpus': cpus, 'memory': memory, 'time': time_limit})

    def show_jobs():
        num_finished = sum(outcome is not None for outcome in outcomes)

        if num_finished == 0 and not any(started):
            progress(0, 0, f'{summary}: waiting for {num_jobs} jobs' + (f' on {where["text"]}...' if where else '...'))
        else:
            progress(round(1000 * sum(fractions)), 1000 * num_jobs, f'{summary}: {num_finished} of {num_jobs} done')

    def described(step):
        """A message from the gateway or the scheduler (e.g. "Waiting for a job on ...") with what the job is for in front."""

        subject = f'{summary} ({labels[0]})' if num_jobs == 1 and given_labels else summary # with one job, which raster it is for
        return f'{subject}: {step[:1].lower()}{step[1:]}' if step else subject

    def on_message(message):
        index = message.get('index')

        if 'where' in message:
            log(f'{task} runs on {message["where"]}')
            where['text'] = message['where']

            if num_jobs > 1: # the gateway's own "Waiting for 3 jobs on ..." would be followed by the same in the combined bar's words
                show_jobs()
                return

        if index is None: # preparing the cluster, shared by all the jobs
            if 'error' in message: # nothing ran
                for job in range(num_jobs):
                    outcomes[job] = outcomes[job] or {'error': message['error']}

                loop.quit()
            elif 'done' in message:
                log(f'{task}: the gateway reported all jobs done')
                loop.quit()
            elif 'progress' in message: # e.g. "uploading raster_operations.py...", while the cluster is prepared
                progress(message['progress'], message.get('total', 100), described(message.get('step', task)) if message.get('preparing') else message.get('step', task))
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
                progress(round(1000 * fractions[index]), 1000, last_step.get('text') or described('starting...'))
            elif 'step' in message: # the scheduler's while waiting, e.g. "Job 123 queued and waiting for resources"
                progress(0, 0, described(message['step']))
        else:
            show_jobs()

    def on_failed(error):
        for job in range(num_jobs):
            outcomes[job] = outcomes[job] or {'error': f'Lost contact with the gateway: {error}'}

    stream.message.connect(on_message)
    stream.failed.connect(on_failed)
    stream.finished.connect(loop.quit)
    stream.start()
    loop.exec()
    log(f'{task}: ' + ', '.join(f'{labels[index]} {"no outcome" if outcome is None else "error" if "error" in outcome else "done"}' for index, outcome in enumerate(outcomes)))

    return [outcome or {'error': 'The task ended without a result'} for outcome in outcomes]
