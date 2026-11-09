"""
RemoteRaster's SSH gateway, run locally by the plugin: uvicorn gateway:app --host 127.0.0.1 --port 9100
Holds one SSH connection to the cluster and, through it:
- streams cluster files to QGIS's GDAL with HTTP range requests (/file), rewriting VRTs' source paths so their TIFFs stream the same way;
- lists folders and the TIFFs inside zip files (/ls, /zip_contents);
- runs tasks from the cluster/ scripts as jobs, in parallel, relaying their progress (/task);
- runs the display tile server as a job and forwards a local port to it, restarting it when it ends (/tile_server/...).
"""

# IMPORTS #
from collections import OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from fastapi import FastAPI, Request
from fastapi.responses import Response, StreamingResponse
from runners import choose_runner
from urllib.parse import quote
from xml.sax.saxutils import escape, unescape
import gzip
import hmac
import io
import json
import os
import paramiko
import posixpath
import queue
import re
import requests
import select
import shlex
import signal
import socket
import stat
import statistics
import subprocess
import sys
import threading
import time
import uuid
import zipfile

# GLOBAL #
app = FastAPI()
TOKEN = os.environ.get('RR_TOKEN', '') # shared secret that QGIS embeds in /file and tile URLs
TILE_PORT = int(os.environ.get('RR_TILE_PORT', '9101')) # local port forwarded to the tile server; part of the tile layer URLs
CLUSTER_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'cluster') # scripts uploaded to the cluster
CLUSTER_SCRIPTS = ['raster_operations.py', 'remote_tasks.py', 'tile_server.py', 'runtime.sh', 'setup_env.sh']
VENV_PYTHON = '"$HOME/.remoteraster_runtime/venv/bin/python"'
ANSWER_TIMEOUT = 300
RESULT_READERS = 3 # task results read at once, each with one of the SFTP pool's sessions (SFTPPool.MAX_CLIENTS), leaving one for file streaming
REQUEST_LOG_PATH = os.path.expanduser(os.path.join('~', '.remoteraster_runtime', 'gateway_requests.log')) # timing of each streamed read, for diagnosing slow reads
session = None # the RemoteSession
login = {} # {'username', 'host', 'workdir', 'awaiting_workdir', 'default_workdir'}
runner = None
sftp_pool = None
prepared = {} # {'session', 'files', 'where'}: the cluster was prepared on this session with these local files, so later tasks skip it
tile_job = {'id': None, 'last_error': None} # the running tile server job, restarted by the monitor if it ends; last_error: why the monitor's last restart failed
tile_lock = threading.Lock() # one tile server start at a time (the endpoint and the monitor)
task_jobs = set() # job IDs of running tasks, cancelled on logout
recent_reads = deque(maxlen=5000) # timings of streamed reads, summarized by /stats
reads_in_flight = 0
reads_lock = threading.Lock()

# CLASSES #
class RemoteSession:
    """One SSH connection: authentication (public key, keyboard-interactive such as two-factor codes, password), commands, uploads and port forwards."""

    def __init__(self, username, host, port=22):
        self.username = username
        self.host = host
        self.port = port
        self.transport = None
        self.events = queue.Queue()
        self.answers = queue.Queue()
        self.forward_servers = {} # local port -> listening socket

    # AUTHENTICATION #
    def start(self):
        threading.Thread(target=self._connect, daemon=True).start()

    def next_event(self):
        return self.events.get(timeout=ANSWER_TIMEOUT + 60)

    def respond(self, text):
        self.answers.put(text)

    def _ask(self, text, echo=False):
        self.events.put({'prompt': text, 'echo': echo})

        try:
            return self.answers.get(timeout=ANSWER_TIMEOUT)
        except queue.Empty:
            raise TimeoutError('Timed out waiting for a response')

    def _auth_publickey(self):
        try: # SSH agent
            for key in paramiko.Agent().get_keys():
                try:
                    self.transport.auth_publickey(self.username, key)

                    if self.transport.is_authenticated():
                        return
                except paramiko.AuthenticationException:
                    continue
        except Exception:
            pass

        for key_class, path in ((paramiko.Ed25519Key, '~/.ssh/id_ed25519'), (paramiko.RSAKey, '~/.ssh/id_rsa'), (paramiko.ECDSAKey, '~/.ssh/id_ecdsa')): # default key files
            path = os.path.expanduser(path)

            if not os.path.isfile(path):
                continue

            try:
                key = key_class.from_private_key_file(path)
            except paramiko.PasswordRequiredException:
                try:
                    key = key_class.from_private_key_file(path, password=self._ask(f'Passphrase for {path}:'))
                except Exception:
                    continue
            except Exception:
                continue

            try:
                self.transport.auth_publickey(self.username, key)

                if self.transport.is_authenticated():
                    return
            except paramiko.AuthenticationException:
                continue

    def _interactive_handler(self, title, instructions, prompt_list):
        header = '\n'.join(text.strip() for text in (title, instructions) if text and text.strip())

        return [self._ask((f'{header}\n{prompt}' if header and index == 0 else prompt).strip(), echo) for index, (prompt, echo) in enumerate(prompt_list)]

    def _connect(self):
        try:
            self.transport = paramiko.Transport((self.host, self.port))
            self.transport.set_keepalive(60)
            self.transport.auth_timeout = ANSWER_TIMEOUT
            self.transport.start_client(timeout=30)
            allowed = []

            try:
                self.transport.auth_none(self.username)
            except paramiko.BadAuthenticationType as e:
                allowed = list(e.allowed_types or [])
            except paramiko.AuthenticationException:
                pass

            # The same order as OpenSSH: public key → keyboard-interactive → password
            if not self.transport.is_authenticated() and 'publickey' in allowed:
                try:
                    self._auth_publickey()
                except Exception:
                    pass

            if not self.transport.is_authenticated() and 'keyboard-interactive' in allowed:
                try:
                    remaining = self.transport.auth_interactive(self.username, self._interactive_handler)

                    while not self.transport.is_authenticated() and 'keyboard-interactive' in remaining:
                        remaining = self.transport.auth_interactive(self.username, self._interactive_handler)
                except Exception:
                    pass

            if not self.transport.is_authenticated() and 'password' in allowed:
                self.transport.auth_password(self.username, self._ask('Password:'))

            if not self.transport.is_authenticated():
                raise paramiko.AuthenticationException(f'Authentication failed (the server allows: {allowed or "unknown"})')

            self.events.put({'ok': True})
        except Exception as e:
            self.close()
            self.events.put({'error': str(e) or type(e).__name__})

    def is_active(self):
        return self.transport is not None and self.transport.is_active() and self.transport.is_authenticated()

    # COMMANDS #
    def run(self, command):
        channel = self.transport.open_session()
        channel.exec_command(command)
        stdout = channel.makefile('rb').read().decode()
        stderr = channel.makefile_stderr('rb').read().decode()
        status = channel.recv_exit_status()
        channel.close()

        if status != 0:
            raise RuntimeError(f'{command!r} failed ({status}): {stderr.strip() or stdout.strip()}')

        return stdout

    def run_stream(self, command):
        """Runs `command` and yields its output (stdout and stderr combined) line by line as it arrives."""

        channel = self.transport.open_session()
        channel.set_combine_stderr(True)
        channel.exec_command(command)

        for line in channel.makefile('rb'):
            yield line.decode(errors='replace').rstrip('\r\n')

        status = channel.recv_exit_status()
        channel.close()

        if status != 0:
            raise RuntimeError(f'{command!r} exited with status {status}')

    def upload(self, local_path, remote_path):
        """Uploads a file unless the remote copy has the same size and modification time (copies get the local file's modification time)."""

        sftp = paramiko.SFTPClient.from_transport(self.transport)
        local_stat = os.stat(local_path)

        try:
            try:
                remote_stat = sftp.stat(remote_path)

                if remote_stat.st_size == local_stat.st_size and int(remote_stat.st_mtime) == int(local_stat.st_mtime):
                    return
            except FileNotFoundError:
                pass

            sftp.put(local_path, remote_path)
            sftp.utime(remote_path, (int(local_stat.st_atime), int(local_stat.st_mtime)))
        finally:
            sftp.close()

    def write_file(self, remote_path, data, mode=None):
        sftp = paramiko.SFTPClient.from_transport(self.transport)

        try:
            sftp.putfo(io.BytesIO(data), remote_path)

            if mode is not None:
                sftp.chmod(remote_path, mode)
        finally:
            sftp.close()

    # PORT FORWARDING #
    def forward(self, local_port, dest_host, dest_port):
        """Forwards connections to 127.0.0.1:local_port through the SSH connection to dest_host:dest_port, replacing any earlier forward of that local port."""

        old_server = self.forward_servers.pop(local_port, None)

        if old_server is not None:
            try:
                old_server.close()
            except OSError:
                pass

        free_local_port(local_port)
        server = socket.create_server(('127.0.0.1', local_port))
        self.forward_servers[local_port] = server

        def accept_loop():
            while True:
                try:
                    client, address = server.accept()
                except OSError:
                    return

                threading.Thread(target=self._pipe, args=(client, address, dest_host, dest_port), daemon=True).start()

        threading.Thread(target=accept_loop, daemon=True).start()

    def _pipe(self, client, address, dest_host, dest_port):
        try:
            channel = self.transport.open_channel('direct-tcpip', (dest_host, dest_port), address)
        except Exception:
            client.close()
            return

        with client, channel:
            while True:
                readable, _, _ = select.select([client, channel], [], [])

                if client in readable:
                    data = client.recv(65536)

                    if not data:
                        break

                    channel.sendall(data)

                if channel in readable:
                    data = channel.recv(65536)

                    if not data:
                        break

                    client.sendall(data)

    def close(self):
        for server in self.forward_servers.values():
            server.close()

        self.forward_servers.clear()

        if self.transport:
            self.transport.close()

class SFTPPool:
    """A few SFTP clients on the connection, each caching open file handles, so GDAL's parallel range requests don't queue on one channel."""

    MAX_CLIENTS = 4
    MAX_OPEN_FILES = 16

    def __init__(self, session):
        self.session = session
        self.idle = queue.Queue()
        self.num_clients = 0
        self.lock = threading.Lock()

    @contextmanager
    def client(self):
        client = None

        try:
            client = self.idle.get_nowait()
        except queue.Empty:
            with self.lock:
                if self.num_clients < self.MAX_CLIENTS:
                    self.num_clients += 1
                    client = {'sftp': paramiko.SFTPClient.from_transport(self.session.transport), 'files': OrderedDict()}

            if client is None:
                client = self.idle.get(timeout=60)

        try:
            yield client
        finally:
            self.idle.put(client)

    def open(self, client, path):
        files = client['files']

        if path in files:
            files.move_to_end(path)
            return files[path]

        try:
            handle = client['sftp'].open(path, 'rb')
        except FileNotFoundError:
            # A file just written on a compute node (e.g. a new COG copy) can still look missing here: the login node's network file system
            # caches "no such file" from an earlier check. Listing the folder makes it look again.
            client['sftp'].listdir(posixpath.dirname(path))
            handle = client['sftp'].open(path, 'rb')

        handle.prefetch_size = 0
        files[path] = (handle, handle.stat().st_size)

        while len(files) > self.MAX_OPEN_FILES:
            old_handle, _ = files.popitem(last=False)[1]
            old_handle.close()

        return files[path]

    def size(self, path):
        with self.client() as client:
            return self.open(client, path)[1]

    def forget_files(self):
        """Closes cached file handles (and their sizes) after a task may have changed files, e.g. written a no data value into a COG copy."""

        clients = []

        while True:
            try:
                clients.append(self.idle.get_nowait())
            except queue.Empty:
                break

        for client in clients:
            for handle, _ in client['files'].values():
                try:
                    handle.close()
                except Exception:
                    pass

            client['files'].clear()
            self.idle.put(client)

    def read(self, path, offset, length):
        """Reads bytes from a cluster file, logging how long it waited for a client and how long the read took."""

        global reads_in_flight

        requested = time.time()

        with reads_lock:
            reads_in_flight += 1
            in_flight = reads_in_flight

        try:
            with self.client() as client:
                started = time.time()
                handle, size = self.open(client, path)
                length = max(0, min(length, size - offset))
                data = b''.join(handle.readv([(offset, length)])) if length else b'' # readv pipelines the SFTP read requests
                finished = time.time()
        finally:
            with reads_lock:
                reads_in_flight -= 1

        log_read(path, offset, len(data), requested, started, finished, in_flight)

        return data

# FUNCTIONS #
def log_read(path, offset, num_bytes, requested, started, finished, in_flight):
    entry = {'time': requested, 'file': path.rsplit('/', 1)[-1], 'offset': offset, 'bytes': num_bytes,
             'wait_s': started - requested, 'read_s': finished - started, 'end': finished, 'in_flight': in_flight}
    recent_reads.append(entry)

    try:
        with open(REQUEST_LOG_PATH, 'a') as f:
            f.write(f"{time.strftime('%H:%M:%S', time.localtime(requested))}\t{entry['file']}\toffset={offset}\tbytes={num_bytes}\t"
                    f"wait={entry['wait_s']:.3f}s\tread={entry['read_s']:.3f}s\t{num_bytes / 1e6 / max(entry['read_s'], 1e-6):.1f} MB/s\tin_flight={in_flight}\n")
    except OSError:
        pass

def connected():
    return session is not None and session.is_active() and bool(login.get('workdir'))

def require_connection():
    if not connected():
        raise ConnectionError('Not connected to the cluster. Log in again.')

def get_sftp_pool():
    global sftp_pool

    if session is None or not session.is_active():
        raise ConnectionError('Not connected to the cluster')

    if sftp_pool is None or sftp_pool.session is not session:
        sftp_pool = SFTPPool(session)

    return sftp_pool

def script_dir():
    """Where the cluster scripts, task arguments, the tile server's output and its token live: a hidden folder in the working folder."""

    return f'{login["workdir"]}/.remoteraster'

def ndjson(message):
    return json.dumps(message) + '\n'

def free_local_port(port):
    """Stops whatever is listening on a local port (e.g. a forward left by a gateway that crashed)."""

    pids = set()

    if sys.platform == 'win32':
        try:
            out = subprocess.check_output(['netstat', '-ano', '-p', 'tcp'], text=True, stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)
        except (subprocess.CalledProcessError, FileNotFoundError):
            return

        for line in out.splitlines():
            parts = line.split()

            if len(parts) >= 5 and parts[0].upper() == 'TCP' and parts[3].upper() == 'LISTENING' and (parts[1].endswith(f':{port}') or parts[1].endswith(f']:{port}')):
                pids.add(parts[-1])

        for pid in pids:
            subprocess.run(['taskkill', '/PID', str(pid), '/F'], capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW)
    else:
        try:
            out = subprocess.check_output(['lsof', '-ti', f'tcp:{port}', '-sTCP:LISTEN'], text=True, stderr=subprocess.DEVNULL)
            pids.update(pid.strip() for pid in out.splitlines() if pid.strip())
        except (subprocess.CalledProcessError, FileNotFoundError):
            try: # Linux without lsof
                out = subprocess.check_output(['fuser', f'{port}/tcp'], text=True, stderr=subprocess.STDOUT)
                pids.update(pid for pid in out.replace(':', ' ').split() if pid.isdigit())
            except (subprocess.CalledProcessError, FileNotFoundError):
                return

        targets = [int(pid) for pid in pids if pid.isdigit() and int(pid) != os.getpid()]

        def alive(pid):
            try:
                os.kill(pid, 0)
                return True
            except ProcessLookupError:
                return False
            except PermissionError:
                return True

        for pid in targets:
            try:
                os.kill(pid, signal.SIGTERM)
            except ProcessLookupError:
                pass

        deadline = time.time() + 3

        while time.time() < deadline and any(alive(pid) for pid in targets):
            time.sleep(0.1)

        for pid in targets:
            if alive(pid):
                try:
                    os.kill(pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass

    time.sleep(0.3)

def vrt_for_gdal(content, vrt_path, base_url):
    """
    A VRT's source paths are cluster paths (or relative to the VRT), which QGIS's GDAL can't open. They are rewritten as URLs of /file,
    so each source streams like any other file: /n/x.tif → /vsicurl/<base_url>/n/x.tif, and
    /vsizip//n/x.zip/a.tif → /vsizip//vsicurl/<base_url>/n/x.zip/a.tif (GDAL reads the zip's member through the URL).
    """

    vrt_dir = posixpath.dirname(vrt_path)

    def rewrite(match):
        path = unescape(match.group(2))

        if match.group(1) == '1': # relative to the VRT
            path = posixpath.normpath(posixpath.join(vrt_dir, path))

        if path.startswith('/vsizip/'):
            inner = path[len('/vsizip/'):]
            end = re.search(r'\.zip/', inner, flags=re.IGNORECASE).end()
            url = f'/vsizip//vsicurl/{base_url}{quote(inner[:end - 1])}/{inner[end:]}' # only the zip's path is part of the URL
        else:
            url = f'/vsicurl/{base_url}{quote(path)}'

        return f'<SourceFilename relativeToVRT="0">{escape(url)}</SourceFilename>'

    return re.sub(r'<SourceFilename relativeToVRT="([01])">([^<]*)</SourceFilename>', rewrite, content.decode()).encode()

def prepare_environment(extra_modules=()):
    """
    Prepares the cluster for tasks and the tile server: uploads the scripts (and any extra task modules, local paths), builds the Python environment
    the first time, and lets the runner choose where jobs run. Yields progress messages; returns the runner's description (use with `yield from`).
    """

    global prepared

    directory = script_dir()
    uploads = [(os.path.join(CLUSTER_DIR, script), f'{directory}/{script}') for script in CLUSTER_SCRIPTS]
    uploads += [(path, f'{directory}/{os.path.basename(path)}') for path in extra_modules]
    # Checking the scripts costs several round trips per task; once per session is enough unless a local file changed (e.g. while editing the plugin)
    files = sorted((local_path, remote_path, os.stat(local_path).st_size, os.stat(local_path).st_mtime) for local_path, remote_path in uploads)

    if prepared.get('session') is session and prepared.get('files') == files:
        return prepared['where']

    prepared = {}
    total = len(uploads) + 3
    done = 0

    def preparing(step):
        return ndjson({'step': f'{step[:1].lower()}{step[1:]}...', 'progress': done, 'total': total, 'preparing': True}) # the plugin puts what it's for in front

    yield preparing('creating folders')
    session.run(f'mkdir -p {shlex.quote(directory)}')
    done += 1

    for local_path, remote_path in uploads:
        yield preparing(f'uploading {os.path.basename(local_path)}')
        session.upload(local_path, remote_path)
        done += 1

    yield preparing('setting up Python')

    for line in session.run_stream(f'cd {shlex.quote(directory)} && bash setup_env.sh'):
        if line.strip(): # first time only: downloads and package installs
            yield preparing(line.strip().rstrip('.'))

    done += 1
    yield preparing('selecting a partition')
    where = runner.prepare()
    done += 1
    prepared = {'session': session, 'files': files, 'where': where}

    return where

def job_output(file_name, num_lines=15):
    """The last lines a job wrote to its output file in the script folder (e.g. a Python traceback), for error messages."""

    output = session.run(f'tail -n {num_lines} {shlex.quote(f"{script_dir()}/{file_name}")} 2>/dev/null || true').strip()

    return output or f'({file_name} is empty)'

def cancel_jobs():
    """Cancels the tile server and any running tasks (and stops the monitor from restarting the tile server). Returns an error message, or None."""

    job_ids = [tile_job['id'], *task_jobs]
    tile_job.update(id=None, last_error=None)
    task_jobs.clear()

    if not any(job_ids) or runner is None or session is None or not session.is_active():
        return None

    try:
        runner.cancel(job_ids)
    except Exception:
        # Most likely no free channel (sshd allows about 10 per connection): closing the SFTP pool's channels frees some for scancel
        close_sftp_pool()

        try:
            runner.cancel(job_ids)
        except Exception as e:
            return f'Could not cancel jobs {", ".join(map(str, filter(None, job_ids)))}: {e or type(e).__name__}'

    return None

def close_sftp_pool():
    global sftp_pool

    pool, sftp_pool = sftp_pool, None

    while pool is not None:
        try:
            client = pool.idle.get_nowait()
        except queue.Empty:
            break

        try:
            client['sftp'].close()
        except Exception:
            pass

def close_session():
    global session, runner

    error = cancel_jobs()

    if session is not None:
        session.close()

    session = runner = None
    login.clear()

    return error

# LOGIN #
def coordinate_login():
    """Relays the next authentication event: a prompt for the user, an error, or (once authenticated) the working folder step."""

    event = session.next_event()

    if 'prompt' in event:
        yield ndjson({'prompt': event['prompt'], 'echo': event['echo']})
    elif 'error' in event:
        yield ndjson({'error': event['error']})
    else:
        yield from choose_workdir()

def choose_workdir():
    if login.get('workdir'):
        yield from finish_login()
        return

    login['default_workdir'] = session.run('pwd').strip().rstrip('/') + '/remoteraster'
    login['awaiting_workdir'] = True
    yield ndjson({'prompt': 'Remote working folder:',
                  'echo': True, 'default': login['default_workdir']})

def finish_login():
    global runner

    try:
        workdir = login['workdir']
        session.run(f'mkdir -p {shlex.quote(workdir)}/cogs {shlex.quote(workdir)}/mosaics')
        login['workdir'] = session.run(f'cd {shlex.quote(workdir)} && pwd -P').strip() # absolute, without symbolic links: copies are named by the paths they came from
        runner = choose_runner(session)
    except Exception as e:
        login['workdir'] = None
        yield ndjson({'error': str(e) or type(e).__name__})
        return

    yield ndjson({'connected': True, 'username': login['username'], 'host': login['host'], 'workdir': login['workdir'], 'runner': runner.name})

# ROUTES #
@app.get('/')
def root():
    return {'status': 'The RemoteRaster gateway is online'}

@app.on_event('shutdown')
def on_shutdown():
    close_session()

@app.post('/shutdown')
def shutdown():
    """
    Stops the gateway, as if interrupted (so the shutdown handler cancels the jobs and closes the connection). For a gateway left running by an earlier
    QGIS (e.g. one that crashed): it holds the port, but its token, made by that QGIS and never saved, is unknown to the new one.
    """

    threading.Timer(0.5, lambda: os.kill(os.getpid(), signal.SIGINT)).start() # after this response is sent

    return {'status': 'ok'}

@app.post('/login')
async def login_route(request: Request):
    """Logs in (streams NDJSON: prompts for passwords or codes, then {'connected'} or {'error'}). Reuses an active connection for the same user and host."""

    data = await request.json()

    def run():
        global session

        if session is not None and session.is_active() and session.username == data['username'] and login.get('host') == data['host']:
            login['workdir'] = (data.get('workdir') or '').strip() or login.get('workdir')
            yield from choose_workdir()
            return

        close_session()
        login.update(username=data['username'], host=data['host'], workdir=(data.get('workdir') or '').strip() or None, awaiting_workdir=False)
        host, _, port = data['host'].partition(':') # host or host:port
        session = RemoteSession(data['username'], host, int(port) if port.isdigit() else 22)
        session.start()
        yield from coordinate_login()

    return StreamingResponse(run(), media_type='application/x-ndjson')

@app.post('/respond')
async def respond(request: Request):
    """The user's answer to the last prompt (a password, a code, or the working folder)."""

    data = await request.json()

    def run():
        if login.get('awaiting_workdir'):
            login['awaiting_workdir'] = False
            login['workdir'] = (data.get('response') or '').strip() or login['default_workdir']
            yield from finish_login()
            return

        if session is None:
            yield ndjson({'error': 'No login in progress. Log in again.'})
            return

        try:
            session.respond(data['response'])
            yield from coordinate_login()
        except Exception as e:
            yield ndjson({'error': str(e) or type(e).__name__})

    return StreamingResponse(run(), media_type='application/x-ndjson')

@app.post('/logout')
def logout():
    """Cancels the jobs and closes the connection."""

    error = close_session()

    return {'status': 'ok', 'cancel_error': error} if error else {'status': 'ok'}

@app.get('/status')
def status():
    return {'connected': connected(), 'username': login.get('username'), 'host': login.get('host'), 'workdir': login.get('workdir'),
            'runner': runner.name if runner is not None else None}

@app.get('/stats')
def stats(seconds: float = 120):
    """Summary of streamed reads in the last `seconds`, to see where slow reads spend their time (open http://127.0.0.1:9100/stats)."""

    cutoff = time.time() - seconds
    reads = [entry for entry in list(recent_reads) if entry['time'] >= cutoff and entry['bytes']]

    if not reads:
        return {'reads': 0, 'note': f'No streamed reads in the last {seconds:.0f} s.'}

    span = max(entry['end'] for entry in reads) - min(entry['time'] for entry in reads)
    total_mb = sum(entry['bytes'] for entry in reads) / 1e6

    return {'reads': len(reads),
            'total_MB': round(total_mb, 2),
            'busy_span_s': round(span, 2),
            'overall_MB_per_s': round(total_mb / max(span, 1e-6), 2),
            'median_read_MB_per_s': round(statistics.median(entry['bytes'] / 1e6 / max(entry['read_s'], 1e-6) for entry in reads), 2),
            'median_read_size_KB': round(statistics.median(entry['bytes'] for entry in reads) / 1e3, 1),
            'median_wait_for_client_s': round(statistics.median(entry['wait_s'] for entry in reads), 3),
            'max_wait_for_client_s': round(max(entry['wait_s'] for entry in reads), 3),
            'max_reads_in_flight': max(entry['in_flight'] for entry in reads),
            'sftp_clients': SFTPPool.MAX_CLIENTS,
            'log_file': REQUEST_LOG_PATH}

@app.get('/ls')
def ls(path: str = ''):
    try:
        with get_sftp_pool().client() as client:
            sftp = client['sftp']
            abs_path = sftp.normalize(path or '.')
            entries = []

            for attr in sftp.listdir_attr(abs_path):
                mode = attr.st_mode

                if stat.S_ISLNK(mode): # resolve symbolic links so linked folders can be opened
                    try:
                        mode = sftp.stat(f'{abs_path.rstrip("/")}/{attr.filename}').st_mode
                    except OSError:
                        continue

                entries.append({'name': attr.filename, 'is_dir': stat.S_ISDIR(mode), 'size': attr.st_size})

        entries.sort(key=lambda entry: (not entry['is_dir'], entry['name'].lower()))

        return {'path': abs_path, 'entries': entries}
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

@app.api_route('/file/{token}/{path:path}', methods=['GET', 'HEAD'])
def file(token: str, path: str, request: Request):
    """Serves a cluster file with HTTP range support so GDAL can read it through /vsicurl/."""

    if not TOKEN or not hmac.compare_digest(token, TOKEN):
        return Response(status_code=403)

    path = '/' + path

    if path.endswith('/'): # GDAL probes directory listings; answer quickly instead of listing over SFTP
        return Response(status_code=404)

    try:
        pool = get_sftp_pool()
    except ConnectionError:
        return Response(status_code=503)

    try:
        size = pool.size(path)

        if path.lower().endswith('.vrt'): # a mosaic VRT or one of its wrappers: small XML files whose source paths are rewritten for QGIS's GDAL
            content = vrt_for_gdal(pool.read(path, 0, size), path, f'{request.url.scheme}://{request.url.netloc}/file/{token}')
            size = len(content)
            read = lambda offset, length: content[offset:offset + length]
        else:
            read = lambda offset, length: pool.read(path, offset, length)
    except OSError:
        return Response(status_code=404)

    headers = {'Accept-Ranges': 'bytes', 'Content-Type': 'application/octet-stream'}

    if request.method == 'HEAD':
        headers['Content-Length'] = str(size)
        return Response(headers=headers)

    range_header = request.headers.get('range', '')

    if range_header.startswith('bytes=') and ',' not in range_header:
        start_text, _, end_text = range_header[len('bytes='):].partition('-')

        if start_text:
            start = int(start_text)
            end = min(int(end_text), size - 1) if end_text else size - 1
        else: # suffix range: the last N bytes
            start = max(0, size - int(end_text))
            end = size - 1

        if start >= size or start > end:
            return Response(status_code=416, headers={'Content-Range': f'bytes */{size}'})

        headers['Content-Range'] = f'bytes {start}-{end}/{size}'

        return Response(content=read(start, end - start + 1), status_code=206, headers=headers)

    def whole_file(chunk_size=4 * 1024 * 1024):
        for offset in range(0, size, chunk_size):
            yield read(offset, chunk_size)

    headers['Content-Length'] = str(size)

    return StreamingResponse(whole_file(), headers=headers)

@app.post('/zip_contents')
async def zip_contents(request: Request):
    """
    Lists the TIFFs inside zip files on the cluster, from each zip's table of contents (a few KB at its end; nothing is extracted).
    Returns {'contents': {zip: [member, ...]}, 'errors': {zip: message}}.
    """

    data = await request.json()
    contents, errors = {}, {}

    try:
        with get_sftp_pool().client() as client:
            for zip_path in data['zip_paths']:
                try:
                    with client['sftp'].open(zip_path, 'rb') as handle, zipfile.ZipFile(handle) as archive:
                        members = sorted(member.filename for member in archive.infolist() if not member.is_dir() and member.filename.lower().endswith(('.tif', '.tiff'))
                                         and not any(part.startswith('.') or part == '__MACOSX' for part in member.filename.split('/')))
                except Exception as e:
                    errors[zip_path] = f'could not read it as a zip file: {e}'
                    continue

                if members:
                    contents[zip_path] = members
                else:
                    errors[zip_path] = 'it contains no TIFFs'
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

    return {'contents': contents, 'errors': errors}

@app.post('/current_copies')
async def current_copies(request: Request):
    """
    Which COG copies exist and are current, so they are reused without a job: the copy and its <copy>.source.json exist, its original has the same
    size and modification time as when it was copied, its no data value is the requested one (if any), it has the internal mask of its value,
    and its bands' color interpretations were copied from the original.
    Takes {'items': [{'source', 'copy', 'nodata'}]}; returns {'current': [copy, ...]}.
    """

    data = await request.json()
    current = []

    try:
        with get_sftp_pool().client() as client:
            sftp = client['sftp']

            for item in data['items']:
                try:
                    sftp.stat(item['copy'])

                    with sftp.open(item['copy'] + '.source.json', 'rb') as handle:
                        record = json.loads(handle.read())

                    source = item['source']
                    source_file = source[len('/vsizip/'):].split('.zip/')[0] + '.zip' if source.startswith('/vsizip/') else source
                    source_stat = sftp.stat(source_file)
                except (OSError, ValueError):
                    continue

                if (record.get('source') == item['source'] and record.get('size') == source_stat.st_size and record.get('mtime') == int(source_stat.st_mtime)
                        and (item.get('nodata') is None or record.get('nodata') == item['nodata'])
                        and (record.get('nodata') is None or record.get('mask')) # made before copies had no data masks: a job adds one
                        and record.get('colorinterp') # made before copies kept their color interpretations (e.g. alpha): a job copies them
                        and record.get('alpha_rule')): # made before masks followed the alpha band: a job checks for one and rewrites the mask
                    current.append(item['copy'])
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

    return {'current': current}

@app.get('/exists')
def exists(path: str):
    try:
        with get_sftp_pool().client() as client:
            client['sftp'].stat(path)
            return {'exists': True}
    except OSError:
        return {'exists': False}
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

@app.post('/task')
async def task(request: Request):
    """
    Runs a task (a function of a module in cluster/, or of an extra module uploaded from module_path) as one job per entry of args_list, all in parallel.
    Takes {'task', 'args_list', 'module' (default raster_operations), 'module_path', 'cpus', 'memory', 'time'}.
    Relays NDJSON: preparation messages, then each job's messages tagged with its 'index' (ending in its 'result' or 'error'), then {'done': true}.
    """

    data = await request.json()
    args_list = data['args_list']
    module = data.get('module') or 'raster_operations'

    def job_script(args_paths):
        """
        One shell command that starts every job in the background and waits for them all, so all the jobs share one SSH channel
        (an SSH server allows only about 10 per connection; one per job would refuse the rest). Each output line is prefixed with the job's
        index and a tab; after a job ends, '<index>\\tRR_EXIT <status>' gives its exit status.
        """

        command = runner.task_command(f'{VENV_PYTHON} -u remote_tasks.py {shlex.quote(module)} {shlex.quote(data["task"])}', data.get('cpus', 1),
                                      data.get('memory', '4G'), data.get('time', '0-00:30'), f'remoteraster_{data["task"]}')
        jobs = [f'( {command} {shlex.quote(args_path)} 2>&1; status=$?; rm -f {shlex.quote(args_path)}; echo "RR_EXIT $status" ) | sed -u "s/^/{index}\t/" &'
                for index, args_path in enumerate(args_paths)]

        return f'cd {shlex.quote(script_dir())} || exit 1\n' + '\n'.join(jobs) + '\nwait\n'

    def read_result_file(path):
        # Through the pool's open SFTP sessions: a new one for each result cost 7-14 s whatever the result's size (starting the SFTP server on the
        # login node), which held up each preview long after its job ended
        started = time.time()

        with get_sftp_pool().client() as client:
            sftp = client['sftp']
            got_client = time.time()

            for attempt in range(10): # written on a compute node; a shared file system can take a moment to show it on the login node
                try:
                    f = sftp.open(path, 'rb')
                    break
                except FileNotFoundError:
                    if attempt == 9:
                        raise

                    sftp.listdir(posixpath.dirname(path)) # refreshes a cached "no such file" (see SFTPPool.open)
                    time.sleep(1)

            with f:
                f.prefetch() # pipelines the reads; one request at a time would be slow for a several-MB result
                content = f.read()

            result = json.loads(gzip.decompress(content) if path.endswith('.gz') else content)
            sftp.remove(path)

        print(f'{time.strftime("%H:%M:%S")} read {posixpath.basename(path)}: {len(content) / 1e6:.2f} MB in {time.time() - started:.1f} s '
              f'({got_client - started:.1f} s waiting for an SFTP session), {attempt + 1} attempt{"s" if attempt else ""} to open', flush=True) # in gateway.log

        return result

    def run():
        job_ids = {}

        try:
            require_connection()
            where = yield from prepare_environment([data['module_path']] if data.get('module_path') else [])
            args_paths = [f'{script_dir()}/task_{uuid.uuid4().hex}.json' for _ in args_list]
            sftp = paramiko.SFTPClient.from_transport(session.transport)

            try:
                for args, args_path in zip(args_list, args_paths):
                    sftp.putfo(io.BytesIO(json.dumps(args).encode()), args_path)
            finally:
                sftp.close()

            jobs = 'a job' if len(args_list) == 1 else f'{len(args_list)} jobs'
            yield ndjson({'step': f'Waiting for {jobs} on {where}...', 'where': where})
            finished = [False] * len(args_list)
            output = [deque(maxlen=10) for _ in args_list] # each job's last lines that aren't messages (e.g. Slurm's "oom_kill event"), for errors

            # Results are read in other threads, a few at once, so each job counts as done when its result is ready, not when the ones before
            # it have been downloaded: one at a time, a few-MB preview each over a slow link, the bar lagged far behind the jobs.
            events = queue.Queue() # ('line', text), ('read', index, message) or ('end', error or None)
            readers = ThreadPoolExecutor(max_workers=RESULT_READERS)
            num_reading = 0

            def follow_jobs():
                try:
                    for line in session.run_stream(job_script(args_paths)):
                        events.put(('line', line))

                    events.put(('end', None))
                except Exception as e:
                    events.put(('end', e))

            def read_result(index, message, result_path):
                try:
                    message = {**message, 'result': read_result_file(result_path)}
                except Exception as e:
                    message = {**message, 'error': f'The job finished, but its result {result_path} could not be read: {e}'}

                events.put(('read', index, message))

            threading.Thread(target=follow_jobs, daemon=True).start()
            stream_error = None
            stream_ended = False

            while not stream_ended or num_reading:
                event = events.get()

                if event[0] == 'end':
                    stream_ended, stream_error = True, event[1]
                    continue

                if event[0] == 'read':
                    num_reading -= 1
                    yield ndjson({**event[2], 'index': event[1]})
                    continue

                index_text, _, line = event[1].partition('\t')

                if not index_text.isdigit() or int(index_text) >= len(args_list):
                    continue

                index = int(index_text)

                if line.startswith('RR_EXIT '):
                    task_jobs.discard(job_ids.pop(index, None))

                    if not finished[index]: # ended without a result or error message, e.g. killed for using too much memory or time
                        finished[index] = True
                        prepared.clear() # or its script or environment is gone from the cluster, so the next task checks again
                        details = '\n'.join(output[index])
                        yield ndjson({'index': index, 'error': f'The job ended without a result (exit status {line.split()[-1]})' + (f':\n{details}' if details else '')})

                    continue

                try:
                    message = json.loads(line)
                except ValueError:
                    text = line.strip()

                    if text: # scheduler status lines, e.g. "srun: job 123 queued and waiting for resources"
                        output[index].append(text)
                        step = text.removeprefix('srun: ')
                        yield ndjson({'index': index, 'step': step[:1].upper() + step[1:] if step else step})

                    continue

                if 'result_file' in message: # the job wrote its result to a file, which may be large; relayed as if it had been printed
                    finished[index] = True
                    num_reading += 1
                    readers.submit(read_result, index, message, message.pop('result_file'))
                    continue

                if 'job_id' in message: # cancelled on logout
                    job_ids[index] = message['job_id']
                    task_jobs.add(message['job_id'])

                if 'result' in message or 'error' in message:
                    finished[index] = True

                yield ndjson({**message, 'index': index})

            readers.shutdown(wait=False)

            if stream_error is not None:
                raise stream_error

            for index in range(len(args_list)): # the connection ended before a job reported
                if not finished[index]:
                    yield ndjson({'index': index, 'error': 'The job ended without a result'})

            yield ndjson({'done': True})
        except Exception as e: # before the jobs started, so it applies to all of them
            yield ndjson({'error': str(e) or type(e).__name__})
        finally:
            task_jobs.difference_update(job_ids.values())

            if sftp_pool is not None: # the jobs may have changed files that are open for streaming
                sftp_pool.forget_files()

    return StreamingResponse(run(), media_type='application/x-ndjson')

# TILE SERVER #
def tile_server_answers():
    try:
        return requests.get(f'http://127.0.0.1:{TILE_PORT}/health', timeout=5).ok
    except Exception:
        return False

def connect_tile_server(job_id):
    """Waits for the tile server to report where it listens, forwards 127.0.0.1:TILE_PORT to it, and waits until it responds. Yields progress."""

    output_path = shlex.quote(f'{script_dir()}/tile_server.out')
    waited = 0

    while True:
        first_line = session.run(f'head -n 1 {output_path} 2>/dev/null || true').strip() # "hostname port"

        if len(first_line.split()) == 2:
            break

        if not runner.job_state(job_id):
            raise RuntimeError(f'The tile server job {job_id} ended before starting. Its output:\n{job_output("tile_server.out")}')

        if waited % 10 == 0:
            yield ndjson({'step': f'Waiting for tile server job {job_id} to start...'})

        time.sleep(2)
        waited += 2

    host, port = first_line.split()
    yield ndjson({'step': f'Connecting to the tile server on {host}...'})
    session.forward(TILE_PORT, host, int(port))

    for _ in range(60):
        if tile_server_answers():
            break

        time.sleep(1)
    else:
        raise RuntimeError(f'The tile server on {host} did not respond. Its output:\n{job_output("tile_server.out")}')

    tile_job['last_error'] = None
    yield ndjson({'tile_server': True, 'job_id': job_id, 'host': host})

def ensure_tile_server():
    """Connects to the tile server job if one is queued or running (e.g. after logging in again), otherwise starts one. Yields progress."""

    if tile_job['id'] and runner.job_state(tile_job['id']):
        if tile_server_answers(): # already connected: re-opening the tunnel would interrupt tile requests in progress
            yield ndjson({'tile_server': True, 'job_id': tile_job['id']})
        else:
            yield from connect_tile_server(tile_job['id'])

        return

    yield from prepare_environment()
    session.write_file(f'{script_dir()}/.tile_token', TOKEN.encode(), mode=0o600) # tile_server.py only serves requests carrying this secret
    job_id = runner.submit_tile_server(script_dir(), f'exec {VENV_PYTHON} -u tile_server.py')
    tile_job['id'] = job_id
    yield ndjson({'step': f'Waiting for tile server job {job_id} to start...', 'job_id': job_id})
    yield from connect_tile_server(job_id)

def tile_monitor():
    """Restarts the tile server when its job ends (e.g. at its time limit), keeping the same local port so tile layers keep working."""

    while True:
        time.sleep(60)

        if not tile_job['id'] or not connected():
            continue

        try:
            if runner.job_state(tile_job['id']) or not tile_lock.acquire(blocking=False):
                continue
        except Exception:
            continue

        try:
            for _ in ensure_tile_server():
                pass
        except Exception as e: # shown by the plugin (through /tile_server/status)
            tile_job['last_error'] = str(e) or type(e).__name__
        finally:
            tile_lock.release()

threading.Thread(target=tile_monitor, daemon=True).start()

@app.post('/tile_server/start')
def tile_server_start():
    """Makes sure the display tile server is running and reachable at 127.0.0.1:TILE_PORT. Streams NDJSON progress, ending in {'tile_server': true} or {'error'}."""

    def run():
        with tile_lock:
            try:
                require_connection()
                yield from ensure_tile_server()
            except Exception as e:
                yield ndjson({'error': str(e) or type(e).__name__})

    return StreamingResponse(run(), media_type='application/x-ndjson')

@app.post('/tile_server/status')
def tile_server_status():
    """The tile server job's state and time left, for the plugin's status line."""

    if not tile_job['id'] or not connected():
        return {'running': False}

    try:
        job_status = runner.job_status(tile_job['id'])
    except Exception as e:
        return {'running': False, 'error': str(e)}

    return {**job_status, 'job_id': tile_job['id'], 'restart_error': tile_job['last_error']}
