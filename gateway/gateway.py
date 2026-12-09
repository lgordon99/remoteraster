"""
RemoteRaster's SSH gateway, run locally by the plugin: uvicorn gateway:app --host 127.0.0.1 --port 2000 (or the next free port, runtime.py)
Holds one SSH connection to the cluster and, through it:
- streams cluster files to QGIS's GDAL with HTTP range requests (/file), rewriting VRTs' source paths so their TIFFs stream the same way;
- lists folders (/ls_stream) and the TIFFs inside zip files (/zip_contents);
- runs tasks from the cluster/ scripts as jobs, in parallel, relaying their progress (/task);
- runs the display tile server as a job, for the hours the user chooses, and forwards a local port to it (/tile_server/...).
Another plugin's gateway can also host it (e.g. GeoLABEL's): it mounts this app and lends it its SSH connection (host, borrow, release), so the
user logs in once. RemoteRaster then doesn't log in or out of the cluster itself; see "HOSTED" below.
"""

# IMPORTS #
from collections import OrderedDict, deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, contextmanager
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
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
import tarfile
import threading
import time
import uuid
import zipfile

# GLOBAL #
# FastAPI's built-in OpenTelemetry telemetry (FastAPI 0.150 on) is off: nothing here uses it, and with OpenTelemetry 1.46, which made get_logger's
# arguments keyword-only, it failed every request with a TypeError
app = FastAPI(telemetry={'tracing': False, 'metrics': False, 'logs': False})

class RequestCheck:
    """
    Refuses requests that don't come from this computer's RemoteRaster: any program here can reach 127.0.0.1, including a web page in a browser,
    which can send a POST there without asking first (labeled as plain text, its JSON is read all the same), so without this check any site
    visited could start tasks on the cluster as the user. So every request carries the token (TOKEN_HEADER; /file in its URL, since GDAL builds
    those requests), except / (another QGIS asks whether this gateway is in use) and /shutdown (it checks for itself). And the Host header must be
    this computer: a site's name made to point at 127.0.0.1 (DNS rebinding) would let the page read the answers too.
    """

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope['type'] == 'http' and (refusal := self.refusal(scope)):
            await JSONResponse({'error': refusal}, status_code=403)(scope, receive, send)
            return

        await self.app(scope, receive, send)

    @staticmethod
    def refusal(scope):
        headers = {name.decode('latin-1').lower(): value.decode('latin-1') for name, value in scope['headers']}
        host = headers.get('host', '').rsplit(':', 1)[0]

        if host not in ('127.0.0.1', 'localhost'):
            return 'Not a request from this computer'

        path = scope['path'][len(scope.get('root_path', '')):] if scope['path'].startswith(scope.get('root_path', '')) else scope['path'] # under GeoLABEL's mount

        if path in ('/', '/shutdown') or path.startswith('/file/'):
            return None

        if not TOKEN or not hmac.compare_digest(headers.get(TOKEN_HEADER.lower(), ''), TOKEN):
            return 'Missing or wrong token'

        return None

app.add_middleware(RequestCheck)
LISTING_BATCH = 200 # entries per /ls_stream message
LISTING_BATCH_SECONDS = 0.3 # or fewer, so a slow folder's first entries show soon
TOKEN = os.environ.get('REMOTERASTER_TOKEN', '') # shared secret that QGIS embeds in /file and tile URLs, and sends with every other request (TOKEN_HEADER)
TOKEN_HEADER = 'X-RemoteRaster-Token'
TILE_PORT = int(os.environ.get('REMOTERASTER_TILE_PORT', '3000')) # local port forwarded to the tile server, chosen by the plugin (runtime.py); part of the tile layer URLs
CLUSTER_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), 'cluster') # scripts uploaded to the cluster
CLUSTER_SCRIPTS = ['raster_operations.py', 'remote_tasks.py', 'tile_server.py', 'runtime.sh', 'setup_env.sh']
VENV_PYTHON = '"$HOME/.remoteraster_runtime/remoteraster_venv/bin/python"'
ANSWER_TIMEOUT = 300
MAX_SHELLS = 2 # command shells kept open on the connection (see CommandShell); sshd allows 10 session channels on one, and the SFTP pool uses 4
SHELL_START_TIMEOUT = 60 # seconds for a command shell's startup files to run; longer, and commands go back to a channel each
RESULT_READERS = 3 # task results read at once, each with one of the SFTP pool's sessions (SFTPPool.MAX_CLIENTS), leaving one for file streaming
REQUEST_LOG_PATH = os.path.expanduser(os.path.join('~', '.remoteraster_runtime', 'gateway_requests.log')) # timing of each streamed read, for diagnosing slow reads
session = None # the RemoteSession
login = {} # {'username', 'host', 'workdir', 'awaiting_workdir', 'default_workdir', 'account' (Slurm account, or None for the user's default),
           #  'partition' (the user's Slurm partition for every job, or None to choose)}
runner = None
sftp_pool = None
prepared = {} # {'session', 'files', 'where'}: the cluster was prepared on this session with these local files, so later tasks skip it
tile_job = {'id': None, 'hours': 1} # the tile server job; it isn't restarted when it ends: the user starts the next one, choosing its hours in the plugin
tile_lock = threading.Lock() # one tile server start at a time
prepare_lock = threading.Lock() # one preparation of the cluster at a time (e.g. the warm-up after login, and a task)
preparation_step = None # (step, done) of the preparation under way, shown to tasks waiting for it
task_jobs = set() # job IDs of running tasks, cancelled on logout
recent_reads = deque(maxlen=5000) # timings of streamed reads, summarized by /stats
reads_in_flight = 0
reads_lock = threading.Lock()
listing_generation = [0] # bumped by each /ls_stream, so a listing whose browser has moved on stops reading (and frees its SFTP client)

# CLASSES #
class RemoteSession:
    """One SSH connection: authentication (public key, keyboard-interactive such as two-factor codes, password) and commands. TileForward opens its tile channels."""

    def __init__(self, username, host, port=22):
        self.username = username
        self.host = host
        self.port = port
        self.transport = None
        self.events = queue.Queue()
        self.answers = queue.Queue()
        self.closed = False # closed (e.g. Disconnect during the login): the login thread stops at its next step
        self.borrowed = False # the host's connection (see borrow): closing this session leaves the connection open
        self.idle_shells = queue.Queue() # CommandShells not running a command
        self.num_shells = 0
        self.shells_failed = False # a shell couldn't be started: commands use a channel each
        self.shell_lock = threading.Lock()

    # AUTHENTICATION #
    def start(self):
        threading.Thread(target=self._connect, daemon=True).start()

    def next_event(self):
        return self.events.get(timeout=ANSWER_TIMEOUT + 60)

    def respond(self, text):
        self.answers.put(text)

    def _ask(self, text, echo=False):
        if self.closed:
            raise ConnectionAbortedError('Logged out')

        self.events.put({'prompt': text, 'echo': echo})

        try:
            answer = self.answers.get(timeout=ANSWER_TIMEOUT)
        except queue.Empty:
            raise TimeoutError('Timed out waiting for a response')

        if answer is None or self.closed: # closed (Disconnect) while waiting for the user
            raise ConnectionAbortedError('Logged out')

        return answer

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
            # Nagle's algorithm off: otherwise each small message (a tile request, or a window adjust while tiles come down) after the first of a
            # burst waits for the one before it to be acknowledged, a round trip to the cluster (about 120 ms from the author's network)
            sock = socket.create_connection((self.host, self.port), timeout=30)
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self.transport = paramiko.Transport(sock)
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

            if self.closed: # Disconnect was clicked meanwhile; close() may have run before the transport existed
                raise ConnectionAbortedError('Logged out')

            if not self.transport.is_authenticated():
                raise paramiko.AuthenticationException(f'Authentication failed (the server allows: {allowed or "unknown"})')

            self.events.put({'ok': True})
        except Exception as e:
            self.close(end_login=False) # the login reports its own error
            self.events.put({'error': str(e) or type(e).__name__})

    def is_active(self):
        return self.transport is not None and self.transport.is_active() and self.transport.is_authenticated()

    # COMMANDS #
    def run(self, command):
        """
        Runs a command and returns its output; raises RuntimeError if it fails. Run in a command shell kept open (see CommandShell), or on a
        channel of its own (as a stream's) while every shell is busy or none can be started.
        """

        shell = self._idle_shell()

        if shell is None:
            return self._run_on_channel(command)

        try:
            status, stdout, stderr = shell.run(command)
        except Exception:
            shell.close()

            with self.shell_lock:
                self.num_shells -= 1

            raise

        if self.closed: # closed while the command ran
            shell.close()
        else:
            self.idle_shells.put(shell)

        if status != 0:
            raise RuntimeError(f'{command!r} failed ({status}): {stderr.strip() or stdout.strip()}')

        return stdout

    def _idle_shell(self):
        """A command shell that isn't running a command: an idle one, or a new one; None if all are busy, or shells can't be started."""

        while True:
            try:
                shell = self.idle_shells.get_nowait()
            except queue.Empty:
                break

            if shell.alive():
                return shell

            shell.close() # e.g. ended by the login node

            with self.shell_lock:
                self.num_shells -= 1

        with self.shell_lock:
            if self.shells_failed or self.closed or self.num_shells >= MAX_SHELLS:
                return None

            self.num_shells += 1

        started = time.time()

        try:
            shell = CommandShell(self.transport)
            print(f'{time.strftime("%H:%M:%S")} command shell started in {time.time() - started:.2f} s', flush=True) # in gateway.log
            return shell
        except Exception as e:
            print(f'{time.strftime("%H:%M:%S")} command shell failed after {time.time() - started:.2f} s, so commands each use a channel: {e}', flush=True)

            with self.shell_lock:
                self.num_shells -= 1
                self.shells_failed = True

            return None

    def _run_on_channel(self, command):
        channel = self.transport.open_session()
        channel.exec_command(command)
        stdout = channel.makefile('rb').read().decode()
        stderr = channel.makefile_stderr('rb').read().decode()
        status = channel.recv_exit_status()
        channel.close()

        if status != 0:
            raise RuntimeError(f'{command!r} failed ({status}): {stderr.strip() or stdout.strip()}')

        return stdout

    def run_stream(self, command, data=None):
        """Runs `command`, with `data` (bytes) as its input if given, and yields its output (stdout and stderr combined) line by line as it arrives."""

        channel = self.transport.open_session()
        channel.set_combine_stderr(True)
        channel.exec_command(command)

        try:
            if data is not None:
                channel.sendall(data)
                channel.shutdown_write() # end of input

            for line in channel.makefile('rb'):
                yield line.decode(errors='replace').rstrip('\r\n')

            status = channel.recv_exit_status()
        finally:
            channel.close() # also when the caller stops reading early

        if status != 0:
            raise RuntimeError(f'{command!r} exited with status {status}')

    # CLOSING #
    def close(self, end_login=True):
        """Closes the connection. end_login: a login in progress ends too (waiting for the user's answer, and the plugin's stream for the next event)."""

        if end_login and not self.closed:
            self.answers.put(None)
            self.events.put({'error': 'Logged out'})

        self.closed = True
        tile_forward.clear(self)

        while True: # a borrowed connection stays open, so its shells are closed here
            try:
                self.idle_shells.get_nowait().close()
            except queue.Empty:
                break

        if self.transport and not self.borrowed:
            self.transport.close()

class CommandShell:
    """
    A bash on one SSH channel, running commands one at a time. sshd starts each channel through the user's login shell, which reads their
    startup files: with conda set up in ~/.bashrc, that took 5 s on FASRC, for every command on a channel of its own. A shell kept open pays it once.
    """

    def __init__(self, transport):
        self.marker = f'RR_{uuid.uuid4().hex}' # ends each command's output; random, so no output contains it
        self.buffer = b''
        self.channel = transport.open_session()
        self.channel.set_combine_stderr(True) # anything the startup files print (commands' own stderr goes to a file, see run)
        self.channel.settimeout(SHELL_START_TIMEOUT)

        try:
            # The login shell (whichever it is) runs its startup files, then becomes bash, keeping the environment they set (e.g. the PATH to
            # sbatch) without reading them again. Commands' stderr goes to a temporary file, removed when the channel closes
            self.channel.exec_command('exec bash --noprofile --norc')
            self.channel.sendall(f'rr_err=$(mktemp) || exit 1; trap \'rm -f "$rr_err"\' EXIT; printf "%s\\n" {self.marker}_READY\n'.encode())
            self._read_until(f'{self.marker}_READY\n'.encode()) # after anything the startup files printed
        except Exception:
            self.channel.close()
            raise

        self.channel.settimeout(None) # commands may take minutes (e.g. waiting for the tile server's job to start)

    def run(self, command):
        """(exit status, stdout, stderr) of a command, run in a subshell (so a cd or exit stays in it) with no input (so it can't read the next commands)."""

        # eval of a quoted string, so a command that doesn't parse fails on its own instead of leaving the shell waiting for the rest of it
        self.channel.sendall((f'( eval {shlex.quote(command)} ) </dev/null 2>"$rr_err"; printf "\\n%s %s\\n" {self.marker} "$?"; cat "$rr_err"; '
                              f'printf "\\n%s\\n" {self.marker}_END\n').encode())
        output = self._read_until(f'\n{self.marker}_END\n'.encode())
        stdout, _, rest = output.partition(f'\n{self.marker} '.encode())
        status, _, stderr = rest.partition(b'\n')

        return int(status), stdout.decode(errors='replace'), stderr.decode(errors='replace')

    def _read_until(self, end):
        """What the shell sends up to `end`, which is dropped."""

        while (position := self.buffer.find(end)) < 0:
            data = self.channel.recv(65536)

            if not data:
                raise ConnectionError('The command shell on the cluster closed')

            self.buffer += data

        output, self.buffer = self.buffer[:position], self.buffer[position + len(end):]

        return output

    def alive(self):
        return not self.channel.closed and not self.channel.exit_status_ready()

    def close(self):
        self.channel.close()

class TileForward:
    """
    The local tile port, listened on for the gateway's whole life, so tile URLs stay the same across logins and tile server restarts. Each connection
    from QGIS goes to the running tile server through an SSH channel of its own; with no tile server, it's closed at once.
    """

    def __init__(self, port):
        self.route = None # (session, host, port) of the running tile server
        self.server = socket.create_server(('127.0.0.1', port)) # fails if another program took the port since the plugin chose it
        threading.Thread(target=self._accept_loop, daemon=True).start()

    def point_to(self, session, host, port):
        """Sends new connections to a tile server (connections to an earlier one end with it)."""

        self.route = (session, host, port)

    def clear(self, session):
        """Stops forwarding for a session that's closing."""

        if self.route and self.route[0] is session:
            self.route = None

    def _accept_loop(self):
        while True:
            try:
                client, address = self.server.accept()
            except OSError:
                return

            client.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1) # tile responses go to QGIS as they arrive, without waiting to be combined

            if self.route is None:
                client.close()
                continue

            threading.Thread(target=self._pipe, args=(client, address, *self.route), daemon=True).start()

    @staticmethod
    def _pipe(client, address, session, dest_host, dest_port):
        # A closed connection closes the channel, so a tile QGIS cancels reaches the tile server, which then skips it
        try:
            channel = session.transport.open_channel('direct-tcpip', (dest_host, dest_port), address)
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

tile_forward = TileForward(TILE_PORT)

class SFTPPool:
    """A few SFTP clients on the connection, each caching open file handles, so GDAL's parallel range requests don't queue on one channel."""

    MAX_CLIENTS = 4
    MAX_OPEN_FILES = 16

    def __init__(self, session):
        self.session = session
        self.idle = queue.Queue()
        self.num_clients = 0
        self.opening = 0 # clients being opened
        self.waiting = 0 # requests waiting for a client
        self.lock = threading.Lock()

    @contextmanager
    def client(self, only_if_idle=False):
        """An SFTP client of the pool, for the with block. only_if_idle: None instead of waiting for one or opening one, or if others are waiting."""

        # Opening a client took 5 to 7 s on FASRC (sshd starts the SFTP server through the login shell). While the pool's first is being opened,
        # it's waited for rather than a second opened beside it: the file browser's first listing, started while the warm-up's client opened,
        # otherwise paid the whole time again. Once one is open, more are opened in parallel when all are busy (e.g. GDAL's parallel reads)
        deadline = time.time() + 60

        if only_if_idle and self.waiting:
            yield None
            return

        while True:
            try:
                client = self.idle.get_nowait()
                break
            except queue.Empty:
                if only_if_idle:
                    yield None
                    return

            with self.lock:
                opens = self.num_clients < self.MAX_CLIENTS and not (self.opening and self.opening == self.num_clients)

                if opens:
                    self.opening += 1
                    self.num_clients += 1

            if opens:
                try:
                    client = {'sftp': paramiko.SFTPClient.from_transport(self.session.transport), 'files': OrderedDict()}
                except Exception:
                    with self.lock:
                        self.num_clients -= 1

                    raise
                finally:
                    with self.lock:
                        self.opening -= 1

                break

            # The first is being opened, or all are in use: wait for one to come back, checking again in case an opening failed
            with self.lock:
                self.waiting += 1

            try:
                client = self.idle.get(timeout=0.5)
                break
            except queue.Empty:
                if time.time() > deadline:
                    raise TimeoutError('No SFTP client came free within 60 s')
            finally:
                with self.lock:
                    self.waiting -= 1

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
    """Where the cluster scripts, task arguments, the tile server's output and its token live: a folder in the working folder."""

    return f'{login["workdir"]}/code'

def ndjson(message):
    return json.dumps(message) + '\n'

def vrt_for_gdal(content, vrt_path, base_url):
    """
    A VRT's source paths are cluster paths (or relative to the VRT), which QGIS's GDAL can't open. They are rewritten as URLs of /file,
    so each source streams like any other file: /n/x.tif → /vsicurl/<base_url>/n/x.tif, and
    /vsizip//n/x.zip/a.tif → /vsizip//vsicurl/<base_url>/n/x.zip/a.tif (GDAL reads the zip's member through the URL).
    Any VRT's form, not only RemoteRaster's: relativeToVRT may be missing (meaning 0) or come with other attributes (e.g. shared="0"), which are kept.
    Sources that aren't cluster files (e.g. /vsis3/ or /vsicurl/ URLs, or MEM:::) are left as they are.
    """

    vrt_dir = posixpath.dirname(vrt_path)

    def rewrite(match):
        attributes, path = match.group(1) or '', unescape(match.group(2).strip()) # no attributes: relative to the VRT is 0
        relative = re.search(r'\brelativeToVRT\s*=\s*"1"', attributes)
        others = re.sub(r'\s*\brelativeToVRT\s*=\s*"[01]"', '', attributes)

        if relative: # relative to the VRT
            path = posixpath.normpath(posixpath.join(vrt_dir, path))

        if not path.startswith('/') or (re.match(r'/vsi\w+/', path) and not path.startswith('/vsizip/')):
            return match.group(0)

        if path.startswith('/vsizip/'):
            inner = path[len('/vsizip/'):]
            end = re.search(r'\.zip/', inner, flags=re.IGNORECASE).end()
            url = f'/vsizip//vsicurl/{base_url}{quote(inner[:end - 1])}/{inner[end:]}' # only the zip's path is part of the URL
        else:
            url = f'/vsicurl/{base_url}{quote(path)}'

        return f'<SourceFilename relativeToVRT="0"{others}>{escape(url)}</SourceFilename>'

    return re.sub(r'<SourceFilename(\s[^>]*)?>([^<]*)</SourceFilename>', rewrite, content.decode()).encode()

def prepare_environment():
    """
    Prepares the cluster for tasks and the tile server: uploads the scripts and the tile server's token,
    builds the Python environment the first time, and lets the runner choose where jobs run. Yields progress messages; returns the runner's
    description (use with `yield from`). Waits for a preparation already under way (e.g. the warm-up after login), then usually has nothing to do.
    """

    global preparation_step

    if not prepare_lock.acquire(blocking=False):
        shown = None

        # The warm-up's own messages go nowhere, so a task waiting for it shows its step as its own: the first install can take minutes, and one
        # fixed message all that time looked stuck
        while True:
            step, done = preparation_step or ('preparing the cluster', 0)

            if shown != (step, done):
                shown = (step, done)
                yield preparing(step, done)

            if prepare_lock.acquire(timeout=0.5):
                break

    try:
        return (yield from _prepare_environment())
    finally:
        preparation_step = None
        prepare_lock.release()

def preparing(step, done, total=3):
    """A progress message while the cluster is prepared: step `done` of `total`."""

    return ndjson({'step': f'{step[:1].lower()}{step[1:]}...', 'progress': done, 'total': total, 'preparing': True}) # the plugin puts what it's for in front

def _prepare_environment():
    """prepare_environment's work, while it holds prepare_lock."""

    global prepared

    def progress(step, done):
        global preparation_step

        preparation_step = (step, done) # for tasks waiting for this preparation

        return preparing(step, done)

    directory = script_dir()
    uploads = [(os.path.join(CLUSTER_DIR, script), f'{directory}/{script}') for script in CLUSTER_SCRIPTS]
    # Checking the scripts costs several round trips per task; once per session is enough unless a local file changed (e.g. while editing the plugin)
    files = sorted((local_path, remote_path, os.stat(local_path).st_size, os.stat(local_path).st_mtime) for local_path, remote_path in uploads)

    if prepared.get('session') is session and prepared.get('files') == files:
        return prepared['where']

    prepared = {}

    # All the scripts in one compressed archive, unpacked and followed by the Python setup in one command: each file in an SFTP session of its own
    # took about 10 network round trips (0.1 s or more each), over 5 s in all, for about 70 KB. They're sent whole every time, since comparing
    # them with the cluster's copies would cost more round trips than the archive's 25 KB. tar keeps each file's modification time, and replaces a file
    # rather than writing into it, so a job starting meanwhile reads the old file or the new one
    archive = io.BytesIO()

    with tarfile.open(fileobj=archive, mode='w:gz') as tar:
        for local_path, remote_path in uploads:
            tar.add(local_path, arcname=posixpath.basename(remote_path))

        # The tile server only serves requests carrying this secret (the same for the gateway's lifetime); here rather than in an SFTP session of
        # its own, which cost about 0.7 s at each tile server start
        add_to_archive(tar, '.tile_token', TOKEN.encode(), mode=0o600)

    yield progress('uploading the scripts', 0)

    for line in session.run_stream(f'mkdir -p {shlex.quote(directory)} && cd {shlex.quote(directory)} && tar -xzf - && echo RR_UNPACKED && bash setup_env.sh',
                                   archive.getvalue()):
        if line == 'RR_UNPACKED':
            yield progress('setting up Python', 1)
        elif line.strip(): # first time only: downloads and package installs
            yield progress(line.strip().rstrip('.'), 1)

    yield progress('selecting a partition', 2)
    where = runner.prepare()
    prepared = {'session': session, 'files': files, 'where': where}

    return where

def add_to_archive(tar, name, data, mode=0o644):
    """Adds a file with these bytes to an open tarfile, modified now."""

    info = tarfile.TarInfo(name)
    info.size = len(data)
    info.mode = mode
    info.mtime = time.time()
    tar.addfile(info, io.BytesIO(data))

def job_output(file_name, num_lines=15):
    """The last lines a job wrote to its output file in the script folder (e.g. a Python traceback), for error messages."""

    output = session.run(f'tail -n {num_lines} {shlex.quote(f"{script_dir()}/{file_name}")} 2>/dev/null || true').strip()

    return output or f'({file_name} is empty)'

JOB_NAME_PREFIX = 'remoteraster_' # every RemoteRaster job's name starts with it (remoteraster_make_cog, remoteraster_extract, remoteraster_tile_server, ...)

def cancel_jobs():
    """
    Cancels the tile server and any running tasks, then every other job of the user's
    named remoteraster_...: jobs still queued (their IDs are only known once they run), and ones left by an earlier session (e.g. QGIS crashed).
    That includes the jobs of any other RemoteRaster session of the same user. Returns an error message, or None.
    """

    job_ids = [tile_job['id'], *task_jobs]
    tile_job.update(id=None)
    task_jobs.clear()

    if runner is None or session is None or not session.is_active():
        return None

    def cancel():
        if any(job_ids):
            runner.cancel(job_ids)

        runner.cancel_named(JOB_NAME_PREFIX)

    try:
        cancel()
    except Exception:
        # Most likely no free channel (sshd allows about 10 per connection): closing the SFTP pool's channels frees some for scancel
        close_sftp_pool()

        try:
            cancel()
        except Exception as e:
            return f'Could not cancel the jobs ({", ".join(map(str, filter(None, job_ids)))} and any named {JOB_NAME_PREFIX}...): {e or type(e).__name__}'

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
    """Logs out: cancels the jobs and closes the connection. A borrowed connection stays open and borrowed, ready for the next login (see end_login)."""

    global session, runner

    if session is not None and session.borrowed:
        return end_login()

    error = cancel_jobs()

    if session is not None:
        session.close()

    session = runner = None
    login.clear()

    return error

# HOSTED #
# Hosted by another plugin's gateway, which mounts this app and lends its SSH connection: RemoteRaster's login then only chooses the working folder
# (and Slurm account and partition) on that connection, its logout cancels its own jobs, and the host's logout ends both (release).
hosted = False

def host():
    """Called by the hosting gateway when it mounts this app."""

    global hosted

    hosted = True

def borrow(transport, username, host_name):
    """The host has logged in: its connection is used for RemoteRaster too, from its next login. Repeating it for the same connection changes nothing."""

    global session

    if session is not None and session.borrowed and session.transport is transport:
        return

    release()
    borrowed = RemoteSession(username, host_name)
    borrowed.transport = transport
    borrowed.borrowed = True
    session = borrowed
    login.update(username=username, host=host_name)

def release():
    """The host is logging out or closing: RemoteRaster's jobs are cancelled over its connection while it's still open, and its session ends."""

    global session, runner

    if session is None:
        return None

    error = cancel_jobs()
    session.close()
    session = runner = None
    login.clear()
    prepared.clear()

    return error

def end_login():
    """RemoteRaster logs out of a borrowed connection: its jobs are cancelled and its login (working folder, account, partition) ends; the connection stays borrowed."""

    global runner

    error = cancel_jobs()
    tile_forward.clear(session)
    runner = None
    prepared.clear() # the next login may choose another working folder, which holds the scripts

    for key in ('workdir', 'awaiting_workdir', 'default_workdir', 'account', 'partition'):
        login.pop(key, None)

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

    output = session.run('pwd; if [ -d remoteraster ]; then echo exists; fi').splitlines()
    home = output[0].rstrip('/')
    login['default_workdir'] = f'{home}/remoteraster'
    login['awaiting_workdir'] = True
    # The default working folder doesn't exist before the first login, so the browser opens at the home folder instead, sparing it a failed
    # listing before falling back
    browse_from = login['default_workdir'] if 'exists' in output[1:] else home or '/'
    yield ndjson({'prompt': 'Remote working folder:', 'echo': True, 'default': login['default_workdir'], 'browse_from': browse_from})
    threading.Thread(target=warm_up_browser, args=(session, browse_from), daemon=True).start()

def warm_up_browser(for_session, path):
    """
    Opens an SFTP client and reads the folder the working folder's browser will open at, while the user reads the prompt: a first Browse
    otherwise waited for the client's SFTP channel to be set up and for the cluster's file system to read the folder for the first time.
    """

    started = time.time()

    try:
        if session is not for_session:
            return

        # The client goes back to the pool before the folder is read, for a Browse that came while it opened and is waiting for it
        with get_sftp_pool().client():
            opened = time.time()

        with get_sftp_pool().client(only_if_idle=True) as client:
            if client is None: # the Browse took it, and reads the folder itself
                print(f'{time.strftime("%H:%M:%S")} browser warm-up: SFTP client in {opened - started:.2f} s, taken by the browser', flush=True)
                return

            with closing(folder_batches(client['sftp'], path)) as replies:
                for _ in replies:
                    pass

        print(f'{time.strftime("%H:%M:%S")} browser warm-up: SFTP client in {opened - started:.2f} s, {path} read in {time.time() - opened:.2f} s', flush=True)
    except Exception as e: # only a head start: the browser's own listing reports any problem
        print(f'{time.strftime("%H:%M:%S")} browser warm-up failed after {time.time() - started:.2f} s: {e}', flush=True)

def finish_login():
    global runner

    try:
        workdir = login['workdir']
        session.run(f'mkdir -p {shlex.quote(workdir)}/cogs {shlex.quote(workdir)}/mosaics')
        login['workdir'] = session.run(f'cd {shlex.quote(workdir)} && pwd -P').strip() # absolute, without symbolic links: copies are named by the paths they came from
        runner = choose_runner(session, login.get('account'), login.get('partition'))
    except Exception as e:
        login['workdir'] = None
        yield ndjson({'error': str(e) or type(e).__name__})
        return

    yield ndjson({'connected': True, 'username': login['username'], 'host': login['host'], 'workdir': login['workdir'], 'runner': runner.name,
                  'account': login.get('account'), 'partition': login.get('partition')})
    threading.Thread(target=warm_up, daemon=True).start()

def warm_up():
    """
    Prepares the cluster and does the runner's slow checks (e.g. which partitions accept the tile server) right after login, while the user chooses
    rasters or a tile server time, so starting them doesn't wait for it. A failure is only logged: the work it would have saved runs again, and
    reports it, when it's needed.
    """

    try:
        for _ in prepare_environment():
            pass

        runner.warm_up(f'0-{tile_job["hours"]:02d}:00')
        print(f'{time.strftime("%H:%M:%S")} warm-up done', flush=True) # in gateway.log
    except Exception as e:
        print(f'{time.strftime("%H:%M:%S")} warm-up failed: {e}', flush=True)

# ROUTES #
@app.get('/')
def root():
    """
    Whether this gateway is in use, for a QGIS starting its own: one whose QGIS is open and that is logged in has jobs and a
    connection to lose, so the other QGIS leaves it running; any other is stopped and replaced.
    """

    return {'status': 'The RemoteRaster gateway is online', 'qgis_open': qgis_open(), 'logged_in': session is not None and session.is_active()} # authenticated: one still at a prompt has no jobs yet

def qgis_open():
    """Whether the QGIS that started this gateway is still running."""

    parent = int(os.environ.get('REMOTERASTER_PARENT_PID') or 0)

    return bool(parent) and process_alive(parent)

@app.on_event('shutdown')
def on_shutdown():
    close_session()

@app.post('/shutdown')
def shutdown(request: Request):
    """
    Stops the gateway, as if interrupted (so the shutdown handler cancels the jobs and closes the connection). For a gateway left running by an earlier
    QGIS (e.g. one that crashed): it holds the port, but its token, made by that QGIS and never saved, is unknown to the new one. So without the token
    it stops only a gateway not in use (as / reports it): one in use would lose its window's jobs, e.g. to a web page sending this.
    """

    if hosted: # the process is the host's gateway, which would stop with it
        return Response(status_code=409)

    if not hmac.compare_digest(request.headers.get(TOKEN_HEADER, ''), TOKEN) and qgis_open() and session is not None and session.is_active():
        return Response(status_code=403)

    threading.Timer(0.5, lambda: os.kill(os.getpid(), signal.SIGINT)).start() # after this response is sent

    return {'status': 'ok'}

@app.post('/login')
async def login_route(request: Request):
    """Logs in (streams NDJSON: prompts for passwords or codes, then {'connected'} or {'error'}). Reuses an active connection for the same user and host."""

    data = await request.json()

    def run():
        global session

        account = (data.get('account') or '').strip() or None # the Slurm account jobs are charged to; None for the user's default
        partition = (data.get('partition') or '').strip() or None # the user's partition for every job; None for RemoteRaster to choose

        if hosted and (session is None or not session.borrowed or not session.is_active()): # no second connection: the host logs in
            yield ndjson({'error': 'Log in to the cluster in GeoLABEL first; RemoteRaster then uses that connection.'})
            return

        if session is not None and session.is_active() and (session.borrowed or (session.username == data['username'] and login.get('host') == data['host'])):
            login['workdir'] = (data.get('workdir') or '').strip() or login.get('workdir')
            login['account'] = account
            login['partition'] = partition
            yield from choose_workdir()
            return

        close_session()
        login.update(username=data['username'], host=data['host'], workdir=(data.get('workdir') or '').strip() or None, awaiting_workdir=False, account=account, partition=partition)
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
    return {'connected': connected(), 'hosted': hosted, 'borrowed': session is not None and session.borrowed and session.is_active(),
            'username': login.get('username'), 'host': login.get('host'), 'workdir': login.get('workdir'),
            'runner': runner.name if runner is not None else None, 'account': login.get('account'), 'partition': login.get('partition')}

@app.get('/stats')
def stats(seconds: float = 120):
    """Summary of streamed reads in the last `seconds`, to see where slow reads spend their time (open /stats on the gateway's port, e.g. http://127.0.0.1:2000/stats)."""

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

def listing_entry(sftp, folder, attr):
    """A folder listing's entry for the file browser, or None for a broken symbolic link."""

    mode = attr.st_mode

    if stat.S_ISLNK(mode): # resolve symbolic links so linked folders can be opened
        try:
            mode = sftp.stat(f'{folder.rstrip("/")}/{attr.filename}').st_mode
        except OSError:
            return None

    return {'name': attr.filename, 'is_dir': stat.S_ISDIR(mode), 'size': attr.st_size}

def folder_batches(sftp, path):
    """
    A folder's entries (SFTPAttributes, without . and ..), one server reply at a time (OpenSSH sends about 100 entries per reply), as paramiko's
    listdir_attr reads them but without collecting them all first; an empty batch first, once the folder is open. Not paramiko's listdir_iter: it reads its replies as raw packets, outside
    paramiko's bookkeeping of which reply answers which request, so another request on the client while it ran (the stat of a symbolic link)
    took its replies and both waited forever, holding the SFTP client; and stopping it early left its read-ahead replies unread.
    Each request here is answered before the next is sent, so other requests may come between batches. Close the generator (contextlib.closing)
    before giving the client back, so the folder's handle is closed on the client while it's still this thread's.
    """

    from paramiko.sftp import CMD_CLOSE, CMD_HANDLE, CMD_NAME, CMD_OPENDIR, CMD_READDIR, SFTPError
    from paramiko.sftp_attr import SFTPAttributes

    kind, message = sftp._request(CMD_OPENDIR, path)

    if kind != CMD_HANDLE:
        raise SFTPError('Expected handle')

    handle = message.get_binary()

    try:
        yield []

        while True:
            try:
                kind, message = sftp._request(CMD_READDIR, handle)
            except EOFError: # the end of the folder
                return

            if kind != CMD_NAME:
                raise SFTPError('Expected name response')

            batch = []

            for _ in range(message.get_int()):
                filename, longname = message.get_text(), message.get_text()
                attr = SFTPAttributes._from_msg(message, filename, longname)

                if filename not in ('.', '..'):
                    batch.append(attr)

            yield batch
    finally:
        sftp._request(CMD_CLOSE, handle)

@app.post('/mkdir')
async def mkdir(request: Request):
    """Makes a folder (the file browser's New folder). Takes {'path'}; returns {'path'} or {'error'}, e.g. if it exists or isn't allowed."""

    path = (await request.json()).get('path') or ''

    try:
        with get_sftp_pool().client() as client:
            sftp = client['sftp']

            try:
                sftp.mkdir(path)
            except OSError as error:
                # OpenSSH's SFTP server says only "Failure" when the name is taken, so check for that before passing the error on
                try:
                    sftp.stat(path)
                except OSError:
                    raise error from None

                return {'error': 'A file or folder with that name already exists'}

        return {'path': path}
    except Exception as e:
        return {'error': str(e) or type(e).__name__}

@app.post('/ls_stream')
async def ls_stream(request: Request):
    """
    A folder's listing as it is read, for the file browser to show while the rest loads: {'path'} (absolute) first, then {'entries': [...]}
    batches (unsorted), every LISTING_BATCH entries or LISTING_BATCH_SECONDS, and {'done': True} at the end; or {'error'}.
    The folder is read in a thread that holds an SFTP client only while it reads, and stops once a newer listing starts (the browser moved on):
    a stream the browser abandons may not be closed promptly, and the pool has few clients.
    """

    path = (await request.json()).get('path') or ''
    listing_generation[0] += 1
    generation = listing_generation[0]
    batches = queue.Queue()

    def read():
        started = time.time()

        try:
            with get_sftp_pool().client() as client:
                got_client = time.time()
                sftp = client['sftp']
                abs_path = sftp.normalize(path or '.')
                batch, last_sent, sent_any, opened, count = [], time.time(), False, False, 0

                with closing(folder_batches(sftp, abs_path)) as replies:
                    for reply in replies:
                        if listing_generation[0] != generation:
                            return

                        # The path goes once the folder is open, not after normalize: OpenSSH's realpath also answers for a folder that doesn't
                        # exist, and the browser, taking it as opened, showed it empty with an error instead of falling back to its parent
                        if not opened:
                            batches.put({'path': abs_path})
                            opened = time.time()

                        batch += [entry for attr in reply if (entry := listing_entry(sftp, abs_path, attr))]
                        count += len(reply)

                        # The first reply's entries go at once, so the browser shows something after one reply rather than LISTING_BATCH entries
                        if batch and (not sent_any or len(batch) >= LISTING_BATCH or time.time() - last_sent >= LISTING_BATCH_SECONDS):
                            batches.put({'entries': batch})
                            batch, last_sent, sent_any = [], time.time(), True

                batches.put({'entries': batch, 'done': True})

            # Where a slow listing's time goes: waiting for an SFTP client, opening the folder, or reading it
            print(f'{time.strftime("%H:%M:%S")} listed {abs_path}: SFTP client in {got_client - started:.2f} s, opened at {opened - started:.2f} s, '
                  f'{count} entries at {time.time() - started:.2f} s', flush=True)
        except Exception as e:
            print(f'{time.strftime("%H:%M:%S")} listing {path or "home folder"} failed after {time.time() - started:.2f} s: {e}', flush=True)
            batches.put({'error': str(e) or type(e).__name__})
        finally:
            batches.put(None)

    threading.Thread(target=read, daemon=True).start()

    def run():
        while (batch := batches.get()) is not None:
            yield ndjson(batch)

    return StreamingResponse(run(), media_type='application/x-ndjson')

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
            content = vrt_for_gdal(pool.read(path, 0, size), path, f'{request.url.scheme}://{request.url.netloc}{request.scope.get("root_path", "")}/file/{token}') # root_path: the prefix this app is mounted at, if hosted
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
                                         and not any(part.startswith('.') for part in member.filename.split('/'))) # hidden files, e.g. macOS's metadata files __MACOSX/…/._name.tif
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
    Which COG copies exist and are current, so they are reused without a job: the copy and its <copy>.source.json exist, the record names the same
    original, the original (for a TIFF in a zip, the zip) has the same size and modification time as when it was copied, and its no data value is
    the requested one, if one was requested.
    Takes {'items': [{'source', 'copy', 'nodata'}], 'made_from_source_only'}; returns {'current': [copy, ...]}. made_from_source_only: only whether
    the copy was made from the original as it is now, whatever its no data value (e.g. so its no data value isn't asked for again).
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

                made_from_source = (record.get('source') == item['source'] and record.get('size') == source_stat.st_size
                                    and record.get('mtime') == int(source_stat.st_mtime))

                if made_from_source and data.get('made_from_source_only'):
                    current.append(item['copy'])
                elif made_from_source and (item.get('nodata') is None or record.get('nodata') == item['nodata']):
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
    Runs a task (a function of cluster/raster_operations.py) as one job per entry of args_list, all in parallel.
    Takes {'task', 'args_list', 'cpus', 'memory', 'time', 'job_name' (default: the task's)}.
    Relays NDJSON: preparation messages, then each job's messages tagged with its 'index' (ending in its 'result' or 'error'), then {'done': true}.
    """

    data = await request.json()
    args_list = data['args_list']

    def job_script(args_paths, max_jobs):
        """
        One bash command that starts every job in the background and waits for them all, so all the jobs share one SSH channel
        (an SSH server allows only about 10 per connection; one per job would refuse the rest). Each output line is prefixed with the job's
        index and a tab; after a job ends, '<index>\\tRR_EXIT <status>' gives its exit status.
        At most max_jobs (runner.max_parallel_jobs()) run at once (e.g. a cluster's limit on each user's submitted jobs); the rest start as they finish.
        Usually there's one place, every partition that accepts the job (runner.places_for). When there are several, a job refused by one
        (runner.LIMIT_REFUSAL or runner.SUBMIT_REFUSAL) tries the next.
        When every one has refused it and any of them for a limit on jobs (e.g. a partition's), it waits 30 s and starts over, for up to an hour;
        when they all refused it for other reasons (e.g. a partition only for large memory requests), it fails with their messages. A job still waiting for resources after runner.PENDING_PATIENCE seconds
        is cancelled and moved to the next place too; in the last place it waits as long as it takes.
        The script ends, with everything it started (each srun, which cancels its job), when its SSH channel closes (Disconnect, or the gateway or
        connection gone): otherwise it would keep running on the login node, starting the remaining jobs and retrying refused ones.
        """

        time_limit = data.get('time', '0-00:30')
        places = runner.places_for(time_limit, data.get('cpus', 1), data.get('memory', '4G'))
        task = f'{VENV_PYTHON} -u remote_tasks.py raster_operations {shlex.quote(data["task"])}'
        commands = [runner.task_command(task, data.get('cpus', 1), data.get('memory', '4G'), time_limit, f'{JOB_NAME_PREFIX}{data.get("job_name") or data["task"]}', place) for place in places]
        names = ' '.join(shlex.quote(str(place)) for place in places)
        max_jobs = max_jobs or 0
        lines = [f'cd {shlex.quote(script_dir())} || exit 1',
                 # Slurm variables in the login shell (e.g. set by .bashrc, or a login inside an allocation) would make each srun a step of that job,
                 # and steps can run one at a time
                 'for variable in $(compgen -v SLURM_); do unset "$variable"; done',
                 # Its input is the SSH channel, which ends when the connection closes; a builtin read (no process of its own to outlive the script)
                 # waits for that, then stops the script's whole process group
                 'exec 3<&0',
                 '( while read -r -u 3 _; do :; done; kill -TERM 0 ) >/dev/null 2>&1 &',
                 'watcher=$!',
                 'pids=()',
                 f'places=({names})',
                 'submit() { # $1: which place (0, 1, ...), $2: the arguments file. Run in the background, it becomes the command (exec), so $! is its own',
                 '  case "$1" in',
                 *[f'    {index}) exec {command} "$2" ;;' for index, command in enumerate(commands)],
                 '  esac',
                 '}',
                 'run_job() { # $1: the arguments file',
                 '  local log="$1.submit.log" status place pid follower waited job limited',
                 '  while true; do',
                 '    limited=0',
                 f'    for place in {" ".join(str(index) for index in range(len(places)))}; do',
                 # The log exists before tail starts: made by the background job, it could come too late, and tail -f then exits at once, so none of the
                 # job's output (its result) was relayed
                 '      : > "$log"',
                 '      submit "$place" "$1" >> "$log" 2>&1 &',
                 '      pid=$!',
                 '      tail -n +1 -f --pid="$pid" "$log" 2>/dev/null & # relays the job\'s output as it comes',
                 '      follower=$!']

        if runner.PENDING_OUTPUT and len(places) > 1: # moves a job that waits too long; in the last place it waits as long as it takes
            # The patience starts once the scheduler says the job is waiting, not at submission: with many jobs submitted at once, srun can take
            # longer than the patience to get an answer, and a job checked before that was never moved (it waited in its first place indefinitely).
            # A job that starts at once gets neither line, so this waits for it to end, as the wait below would.
            reported = f'({runner.PENDING_OUTPUT})|({runner.STARTED_OUTPUT})'
            lines += [f'      if [ "$place" -lt {len(places) - 1} ]; then',
                      f'        while kill -0 "$pid" 2>/dev/null && ! grep -qE {shlex.quote(reported)} "$log"; do sleep 1; done',
                      '        waited=0',
                      f'        while kill -0 "$pid" 2>/dev/null && ! grep -qE {shlex.quote(runner.STARTED_OUTPUT)} "$log" && [ "$waited" -lt {runner.PENDING_PATIENCE} ]; do',
                      '          sleep 1',
                      '          waited=$((waited + 1))',
                      '        done',
                      f'        if kill -0 "$pid" 2>/dev/null && grep -qE {shlex.quote(runner.PENDING_OUTPUT)} "$log" && ! grep -qE {shlex.quote(runner.STARTED_OUTPUT)} "$log"; then',
                      f'          job=$(grep -oE {shlex.quote(runner.PENDING_OUTPUT)} "$log" | head -n 1 | grep -oE "[0-9]+" | head -n 1)',
                      f'          [ -n "$job" ] && {runner.CANCEL_COMMAND}',
                      '          kill "$pid" 2>/dev/null; wait "$pid" 2>/dev/null; wait "$follower" 2>/dev/null',
                      f'          echo "Still waiting for resources on the ${{places[$place]}} partition after {runner.PENDING_PATIENCE} s; trying the ${{places[$((place + 1))]}} partition"',
                      '          continue',
                      '        fi',
                      '      fi']

        lines += ['      wait "$pid"',
                  '      status=$?',
                  '      wait "$follower"']

        if runner.LIMIT_REFUSAL:
            lines += [f'      if [ "$status" -ne 0 ] && grep -qE {shlex.quote(runner.LIMIT_REFUSAL)} "$log"; then',
                      '        limited=1',
                      f'        [ "$place" -lt {len(places) - 1} ] && echo "The ${{places[$place]}} partition is at the cluster\'s limit on jobs at once; trying the ${{places[$((place + 1))]}} partition"',
                      '        continue',
                      '      fi']

        if runner.SUBMIT_REFUSAL:
            lines += [f'      if [ "$status" -ne 0 ] && grep -qE {shlex.quote(runner.SUBMIT_REFUSAL)} "$log"; then',
                      f'        [ "$place" -lt {len(places) - 1} ] && echo "The ${{places[$place]}} partition refused the job; trying the ${{places[$((place + 1))]}} partition"',
                      '        continue',
                      '      fi']

        lines += ['      break 2',
                  '    done',
                  '    [ "$limited" -eq 1 ] || break # every place refused it for its own rules, which waiting won\'t change',
                  '    if [ "$SECONDS" -ge 3600 ]; then',
                  '      echo "Every partition that allows this job\'s time limit refused it for the cluster\'s limit on jobs at once, for an hour"',
                  '      break',
                  '    fi',
                  '    echo "No partition that allows this job\'s time limit took it, and some are at the cluster\'s limit on jobs at once; trying again in 30 s"',
                  '    sleep 30',
                  '  done',
                  '  rm -f "$1" "$log"',
                  '  echo "RR_EXIT $status"',
                  '}']

        for index, args_path in enumerate(args_paths):
            if max_jobs: # running jobs, plus the watcher
                lines.append(f'while [ "$(jobs -rp | wc -l)" -ge {max_jobs + 1} ]; do sleep 2; done')

            lines += [f'run_job {shlex.quote(args_path)} 2>&1 | sed -u "s/^/{index}\t/" &', 'pids+=($!)']

        return 'bash -c ' + shlex.quote('\n'.join(lines + ['wait "${pids[@]}"', 'kill "$watcher" 2>/dev/null']))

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
            yield from prepare_environment()
            # The plugin starts a task's other job sizes now, so their partitions are chosen at the same time as these (each a few round trips to Slurm)
            yield ndjson({'prepared': True})
            where = runner.where(data.get('time', '0-00:30'), data.get('cpus', 1), data.get('memory', '4G')) # the partitions depend on the jobs' time limit and resources
            args_paths = [f'{script_dir()}/task_{uuid.uuid4().hex}.json' for _ in args_list]
            # Every job's arguments in one archive and one command: written one by one over SFTP, each took about 3 round trips (6 to 7 s for 18 jobs)
            archive = io.BytesIO()

            with tarfile.open(fileobj=archive, mode='w:gz') as tar:
                for args, args_path in zip(args_list, args_paths):
                    add_to_archive(tar, posixpath.basename(args_path), json.dumps(args).encode())

            for _ in session.run_stream(f'tar -xzf - -C {shlex.quote(script_dir())}', archive.getvalue()):
                pass

            max_jobs = runner.max_parallel_jobs()

            # What follows "Waiting for 3 jobs", e.g. " on the shared partition", or nothing when they may start in any of several partitions
            where = f' on {where}' if where else ''

            if max_jobs and max_jobs < len(args_list): # shown, so a low limit is visible (it decides how many jobs run at once)
                where += f', at most {max_jobs} at a time (your Slurm job limit)'

            jobs = 'a job' if len(args_list) == 1 else f'{len(args_list)} jobs'
            yield ndjson({'step': f'Waiting for {jobs}{where}...', 'where': where})
            finished = [False] * len(args_list)
            output = [deque(maxlen=10) for _ in args_list] # each job's last lines that aren't messages (e.g. Slurm's "oom_kill event"), for errors

            # Results are read in other threads, a few at once, so each job counts as done when its result is ready, not when the ones before
            # it have been downloaded: one at a time, a few-MB preview each over a slow link, the bar lagged far behind the jobs.
            events = queue.Queue() # ('line', text), ('read', index, message) or ('end', error or None)
            readers = ThreadPoolExecutor(max_workers=RESULT_READERS)
            num_reading = 0

            def follow_jobs():
                try:
                    for line in session.run_stream(job_script(args_paths, max_jobs)):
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
    """
    Waits for the tile server to report where it listens, forwards 127.0.0.1:TILE_PORT to it, and waits until it responds. Yields progress.
    The wait runs on the cluster, in one command that streams what it sees: the output file every 0.5 s (cheap; the scheduler makes it when the
    job starts, and submit_tile_server deleted any earlier one), the job's state every 5 s (each a request to the scheduler, which may limit their
    rate). Checking both from here every 2 s, two SSH commands each time, saw the address up to
    about 3 s late; and once the job runs, Python takes 3 to 6 s more to load the tile server's libraries (from an NFS home), which the message
    now says.
    """

    output_path = shlex.quote(f'{script_dir()}/tile_server.out')
    # Each state line also keeps the command from outliving its SSH channel: printing to a closed channel ends it
    script = '\n'.join([
        'checks=0',
        'started=""',
        'while true; do',
        f'  set -- $(head -n 1 {output_path} 2>/dev/null)', # "hostname port"
        '  if [ $# -eq 2 ]; then echo "RR_READY $1 $2"; exit 0; fi',
        f'  if [ -z "$started" ] && [ -e {output_path} ]; then started=1; echo RR_STARTED; fi',
        '  if [ $((checks % 10)) -eq 0 ]; then',
        f'    state=$({runner.job_state_command(job_id)})',
        '    [ -n "$state" ] || { echo RR_ENDED; exit 0; }',
        '    echo "RR_STATE $state"',
        '  fi',
        '  checks=$((checks + 1))',
        '  sleep 0.5',
        'done'])
    address = None
    message = f'Waiting for tile server job {job_id} to start...' # already shown (ensure_tile_server)
    running = False
    node = '' # where it runs, once the scheduler has said

    with closing(session.run_stream(f'bash -c {shlex.quote(script)}')) as lines:
        for line in lines:
            kind, _, rest = line.partition(' ')

            if kind == 'RR_READY':
                address = rest.split()
                break

            if kind == 'RR_ENDED':
                raise RuntimeError(f'The tile server job {job_id} ended before starting. Its output:\n{job_output("tile_server.out")}')

            if kind == 'RR_STARTED':
                running = True
            elif kind == 'RR_STATE':
                state, _, state_node = rest.partition(' ')

                if state == 'RUNNING':
                    running, node = True, state_node.strip()

            if kind in ('RR_STARTED', 'RR_STATE'):
                where = f' on {node}' if node else ''
                text = f'Starting the tile server{where}...' if running else f'Waiting for tile server job {job_id} to start...'

                if text != message:
                    message = text
                    yield ndjson({'step': message})

    if not address:
        raise RuntimeError(f'Lost track of the tile server job {job_id} while it started')

    host, port = address
    yield ndjson({'step': f'Connecting to the tile server on {host}...'})
    tile_forward.point_to(session, host, int(port))

    for _ in range(60):
        if tile_server_answers():
            break

        time.sleep(1)
    else:
        raise RuntimeError(f'The tile server on {host} did not respond. Its output:\n{job_output("tile_server.out")}')

    yield ndjson({'tile_server': True, 'job_id': job_id, 'host': host})

def ensure_tile_server():
    """Connects to the tile server job if one is queued or running (e.g. after logging in again), otherwise starts one. Yields progress."""

    if tile_job['id'] and runner.job_state(tile_job['id']):
        if tile_server_answers(): # already connected and answering through the tile port: nothing to do
            yield ndjson({'tile_server': True, 'job_id': tile_job['id']})
        else:
            yield from connect_tile_server(tile_job['id'])

        return

    yield from prepare_environment() # also writes the token tile_server.py checks
    job_id = runner.submit_tile_server(script_dir(), f'exec {VENV_PYTHON} -u tile_server.py', f'0-{tile_job["hours"]:02d}:00')
    tile_job['id'] = job_id
    yield ndjson({'step': f'Waiting for tile server job {job_id} to start...', 'job_id': job_id})

    try:
        yield from connect_tile_server(job_id)
    except RuntimeError:
        prepared.clear() # e.g. its script, environment or token is gone from the cluster, so the next start prepares it again
        raise

def process_alive(pid):
    """Whether a local process is still running (Windows: os.kill can't test that, since its signal 0 is Ctrl+C)."""

    if sys.platform == 'win32':
        import ctypes

        handle = ctypes.windll.kernel32.OpenProcess(0x1000, False, pid) # PROCESS_QUERY_LIMITED_INFORMATION

        if not handle:
            return False

        code = ctypes.c_ulong()
        ctypes.windll.kernel32.GetExitCodeProcess(handle, ctypes.byref(code))
        ctypes.windll.kernel32.CloseHandle(handle)

        return code.value == 259 # STILL_ACTIVE

    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError: # running, as another user
        return True

    return True

def qgis_watch():
    """
    Logs out (cancelling the jobs) and exits when the QGIS that started the gateway is gone, e.g. after a crash: otherwise the gateway would keep
    the SSH connection open, and the tile server and tasks running.
    """

    parent = int(os.environ.get('REMOTERASTER_PARENT_PID') or 0)

    if not parent:
        return

    while process_alive(parent):
        time.sleep(5)

    print(f'{time.strftime("%H:%M:%S")} QGIS (process {parent}) is gone: logging out and exiting', flush=True)

    try:
        close_session()
    finally:
        os._exit(0)

threading.Thread(target=qgis_watch, daemon=True).start()

def set_tile_hours(hours):
    """The time limit, in hours (1 to 8), of the tile server job started next."""

    tile_job['hours'] = min(8, max(1, int(hours)))

@app.post('/tile_server/start')
async def tile_server_start(request: Request):
    """
    Makes sure the display tile server is running and reachable at 127.0.0.1:TILE_PORT. Takes {'hours'}: the time limit of a job started now (a
    running one keeps its own). Streams NDJSON progress, ending in {'tile_server': true} or {'error'}. Only the plugin starts it, when the user
    chooses a job length: nothing holds cluster resources until they ask for them.
    """

    data = await request.json() if await request.body() else {}

    if data.get('hours'):
        set_tile_hours(data['hours'])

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

    return {**job_status, 'job_id': tile_job['id']}
