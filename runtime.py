"""
The plugin's local runtime for the SSH gateway (gateway/gateway.py): a standalone Python matching QGIS's version, uv, and a virtual environment with the
gateway's packages, all in ~/.remoteraster_runtime; and starting and stopping the gateway process.
Adapted from GeoLABEL's server.py, itself adapted from the python_manager, uv_manager and venv_manager of the QGIS plugins GeoAI & AI-Segmentation
(https://github.com/TerraLabAI/QGIS_AI-Segmentation).
"""

# IMPORTS #
from qgis.core import Qgis, QgsBlockingNetworkRequest, QgsMessageLog
from qgis.PyQt.QtCore import QUrl
from qgis.PyQt.QtNetwork import QNetworkRequest
import json
import os
import platform
import requests
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import zipfile

# GLOBAL #
CACHE_DIR = os.environ.get('REMOTERASTER_CACHE_DIR') or os.path.expanduser(os.path.join('~', '.remoteraster_runtime'))
PYTHON_DIR = os.path.join(CACHE_DIR, 'python')
RELEASE_TAG = '20241219' # release tag from python-build-standalone
PYTHON_VERSIONS = {(3, 9): '3.9.21', (3, 10): '3.10.16', (3, 11): '3.11.11', (3, 12): '3.12.8', (3, 13): '3.13.1'} # latest patch versions in that release
PYTHON_FULL_VERSION = PYTHON_VERSIONS.get(sys.version_info[:2], PYTHON_VERSIONS[(3, 13)]) # QGIS's Python version
STANDALONE_PYTHON_EXECUTABLE_PATH = os.path.join(PYTHON_DIR, 'python', 'python.exe') if sys.platform == 'win32' else os.path.join(PYTHON_DIR, 'python', 'bin', 'python3')
UV_DIR = os.path.join(CACHE_DIR, 'uv')
UV_VERSION = '0.10.6'
UV_EXECUTABLE_PATH = os.path.join(UV_DIR, 'uv.exe') if sys.platform == 'win32' else os.path.join(UV_DIR, 'uv')
VENV_DIR = os.path.join(CACHE_DIR, 'gateway_venv')
PACKAGES = ['fastapi>=0.150', 'uvicorn', 'paramiko', 'requests']
INSTALL_VERSION = '2' # bump to reinstall the packages (2: FastAPI 0.150 or later, for the gateway's telemetry option)
HOST = '127.0.0.1'
# The ports tried first: a port another program holds is skipped for the next one up (only RemoteRaster's own gateways are ever stopped)
GATEWAY_PORT = 2000
TILE_PORT = 3000
PORT_TRIES = 20 # ports tried from each, so a machine where none can be listened on gets an error rather than a long search
GATEWAY_LOG_PATH = os.path.join(CACHE_DIR, 'gateway.log') # the gateway's output (uvicorn's request log and any tracebacks), replaced at each start
GATEWAY_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'gateway')
GATEWAY_RECORDS_DIR = os.path.join(CACHE_DIR, 'gateways') # <pid>.json for each running gateway, with its ports, so another QGIS can find it
gateway_process = None

# FUNCTIONS #
def log(message, level=Qgis.Info):
    QgsMessageLog.logMessage(message, 'RemoteRaster', level=level)

def download_url_to_temp(url, suffix, not_found_message):
    """Download a URL to a temporary file.
    Returns:
        (True, temp_path) on success, or (False, error_message) on failure.
        Caller must delete temp_path when done.
    """

    file_descriptor_num, temp_path = tempfile.mkstemp(suffix=suffix)  # creates an empty temporary file with a unique name
    os.close(file_descriptor_num)

    try:
        request = QgsBlockingNetworkRequest()
        err = request.get(QNetworkRequest(QUrl(url)))

        if err != QgsBlockingNetworkRequest.NoError:
            error_msg = request.errorMessage()

            if '404' in error_msg or 'Not Found' in error_msg:
                error_msg = not_found_message
            else:
                error_msg = f'Download failed: {error_msg}'

            log(error_msg, Qgis.Critical)
            os.remove(temp_path)
            return False, error_msg

        content = request.reply().content()

        with open(temp_path, 'wb') as f:
            f.write(content.data())

        log(f'Download complete ({len(content) / (1024 * 1024):.1f} MB)', Qgis.Info)
        return True, temp_path
    except Exception as e:
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass

        error_msg = f'Download failed: {e}'
        log(error_msg, Qgis.Critical)
        return False, error_msg

def _safe_extract_tar(tar, dest_dir):
    """
    Extracts a tar archive, refusing members that would land outside dest_dir, and links that point outside it or to absolute paths. Links inside it
    are allowed: the standalone Python's archive has about a thousand (e.g. bin/2to3 → 2to3-3.10, share/terminfo/1/1178 → ../a/adm1178).
    The checks are done here rather than by tarfile's 'data' filter, whose early versions (in some security updates of Python 3.8-3.11) resolved
    a link's target from the wrong folder and so refused the terminfo links as pointing outside the destination.
    """

    dest_dir = os.path.realpath(dest_dir)

    def inside(path):
        return path == dest_dir or path.startswith(dest_dir + os.sep)

    for member in tar.getmembers():
        member_path = os.path.realpath(os.path.join(dest_dir, member.name))

        if not inside(member_path):
            raise ValueError(f'Attempted path traversal in tar archive: {member.name}')

        if member.issym() or member.islnk():
            if os.path.isabs(member.linkname):
                raise ValueError(f'Refusing a link to an absolute path in tar archive: {member.name} → {member.linkname}')

            # a symbolic link's target is relative to its own folder; a hard link's to the archive's root
            base = os.path.dirname(os.path.join(dest_dir, member.name)) if member.issym() else dest_dir

            if not inside(os.path.realpath(os.path.join(base, member.linkname))):
                raise ValueError(f'Refusing a link out of the archive in tar archive: {member.name} → {member.linkname}')

        if member.isdev(): # device files have no place in a Python install
            raise ValueError(f'Refusing a device file in tar archive: {member.name}')

        if hasattr(tarfile, 'fully_trusted_filter'): # checked above; without a filter, Python 3.14 applies 'data' by default
            tar.extract(member, dest_dir, filter='fully_trusted')
        else:
            tar.extract(member, dest_dir)

def _safe_extract_zip(zip_file, dest_dir):
    dest_dir = os.path.realpath(dest_dir)

    for member in zip_file.namelist():
        member_path = os.path.realpath(os.path.join(dest_dir, member))

        if not member_path.startswith(dest_dir + os.sep) and member_path != dest_dir:
            raise ValueError(f'Attempted path traversal in zip archive: {member}')

        zip_file.extract(member, dest_dir)

def _get_subprocess_kwargs():
    if sys.platform == 'win32':
        startupinfo = subprocess.STARTUPINFO()
        startupinfo.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        startupinfo.wShowWindow = subprocess.SW_HIDE

        return {'startupinfo': startupinfo}
    else:
        return {}

def _get_clean_env():
    env = os.environ.copy() # copies the current environment

    # removes QGIS/venv environment variables that would hijack the Python interpreter
    for var in list(env):
        if var.upper().startswith('PYTHON'):
            env.pop(var, None)

    for var in ('VIRTUAL_ENV', 'QGIS_PREFIX_PATH', 'QGIS_PLUGINPATH', 'GDAL_DATA', 'PROJ_LIB', 'PROJ_DATA'):
        env.pop(var, None)

    env['PYTHONIOENCODING'] = 'utf-8' # ensures correct encoding for Python

    return env

def download_standalone_python(progress_callback):
    if os.path.exists(STANDALONE_PYTHON_EXECUTABLE_PATH):
        log('Standalone Python already exists', Qgis.Info)

        return True, 'Standalone Python already installed'
    else:
        system = sys.platform
        machine = platform.machine().lower()

        if system == 'darwin': # MacOS
            if machine in ('arm64', 'aarch64'): # Apple Silicon
                platform_name = 'aarch64-apple-darwin'
            else:
                platform_name = 'x86_64-apple-darwin' # Intel
        elif system == 'win32': # Windows
            platform_name = 'x86_64-pc-windows-msvc'
        elif machine in ('arm64', 'aarch64'): # ARM Linux
            platform_name = 'aarch64-unknown-linux-gnu'
        else: # Intel Linux
            platform_name = 'x86_64-unknown-linux-gnu'

        filename = f'cpython-{PYTHON_FULL_VERSION}+{RELEASE_TAG}-{platform_name}-install_only.tar.gz'
        url = f'https://github.com/astral-sh/python-build-standalone/releases/download/{RELEASE_TAG}/{filename}'

        log(f'Downloading Python {PYTHON_FULL_VERSION} from: {url}', Qgis.Info)

        progress_callback(0, f'Downloading Python {PYTHON_FULL_VERSION}...')

        ok, temp_path = download_url_to_temp(url, suffix='.tar.gz', not_found_message=f'Python {PYTHON_FULL_VERSION} not available for this platform.',)

        if not ok:
            return False, temp_path

        try:
            progress_callback(10, f'Extracting Python {PYTHON_FULL_VERSION}...')

            if os.path.exists(PYTHON_DIR):
                shutil.rmtree(PYTHON_DIR)

            os.makedirs(PYTHON_DIR, exist_ok=True)

            with tarfile.open(temp_path, 'r:gz') as tar:
                _safe_extract_tar(tar, PYTHON_DIR)

            progress_callback(20, f'Verifying Python {PYTHON_FULL_VERSION} installation...')

            success, verify_msg = verify_standalone_python()

            if success:
                log('Standalone Python installed successfully', Qgis.Success)
                return True, f'Python {PYTHON_FULL_VERSION} installed successfully'
            else:
                return False, f'Verification failed: {verify_msg}'
        finally:
            if os.path.exists(temp_path):
                try:
                    os.remove(temp_path)
                except OSError:
                    pass

def verify_standalone_python():
    if not os.path.exists(STANDALONE_PYTHON_EXECUTABLE_PATH):
        return False, f'Python executable not found at {STANDALONE_PYTHON_EXECUTABLE_PATH}'

    if sys.platform != 'win32':
        try:
            os.chmod(STANDALONE_PYTHON_EXECUTABLE_PATH, stat.S_IRWXU | stat.S_IRGRP | stat.S_IXGRP | stat.S_IROTH | stat.S_IXOTH)
        except OSError:
            pass

    result = subprocess.run(
        [STANDALONE_PYTHON_EXECUTABLE_PATH, '-c', 'import sys; print(sys.version)'],
        capture_output=True,
        text=True,
        timeout=30,
        env=_get_clean_env(),
        **_get_subprocess_kwargs()
    )

    if result.returncode == 0:
        version_output = result.stdout.strip().split()[0]
        expected_prefix = '.'.join(PYTHON_FULL_VERSION.split('.')[:2])

        if not version_output.startswith(expected_prefix):
            msg = f'Version mismatch: downloaded {version_output}, expected {PYTHON_FULL_VERSION}'
            log(msg, Qgis.Warning)
            return False, msg

        log(f'Verified standalone Python: {version_output}', Qgis.Success)

        return True, f'standalone Python {version_output} verified'
    else:
        error = result.stderr or 'Unknown error'
        log(f'Python verification failed: {error}', Qgis.Warning)

        return False, f'Verification failed: {error[:100]}'

def uv_exists():
    return os.path.exists(UV_EXECUTABLE_PATH)

def download_uv(progress_callback):
    if uv_exists():
        log('uv already exists')
        return True, 'uv already installed'

    system = sys.platform
    machine = platform.machine().lower()

    if system == 'darwin': # MacOS
        if machine in ('arm64', 'aarch64'): # Apple Silicon
            platform_name = 'aarch64-apple-darwin'
            extension = '.tar.gz'
        else: # Intel
            platform_name = 'x86_64-apple-darwin'
            extension = '.tar.gz'
    elif system == 'win32': # Windows
        platform_name = 'x86_64-pc-windows-msvc'
        extension = '.zip'
    elif machine in ('arm64', 'aarch64'): # ARM Linux
        platform_name = 'aarch64-unknown-linux-gnu'
        extension = '.tar.gz'
    else: # Intel Linux
        platform_name = 'x86_64-unknown-linux-gnu'
        extension = '.tar.gz'

    url = f'https://github.com/astral-sh/uv/releases/download/{UV_VERSION}/uv-{platform_name}{extension}'
    log(f'Downloading uv {UV_VERSION} from {url}')

    progress_callback(30, f'Downloading uv {UV_VERSION}...')

    ok, temp_path = download_url_to_temp(url, suffix=extension, not_found_message=f'uv {UV_VERSION} not available for this platform.')

    if not ok:
        return False, temp_path

    progress_callback(40, 'Extracting uv...')

    if os.path.exists(UV_DIR):
        shutil.rmtree(UV_DIR)

    os.makedirs(UV_DIR, exist_ok=True)
    extract_dir = tempfile.mkdtemp()

    try:
        if temp_path.endswith('.zip'):
            with zipfile.ZipFile(temp_path, 'r') as z:
                _safe_extract_zip(z, extract_dir)
        else:
            with tarfile.open(temp_path, 'r:gz') as tar:
                _safe_extract_tar(tar, extract_dir)

        uv_binary_name = 'uv.exe' if sys.platform == 'win32' else 'uv'
        uv_binary = _find_file_in_dir(extract_dir, uv_binary_name)

        if uv_binary is None:
            return False, 'uv binary not found in archive'

        shutil.copy2(uv_binary, UV_EXECUTABLE_PATH)

        if sys.platform != 'win32':
            os.chmod(UV_EXECUTABLE_PATH, stat.S_IRWXU | stat.S_IRGRP | stat.S_IXGRP | stat.S_IROTH | stat.S_IXOTH)
    finally:
        shutil.rmtree(extract_dir, ignore_errors=True)

        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except OSError:
                pass

    progress_callback(50, 'Verifying uv installation...')

    success, verify_msg = verify_uv()

    if success:
        log('uv installed successfully', Qgis.Success)

        return True, f'uv {UV_VERSION} installed successfully'

    shutil.rmtree(UV_DIR, ignore_errors=True)

    return False, f'Verification failed: {verify_msg}'

def _find_file_in_dir(directory, filename):
    for root, _dirs, files in os.walk(directory):
        if filename in files:
            return os.path.join(root, filename)

    return None

def verify_uv():
    if not os.path.exists(UV_EXECUTABLE_PATH):
        return False, f'uv not found at {UV_EXECUTABLE_PATH}'

    env = os.environ.copy()
    env.pop('PYTHONPATH', None)
    env.pop('PYTHONHOME', None)
    kwargs = {}

    if sys.platform == 'win32':
        kwargs['creationflags'] = subprocess.CREATE_NO_WINDOW

    result = subprocess.run(
        [UV_EXECUTABLE_PATH, '--version'],
        capture_output=True,
        text=True,
        timeout=30,
        env=env,
        **kwargs
    )

    if result.returncode == 0:
        version_output = result.stdout.strip()
        log(f'Verified uv: {version_output}', Qgis.Success)
        return True, version_output

    error = result.stderr or 'Unknown error'
    log(f'uv verification failed: {error}', Qgis.Warning)

    return False, f'Verification failed: {error[:100]}'

def venv_python():
    return os.path.join(VENV_DIR, 'Scripts', 'python.exe') if sys.platform == 'win32' else os.path.join(VENV_DIR, 'bin', 'python3')

def environment_ready():
    """Whether the gateway's environment is installed and current."""

    try:
        with open(os.path.join(VENV_DIR, 'install_version.txt')) as f:
            if f.read().strip() != INSTALL_VERSION:
                return False
    except OSError:
        return False

    modules = [package.split('>')[0].split('=')[0].split('<')[0] for package in PACKAGES] # 'fastapi>=0.150' imports as fastapi
    result = subprocess.run([venv_python(), '-c', f'import {", ".join(modules)}'], capture_output=True, text=True, timeout=600, env=_get_clean_env(), **_get_subprocess_kwargs())

    return result.returncode == 0

def install_environment(progress_callback):
    """Downloads Python and uv if needed, creates the gateway's virtual environment and installs its packages. Returns (ok, message)."""

    for step in (download_standalone_python, download_uv):
        ok, message = step(progress_callback)

        if not ok:
            return False, message

    progress_callback(60, 'Creating the gateway environment...')
    shutil.rmtree(VENV_DIR, ignore_errors=True)
    os.makedirs(CACHE_DIR, exist_ok=True)

    for command, label, progress in (([UV_EXECUTABLE_PATH, 'venv', '--python', STANDALONE_PYTHON_EXECUTABLE_PATH, VENV_DIR], 'Creating the gateway environment...', 60),
                                     ([UV_EXECUTABLE_PATH, 'pip', 'install', '--compile-bytecode', '--python', venv_python(), *PACKAGES], 'Installing the gateway packages...', 75)):
        progress_callback(progress, label)
        result = subprocess.run(command, capture_output=True, text=True, timeout=3600, env=_get_clean_env(), **_get_subprocess_kwargs())

        if result.returncode != 0:
            error = (result.stderr or result.stdout or 'Unknown error').strip()
            log(f'{label} failed: {error}', Qgis.Critical)
            shutil.rmtree(VENV_DIR, ignore_errors=True)
            return False, f'{label.rstrip(".")} failed: {error[:300]}'

    with open(os.path.join(VENV_DIR, 'install_version.txt'), 'w') as f:
        f.write(INSTALL_VERSION)

    progress_callback(100, 'Gateway environment ready')

    return True, 'Gateway environment ready'

gateway_port = GATEWAY_PORT # the ports in use, chosen by start_gateway
tile_port = TILE_PORT
hosted_url = None # the address of RemoteRaster's gateway when another plugin's gateway hosts it (e.g. GeoLABEL's); None: its own, at gateway_port
token = '' # the gateway's secret: in file and tile URLs, and sent with every other request (client.py); set by the plugin

def gateway_running():
    return gateway_process is not None and gateway_process.poll() is None

def start_gateway(token):
    """Starts the gateway (uvicorn) on the first free port from GATEWAY_PORT, with the first free tile port from TILE_PORT, and waits until it answers. Returns (ok, message)."""

    global gateway_process, gateway_port, tile_port

    if gateway_running():
        return True, 'The gateway is already running'

    # Another QGIS's gateway has a token this one doesn't know (tokens are never saved). One still in use there (its QGIS open, logged in) is left
    # alone, since stopping it would cancel its jobs, and two gateways would cancel each other's jobs by name: this QGIS waits until it's logged out or
    # closed. Any other (e.g. left by a QGIS that crashed, or not logged in) is stopped, freeing its ports. They're found from their records
    for record in _gateway_records():
        port = record.get('port')

        try:
            other = requests.get(f'http://{HOST}:{port}/', timeout=2).json()
        except Exception:
            other = {}

        if not isinstance(other, dict) or 'RemoteRaster' not in str(other.get('status', '')): # gone, or its process ID now belongs to another program
            _remove_gateway_record(record['pid'])
            continue

        if other.get('qgis_open') and other.get('logged_in'):
            return False, 'RemoteRaster is in use in another QGIS window. Disconnect there, or close that QGIS, to use it here.'

        log(f'Stopping a gateway on port {port} not in use by another QGIS')

        try:
            requests.post(f'http://{HOST}:{port}/shutdown', timeout=5)
        except requests.RequestException:
            pass

        deadline = time.time() + 40 # its shutdown cancels its jobs over SSH first

        while time.time() < deadline and _alive(record['pid']):
            time.sleep(0.5)

        _remove_gateway_record(record['pid'])

    free_gateway_port, free_tile_port = _first_free_port(GATEWAY_PORT), _first_free_port(TILE_PORT)

    if free_gateway_port is None or free_tile_port is None:
        first = GATEWAY_PORT if free_gateway_port is None else TILE_PORT
        return False, f'Ports {first} to {first + PORT_TRIES - 1} are all in use by other programs'

    gateway_port, tile_port = free_gateway_port, free_tile_port

    command = [venv_python(), '-m', 'uvicorn', 'gateway:app', '--host', HOST, '--port', str(gateway_port),
               '--timeout-graceful-shutdown', '2'] # its shutdown handler cancels the jobs; without a limit uvicorn waits for open streams and is killed first
    env = {**_get_clean_env(), 'REMOTERASTER_TOKEN': token, 'REMOTERASTER_TILE_PORT': str(tile_port), 'REMOTERASTER_PARENT_PID': str(os.getpid())} # the gateway exits when QGIS does
    log(f'Starting the gateway: {" ".join(command)} (cwd={GATEWAY_DIR}, tile port {tile_port})')
    with open(GATEWAY_LOG_PATH, 'wb') as log_file: # the child keeps its own copy of the handle
        gateway_process = subprocess.Popen(command, cwd=GATEWAY_DIR, env=env, stdout=log_file, stderr=subprocess.STDOUT, **_get_subprocess_kwargs())
    deadline = time.time() + 60
    error = 'it did not answer'

    while time.time() < deadline:
        if gateway_process.poll() is not None:
            error = f'it exited with status {gateway_process.returncode} (see {GATEWAY_LOG_PATH})'
            break

        try:
            if requests.get(f'http://{HOST}:{gateway_port}/', timeout=2).ok:
                _write_gateway_record(gateway_process.pid)

                return True, f'The gateway is running on port {gateway_port}, with tiles on port {tile_port}'
        except Exception as e:
            error = str(e)

        time.sleep(0.3)

    stop_gateway()

    return False, f'The gateway did not start: {error}'

def _gateway_records():
    """The records of running gateways (see GATEWAY_RECORDS_DIR); those of processes that have ended (e.g. a gateway that exited with its QGIS) are deleted."""

    records = []

    for name in os.listdir(GATEWAY_RECORDS_DIR) if os.path.isdir(GATEWAY_RECORDS_DIR) else []:
        try:
            with open(os.path.join(GATEWAY_RECORDS_DIR, name)) as f:
                record = json.load(f)

            pid = int(record['pid'])
        except (OSError, ValueError, KeyError, TypeError):
            continue

        if _alive(pid):
            records.append(record)
        else:
            _remove_gateway_record(pid)

    return records

def _write_gateway_record(pid):
    os.makedirs(GATEWAY_RECORDS_DIR, exist_ok=True)

    with open(os.path.join(GATEWAY_RECORDS_DIR, f'{pid}.json'), 'w') as f:
        json.dump({'pid': pid, 'port': gateway_port, 'tile_port': tile_port, 'qgis_pid': os.getpid()}, f)

def _remove_gateway_record(pid):
    try:
        os.remove(os.path.join(GATEWAY_RECORDS_DIR, f'{pid}.json'))
    except OSError:
        pass

def free_tile_port():
    """A free local port for the tile tunnel of a gateway hosted by another plugin (its own gateway, if running, holds another)."""

    return _first_free_port(TILE_PORT)

def _first_free_port(first):
    """The first port from `first` that can be listened on, after stopping any RemoteRaster gateway that holds it; ports other programs hold are skipped."""

    for port in range(first, first + PORT_TRIES):
        if _port_free(port):
            return port

        pids = _listening_pids(port)

        if pids and all(_is_gateway(pid) for pid in pids): # e.g. one that didn't answer /shutdown, or one without a record (from before records)
            try:
                other = requests.get(f'http://{HOST}:{port}/', timeout=2).json()
            except Exception:
                other = {}

            if isinstance(other, dict) and other.get('qgis_open') and other.get('logged_in'): # in use by another QGIS: its jobs would be cancelled
                continue

            log(f'Stopping a gateway that holds port {port}')
            _stop_processes(pids)

            if _port_free(port):
                return port

    return None

def _port_free(port):
    """Whether a local port can be listened on, tested the way the gateway listens (SO_REUSEADDR on POSIX, as uvicorn and socket.create_server set it)."""

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        if sys.platform != 'win32': # on Windows it would allow taking a port in use
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

        try:
            probe.bind((HOST, port))
        except OSError:
            return False

    return True

def _listening_pids(port):
    """The IDs of the processes listening on a local port (empty if unknown)."""

    pids = set()

    try:
        if sys.platform == 'win32':
            out = subprocess.check_output(['netstat', '-ano', '-p', 'tcp'], text=True, stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)

            for line in out.splitlines():
                parts = line.split()

                if len(parts) >= 5 and parts[0].upper() == 'TCP' and parts[3].upper() == 'LISTENING' and parts[1].endswith(f':{port}'):
                    pids.add(int(parts[-1]))
        else:
            try:
                out = subprocess.check_output(['lsof', '-ti', f'tcp:{port}', '-sTCP:LISTEN'], text=True, stderr=subprocess.DEVNULL)
            except FileNotFoundError: # Linux without lsof
                out = subprocess.check_output(['fuser', f'{port}/tcp'], text=True, stderr=subprocess.STDOUT).replace(':', ' ')

            pids.update(int(pid) for pid in out.split() if pid.isdigit())
    except (subprocess.CalledProcessError, FileNotFoundError):
        pass

    pids.discard(os.getpid())

    return pids

def _is_gateway(pid):
    """Whether a process is a RemoteRaster gateway: uvicorn serving gateway:app with this plugin's Python environment."""

    try:
        if sys.platform == 'win32':
            command = subprocess.check_output(['powershell', '-NoProfile', '-Command', f'(Get-CimInstance Win32_Process -Filter "ProcessId={pid}").CommandLine'],
                                              text=True, stderr=subprocess.DEVNULL, creationflags=subprocess.CREATE_NO_WINDOW)
        else:
            command = subprocess.check_output(['ps', '-o', 'command=', '-p', str(pid)], text=True, stderr=subprocess.DEVNULL)
    except (subprocess.CalledProcessError, FileNotFoundError):
        return False

    return 'gateway:app' in command and os.path.normcase(VENV_DIR) in os.path.normcase(command)

def _stop_processes(pids):
    """Stops processes: asked first (SIGTERM, so a gateway cancels its jobs), then forced after 3 s. On Windows they're forced at once (taskkill /F)."""

    for pid in pids:
        try:
            if sys.platform == 'win32':
                subprocess.run(['taskkill', '/PID', str(pid), '/F'], capture_output=True, creationflags=subprocess.CREATE_NO_WINDOW)
            else:
                os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            pass

    if sys.platform == 'win32':
        return

    deadline = time.time() + 3

    while time.time() < deadline and any(_alive(pid) for pid in pids):
        time.sleep(0.1)

    for pid in pids:
        if _alive(pid):
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass

def _alive(pid):
    """Whether a process is running (on Windows not with os.kill, whose signal 0 is Ctrl+C)."""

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
    except PermissionError: # someone else's
        return True

    return True

def stop_gateway():
    """
    Stops the gateway process; its shutdown handler cancels the jobs and closes the SSH connection first, a second try after the plugin's /logout.
    Not on Windows, where terminate() ends it at once: if that logout failed, its jobs end at their time limit, or are cancelled by name when a later
    gateway logs out (cancel_named).
    """

    global gateway_process

    if gateway_process is not None and gateway_process.poll() is None:
        gateway_process.terminate()

        try:
            gateway_process.wait(timeout=40) # its shutdown cancels its jobs over SSH first, as for /shutdown
        except subprocess.TimeoutExpired:
            gateway_process.kill()
            gateway_process.wait(timeout=5)

    if gateway_process is not None:
        _remove_gateway_record(gateway_process.pid)

    gateway_process = None
