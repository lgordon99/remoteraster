"""
The plugin's local runtime for the SSH gateway (gateway/gateway.py): a standalone Python matching QGIS's version, uv, and a virtual environment with the
gateway's packages, all in ~/.remoteraster_runtime; and starting and stopping the gateway process.
Adapted from RemoteRaster's server.py, itself adapted from the python_manager, uv_manager and venv_manager of the QGIS plugins GeoAI & AI-Segmentation
(https://github.com/TerraLabAI/QGIS_AI-Segmentation).
"""

# IMPORTS #
from qgis.core import Qgis, QgsBlockingNetworkRequest, QgsMessageLog
from qgis.PyQt.QtCore import QUrl
from qgis.PyQt.QtNetwork import QNetworkRequest
import os
import platform
import requests
import shutil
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
PACKAGES = ['fastapi', 'uvicorn', 'paramiko', 'requests']
INSTALL_VERSION = '1' # bump to reinstall the packages
HOST = '127.0.0.1'
GATEWAY_PORT = 9100
TILE_PORT = 9101
GATEWAY_LOG_PATH = os.path.join(CACHE_DIR, 'gateway.log') # the gateway's output (uvicorn's request log and any tracebacks), replaced at each start
GATEWAY_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'gateway')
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
    dest_dir = os.path.realpath(dest_dir)
    use_filter = sys.version_info >= (3, 12)

    for member in tar.getmembers():
        member_path = os.path.realpath(os.path.join(dest_dir, member.name))

        if not member_path.startswith(dest_dir + os.sep) and member_path != dest_dir:
            raise ValueError(f'Attempted path traversal in tar archive: {member.name}')
        if not use_filter and (member.issym() or member.islnk()):
            raise ValueError(f'Refusing symlink/hardlink in tar archive: {member.name}')

        if use_filter:
            tar.extract(member, dest_dir, filter='data')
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

    result = subprocess.run([venv_python(), '-c', f'import {", ".join(PACKAGES)}'], capture_output=True, text=True, timeout=600, env=_get_clean_env(), **_get_subprocess_kwargs())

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

def gateway_running():
    return gateway_process is not None and gateway_process.poll() is None

def start_gateway(token):
    """Starts the gateway (uvicorn) and waits until it answers. Returns (ok, message)."""

    global gateway_process

    if gateway_running():
        return True, 'The gateway is already running'

    try: # one left by an earlier QGIS (e.g. one that crashed) holds the port, with a token this QGIS doesn't know (tokens are never saved): stopped
        if 'RemoteRaster' in requests.get(f'http://{HOST}:{GATEWAY_PORT}/', timeout=2).json().get('status', ''):
            log('Stopping a gateway left running by an earlier QGIS')
            requests.post(f'http://{HOST}:{GATEWAY_PORT}/shutdown', timeout=5)
            deadline = time.time() + 40 # its shutdown cancels its jobs over SSH first

            while time.time() < deadline:
                try:
                    requests.get(f'http://{HOST}:{GATEWAY_PORT}/', timeout=1)
                except requests.ConnectionError: # the port is free
                    break

                time.sleep(0.5)
            else:
                return False, f'A gateway left running by an earlier QGIS holds port {GATEWAY_PORT} and did not stop'
    except Exception:
        pass

    command = [venv_python(), '-m', 'uvicorn', 'gateway:app', '--host', HOST, '--port', str(GATEWAY_PORT),
               '--timeout-graceful-shutdown', '2'] # its shutdown handler cancels the jobs; without a limit uvicorn waits for open streams and is killed first
    env = {**_get_clean_env(), 'RR_TOKEN': token, 'RR_TILE_PORT': str(TILE_PORT)}
    log(f'Starting the gateway: {" ".join(command)} (cwd={GATEWAY_DIR})')
    with open(GATEWAY_LOG_PATH, 'wb') as log_file: # the child keeps its own copy of the handle
        gateway_process = subprocess.Popen(command, cwd=GATEWAY_DIR, env=env, stdout=log_file, stderr=subprocess.STDOUT, **_get_subprocess_kwargs())
    deadline = time.time() + 60
    error = 'it did not answer'

    while time.time() < deadline:
        if gateway_process.poll() is not None:
            error = f'it exited with status {gateway_process.returncode}'
            break

        try:
            if requests.get(f'http://{HOST}:{GATEWAY_PORT}/', timeout=2).ok:
                return True, 'The gateway is running'
        except Exception as e:
            error = str(e)

        time.sleep(0.3)

    stop_gateway()

    return False, f'The gateway did not start: {error}'

def stop_gateway():
    """Stops the gateway process; its shutdown handler cancels the jobs and closes the SSH connection first."""

    global gateway_process

    if gateway_process is not None and gateway_process.poll() is None:
        gateway_process.terminate()

        try:
            gateway_process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            gateway_process.kill()
            gateway_process.wait(timeout=5)

    gateway_process = None
