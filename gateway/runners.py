"""
How the gateway runs work on the remote machine. Everything specific to the scheduler lives here, so the rest of the gateway doesn't change between them.
SlurmRunner submits Slurm jobs. A runner for machines without a scheduler (processes started directly over SSH) can implement the same methods.
"""

# IMPORTS #
import shlex

# CLASSES #
class Runner:
    """The methods every runner provides. `session` is the gateway's SSH session (its run() executes a shell command on the remote machine)."""

    name = ''

    def __init__(self, session):
        self.session = session

    def prepare(self):
        """Called before work is started; returns a short description of where it runs, for messages (e.g. 'the shared partition')."""

        raise NotImplementedError

    def task_command(self, command, cpus, memory, time_limit, job_name):
        """A shell command that runs `command` (one task) with these resources; its output is the task's output."""

        raise NotImplementedError

    def submit_tile_server(self, script_dir, command):
        """Starts the tile server (`command`, run in script_dir, writing its output to script_dir/tile_server.out). Returns its job ID."""

        raise NotImplementedError

    def job_state(self, job_id):
        """The job's state (e.g. 'PENDING', 'RUNNING'), or '' once it has ended."""

        raise NotImplementedError

    def job_status(self, job_id):
        """{'running', 'state', 'time_left_s' (None without a time limit), 'where'} for the plugin's status line, or {'running': False} once it has ended."""

        raise NotImplementedError

    def cancel(self, job_ids):
        """Stops jobs, ignoring ones that have already ended."""

        raise NotImplementedError

class SlurmRunner(Runner):
    """Runs tasks as Slurm job steps (srun) and the tile server as a batch job (sbatch), on the default partition."""

    name = 'slurm'
    TILE_SERVER_RESOURCES = '-n 1 -c 1 --mem 4G -t 0-08:00' # restarted by the gateway's monitor when the time limit ends it

    def __init__(self, session):
        super().__init__(session)
        self.partition = None

    @staticmethod
    def available(session):
        return bool(session.run('command -v sbatch || true').strip())

    def prepare(self):
        if not self.partition:
            self.partition = self.session.run(r'''
            # Prefer the default (*) partition
            PART=$(sinfo -h -o "%P" | awk '/\*$/ {gsub(/\*$/,""); if ($0 !~ /requeue/) {print; exit}}')
            # Else: first partition without GPUs
            [ -n "$PART" ] || PART=$(sinfo -h -o "%P %G" | awk '$2 == "(null)" {gsub(/\*$/,"",$1); if ($1 !~ /requeue/) {print $1; exit}}')
            printf '%s' "$PART"
            ''').strip()

            if not self.partition:
                raise RuntimeError('No Slurm partition found')

        return f'the {self.partition} partition'

    def task_command(self, command, cpus, memory, time_limit, job_name):
        return (f'srun -p {shlex.quote(self.partition)} -n 1 -c {int(cpus)} --mem {shlex.quote(memory)} -t {shlex.quote(time_limit)} '
                f'--job-name {shlex.quote(job_name)} {command}')

    def submit_tile_server(self, script_dir, command):
        return self.session.run(f'cd {shlex.quote(script_dir)} && rm -f tile_server.out && sbatch --parsable -p {shlex.quote(self.partition)} {self.TILE_SERVER_RESOURCES} '
                                f'-J remoteraster_tile_server -o tile_server.out --wrap {shlex.quote(command)}').strip().split(';')[0]

    def job_state(self, job_id):
        return self.session.run(f'squeue -h -j {shlex.quote(str(job_id))} -o %T 2>/dev/null || true').strip()

    def job_status(self, job_id):
        line = self.session.run(f"squeue -h -j {shlex.quote(str(job_id))} -o '%T %L %P %N' 2>/dev/null || true").strip()

        if not line:
            return {'running': False}

        state, time_left, partition, node = (line.split() + ['', '', '', ''])[:4]

        return {'running': state == 'RUNNING', 'state': state, 'time_left_s': parse_slurm_duration(time_left),
                'where': f'{partition} partition' + (f', {node}' if node and state == 'RUNNING' else '')}

    def cancel(self, job_ids):
        job_ids = [str(job_id) for job_id in job_ids if job_id]

        if job_ids:
            self.session.run(f'scancel {" ".join(map(shlex.quote, job_ids))} 2>/dev/null || true')

# FUNCTIONS #
def parse_slurm_duration(text):
    """Seconds in a Slurm duration such as '45:10', '7:42:10' or '1-02:03:04'; None for 'UNLIMITED' and the like."""

    days, _, clock = text.rpartition('-')

    try:
        parts = [int(part) for part in clock.split(':')]
    except ValueError:
        return None

    while len(parts) < 3:
        parts.insert(0, 0)

    hours, minutes, seconds = parts[-3:]

    return (int(days) if days else 0) * 86400 + hours * 3600 + minutes * 60 + seconds

def choose_runner(session):
    """The runner for this machine: Slurm when it has one (heavy work must not run on a cluster's login node)."""

    if SlurmRunner.available(session):
        return SlurmRunner(session)

    raise RuntimeError('No Slurm scheduler found on this machine (sbatch is missing). RemoteRaster currently needs a Slurm cluster.')
