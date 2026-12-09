"""
How the gateway runs work on the remote machine. Everything specific to the scheduler lives here, so the rest of the gateway doesn't change between them.
SlurmRunner submits Slurm jobs. A runner for machines without a scheduler (processes started directly over SSH) can implement the same methods.
"""

# IMPORTS #
import re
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

    def where(self, time_limit, cpus=1, memory='4G'):
        """
        A short description of where work with this time limit and these resources runs (e.g. 'the shared partition'), for messages; '' when it may
        run in any of several places.
        """

        raise NotImplementedError

    def places_for(self, time_limit, cpus=1, memory='4G'):
        """
        Where work with this time limit and these resources may run, best first (e.g. Slurm partitions); a job refused in one, or waiting too long,
        tries the next.
        """

        return [None]

    def task_command(self, command, cpus, memory, time_limit, job_name, place=None):
        """A shell command that runs `command` (one task) with these resources, in `place` (from places_for); its output is the task's output."""

        raise NotImplementedError

    def max_parallel_jobs(self):
        """How many more jobs may run at once (e.g. under a scheduler's per-user limit), or None for no limit."""

        return None

    # Output of a task_command refused for now because of a limit on jobs at once (it is retried later), as an extended regular expression
    LIMIT_REFUSAL = ''
    # Output of a task_command refused by a place for any other reason (e.g. a partition only for large memory requests), as an extended regular
    # expression: the job tries the next place, but isn't retried later if every place refuses it, since waiting won't change their rules
    SUBMIT_REFUSAL = ''
    # Output of a task_command waiting for resources, and of one that got them (extended regular expressions), and a shell command that cancels the
    # waiting job whose ID is in $job: a job waiting too long in one place is moved to the next (see the gateway's job_script)
    PENDING_OUTPUT = ''
    STARTED_OUTPUT = ''
    CANCEL_COMMAND = ''
    PENDING_PATIENCE = 0

    def warm_up(self, tile_server_time):
        """Slow checks done ahead of time, right after login (e.g. where the tile server and tasks would run). Optional."""

    def submit_tile_server(self, script_dir, command, time_limit=None):
        """
        Starts the tile server (`command`, run in script_dir, writing its output to script_dir/tile_server.out), for time_limit (e.g. '0-04:00';
        the runner's default if None). Returns its job ID.
        """

        raise NotImplementedError

    def job_state(self, job_id):
        """The job's state (e.g. 'PENDING', 'RUNNING'), or '' once it has ended."""

        raise NotImplementedError

    def job_state_command(self, job_id):
        """A shell command that prints the job's state and, once it runs, where (e.g. 'RUNNING holy7c18404'), or nothing once it has ended."""

        raise NotImplementedError

    def job_status(self, job_id):
        """{'running', 'state', 'time_left_s' (None without a time limit), 'where'} for the plugin's status line, or {'running': False} once it has ended."""

        raise NotImplementedError

    def cancel(self, job_ids):
        """Stops jobs, ignoring ones that have already ended."""

        raise NotImplementedError

    def cancel_named(self, prefix):
        """Stops all the user's jobs whose name starts with prefix (e.g. ones still queued, or left by an earlier session). Returns how many."""

        return 0

class SlurmRunner(Runner):
    """
    Runs tasks as Slurm job steps (srun) and the tile server as a batch job (sbatch). A job is submitted once, to every partition that would accept it
    (-p a,b,c), so Slurm starts it in whichever can run it first: the partitions whose time limit allows the job's, leaving out preemptible (requeue)
    partitions and ones with only GPU nodes, and checked with sbatch --test-only, since one partition refusing a job (e.g. for a minimum memory
    request, or by the cluster's EnforcePartLimits=ALL) would refuse it in the whole list; partitions a cluster won't take in a list (e.g. a test
    partition) are left out. If the check doesn't work, the partitions are tried one by one instead: the default first, and a job waiting too long
    in one is moved to the next.
    """

    name = 'slurm'
    TILE_SERVER_TIME = '0-01:00' # when no time limit is given; the plugin always gives the user's choice (1 to 8 hours)
    TILE_SERVER_RESOURCES = '-n 1 -c 4 --mem 4G' # several tiles render at once (RENDER_SLOTS: two per CPU)

    # srun's and sbatch's reasons for refusing a job because the user has too many submitted (e.g. "error: AssocMaxSubmitJobLimit")
    LIMIT_REFUSAL = 'AssocMaxSubmitJobLimit|QOSMaxSubmitJobPerUserLimit|MaxSubmitJobs|AssocGrpSubmitJobsLimit|QOSGrpSubmitJobsLimit'
    # srun's and sbatch's last line when a partition refuses a job, whatever the reason (e.g. "srun: error: You must request more than 1000GB per
    # node for jobs in bigmem partition", then "srun: error: Unable to allocate resources: Unspecified error")
    SUBMIT_REFUSAL = '(srun|sbatch): error: (Unable to allocate resources|Batch job submission failed)'
    PENDING_OUTPUT = 'job [0-9]+ queued and waiting for resources' # srun: job 123 queued and waiting for resources
    STARTED_OUTPUT = 'job [0-9]+ has been allocated resources'
    CANCEL_COMMAND = 'scancel "$job" >/dev/null 2>&1'
    PENDING_PATIENCE = 10 # seconds a job may wait in a partition before it's moved to the next one (only when they're tried one by one)
    CHECK_JOB_NAME = 'remoteraster_check' # sbatch --test-only submits nothing, but its name follows JOB_NAME_PREFIX all the same

    def __init__(self, session, account=None, partition=None):
        super().__init__(session)
        self.account = account # the Slurm account jobs are charged to (-A); None for the user's default
        self.chosen_partition = partition # the user's partition for every job, overriding the choice below; None to choose
        self.partitions = None # [{'name', 'limit_s' (None: no limit), 'default', 'cpu_nodes'}], the default first; read once per login
        self.submit_limit = None # the user's limit on submitted (queued and running) jobs; 0 for none found; read once per login
        self.accepting = {} # {(time limit, resources): places_for's places}, from sbatch --test-only; checked once per login
        self.left_out = set() # partitions a check's refusal named (e.g. bigmem's memory minimum, test not allowed in lists), left out of later checks; for the login

    @staticmethod
    def available(session):
        return bool(session.run('command -v sbatch || true').strip())

    def check_account(self):
        """Raises if the user has no Slurm association with the chosen account (e.g. a typo), when sacctmgr can tell; otherwise Slurm would refuse each job."""

        if not self.account:
            return

        accounts = {line.strip() for line in self.session.run('sacctmgr -nP show assoc where user="$USER" format=Account 2>/dev/null || true').splitlines() if line.strip()}

        if accounts and self.account not in accounts:
            raise ValueError(f'You have no Slurm association with the account {self.account}. Yours: {", ".join(sorted(accounts))}')

    def _account_option(self):
        return f' -A {shlex.quote(self.account)}' if self.account else ''

    def prepare(self):
        if self.partitions is None:
            self.partitions = self._read_partitions()

        return f'the {self.partitions[0]["name"]} partition'

    def _read_partitions(self):
        """The partitions jobs may use, with their time limits, from sinfo (one line per partition and kind of node)."""

        partitions = {}

        for line in self.session.run('sinfo -h -o "%P|%l|%G" 2>/dev/null || true').splitlines():
            fields = line.strip().split('|')

            if len(fields) != 3:
                continue

            name, limit, gres = fields
            default = name.endswith('*')
            name = name.rstrip('*')
            partition = partitions.setdefault(name, {'name': name, 'limit_s': parse_slurm_duration(limit), 'default': default, 'cpu_nodes': False})
            partition['cpu_nodes'] = partition['cpu_nodes'] or gres == '(null)' # a partition with some nodes without GPUs

        if self.chosen_partition: # the user's choice is used as it is, even a requeue or GPU partition
            if self.chosen_partition not in partitions:
                raise ValueError(f'There is no Slurm partition {self.chosen_partition}' + (f'. Partitions: {", ".join(partitions)}' if partitions else ''))

            return [partitions[self.chosen_partition]]

        usable = [partition for partition in partitions.values() if 'requeue' not in partition['name'] and (partition['cpu_nodes'] or partition['default'])]

        if not usable:
            raise RuntimeError('No Slurm partition found')

        return sorted(usable, key=lambda partition: not partition['default']) # the default first, then sinfo's order

    @staticmethod
    def resources(cpus, memory):
        """One task's resource options."""

        return f'-n 1 -c {int(cpus)} --mem {shlex.quote(memory)}'

    def places_for(self, time_limit, cpus=1, memory='4G', resources=None):
        """
        Where a job with this time limit (e.g. '0-02:00') and these resources is submitted: one place, every partition that accepts it ('a,b,c'),
        leaving out any that accept it alone but not in a list (e.g. a test partition), so the job waits in the list until one of them starts it; or,
        if none passed the check (e.g. sbatch --test-only isn't allowed), the partitions whose time limit allows the job's, one place each, the default
        first. Raises if no partition's time limit allows it. Only the user's partition, if they chose one. resources: sbatch options in place of cpus
        and memory.
        """

        self.prepare()

        if self.chosen_partition:
            return [self.chosen_partition]

        fitting = self._fitting(time_limit)
        resources = resources or self.resources(cpus, memory)
        key = (time_limit, resources)

        if key not in self.accepting:
            places = self._accepting(fitting, time_limit, resources)

            if not places: # not remembered: the check itself may have failed for now
                return fitting

            self.accepting[key] = places

        return self.accepting[key]

    def _accepting(self, partitions, time_limit, resources):
        """
        The places for a job (see places_for), from sbatch --test-only: Slurm's checks, and the cluster's own, without submitting anything. The
        whole list is checked; when it's refused, the partition the refusal names first is left out and the rest checked again (FASRC: "You must
        request more than 1000GB per node for jobs in bigmem partition", "Jobs on intermediate must run for longer than 3 days, please use sapphire
        or shared instead", "test cannot be included in multipartition submissions"). Partitions left out are remembered for the login (left_out),
        so later checks usually take one call. Checks are made one at a time: FASRC's controller limits each user's rate of requests, and 17 at once
        took 7.6 s against 0.2 s for one. If a refusal names no partition, the list is built in order instead, a check per partition. A refusal for
        a limit on jobs at once counts as accepting, since it's only for now. One SSH command.
        """

        check = (f'sbatch --test-only -p "$1"{self._account_option()} {resources} -t {shlex.quote(time_limit)} -J {self.CHECK_JOB_NAME} --wrap true')
        candidates = [partition for partition in partitions if partition not in self.left_out] or partitions
        script = '\n'.join([
            f'check() {{ out=$({check} 2>&1) || echo "$out" | grep -qE {shlex.quote(self.LIMIT_REFUSAL)}; }}',
            f'candidates=({" ".join(shlex.quote(partition) for partition in candidates)})',
            'while [ ${#candidates[@]} -gt 0 ]; do',
            '  list=$(IFS=,; echo "${candidates[*]}")',
            '  if check "$list"; then echo "RR_PLACES $list"; exit 0; fi',
            # The first partition the refusal names (whole words, in the order they appear: the others may be suggestions)
            '  named=$(printf "%s\\n" "$out" | grep -owF -f <(printf "%s\\n" "${candidates[@]}") | head -n 1)',
            '  [ -n "$named" ] || break',
            '  echo "RR_LEFT_OUT $named"',
            '  kept=()',
            '  for partition in "${candidates[@]}"; do [ "$partition" = "$named" ] || kept+=("$partition"); done',
            '  candidates=("${kept[@]}")',
            'done',
            # The refusal named none (or all were left out): every partition, in order, each check with the ones already in the list
            f'partitions=({" ".join(shlex.quote(partition) for partition in partitions)})',
            'group=""',
            'for partition in "${partitions[@]}"; do',
            '  if [ -z "$group" ]; then check "$partition" && group=$partition',
            '  elif check "$group,$partition"; then group="$group,$partition"',
            '  fi',
            'done',
            'echo "RR_PLACES $group"'])
        output = self.session.run(f'bash -c {shlex.quote(script)} || true')
        lines = [line.split() for line in output.splitlines()]
        self.left_out.update(fields[1] for fields in lines if len(fields) == 2 and fields[0] == 'RR_LEFT_OUT')

        return next((fields[1:2] for fields in lines if fields and fields[0] == 'RR_PLACES'), [])

    def _fitting(self, time_limit):
        """The partitions whose time limit allows a job's, the default first. Raises if none does."""

        needed = parse_slurm_duration(time_limit) or 0
        fitting = [partition['name'] for partition in self.partitions if partition['limit_s'] is None or partition['limit_s'] >= needed]

        if not fitting:
            longest = max(self.partitions, key=lambda partition: partition['limit_s'])

            raise RuntimeError(f'No Slurm partition allows a time limit of {time_limit}: the longest is {format_slurm_duration(longest["limit_s"])} '
                               f'({longest["name"]})')

        return fitting

    def where(self, time_limit, cpus=1, memory='4G'):
        partition = self.places_for(time_limit, cpus, memory)[0]

        return '' if ',' in partition else f'the {partition} partition' # several: not listed, which made the waiting message long

    def _time_in(self, partition, time_limit):
        """A job's time limit in a partition: the one asked for, or the partition's own if that's shorter (only a chosen partition can be)."""

        limit = next((candidate['limit_s'] for candidate in self.partitions or () if candidate['name'] == partition), None)
        needed = parse_slurm_duration(time_limit) or 0

        return format_slurm_duration(limit) if limit is not None and limit < needed else time_limit

    def max_parallel_jobs(self):
        """The user's submit limit (from their association and its QOS) less the jobs they already have, at least 1; None without a limit."""

        if self.submit_limit is None:
            self.submit_limit = self._read_submit_limit()

        if not self.submit_limit:
            return None

        current = self.session.run('squeue -h -u "$USER" -o %i 2>/dev/null | wc -l').strip()

        return max(1, self.submit_limit - (int(current) if current.isdigit() else 0))

    def _read_submit_limit(self):
        """
        The per-user limit on submitted jobs that applies to RemoteRaster's jobs, or 0 if none is set or readable (sacctmgr): from the user's
        association for the account jobs are charged to (the chosen one, or their default), leaving out partition-specific ones (unless that
        partition was chosen), and from that association's default QOS, since jobs don't ask for another. Taking the smallest limit of every
        association and every allowed QOS made jobs run one at a time for a user with e.g. a debug QOS allowing 1 job.
        """

        account = self.account or self.session.run('sacctmgr -nP show user "$USER" format=DefaultAccount 2>/dev/null || true').strip()
        limits, qos_names = [], set()

        for line in self.session.run('sacctmgr -nP show assoc where user="$USER" format=Account,Partition,MaxSubmit,DefaultQOS 2>/dev/null || true').splitlines():
            fields = line.strip().split('|')

            if len(fields) != 4:
                continue

            association_account, partition, max_submit, default_qos = fields

            if (account and association_account != account) or (partition and partition != self.chosen_partition):
                continue

            if max_submit.isdigit():
                limits.append(int(max_submit))

            if default_qos:
                qos_names.add(default_qos)

        if qos_names:
            for line in self.session.run('sacctmgr -nP show qos format=Name,MaxSubmitPU 2>/dev/null || true').splitlines():
                name, _, max_submit = line.strip().partition('|')

                if name in qos_names and max_submit.isdigit():
                    limits.append(int(max_submit))

        return min(limits, default=0)

    def task_command(self, command, cpus, memory, time_limit, job_name, place=None):
        partition = place or self.places_for(time_limit, cpus, memory)[0]

        return (f'srun -p {shlex.quote(partition)}{self._account_option()} {self.resources(cpus, memory)} -t {shlex.quote(self._time_in(partition, time_limit))} '
                f'--job-name {shlex.quote(job_name)} {command}')

    def submit_tile_server(self, script_dir, command, time_limit=None):
        """
        Submits the tile server, for time_limit (TILE_SERVER_TIME if None), to the partitions that accept it (see places_for). When they're tried one by one: the first that accepts it (one may
        refuse it, e.g. for a limit on jobs) and starts it within PENDING_PATIENCE seconds; a job still waiting then is cancelled and the next partition
        tried. The last one is waited for. The wait happens on the cluster, in the same command, so SSH round trips don't add to it.
        """

        time_limit = time_limit or self.TILE_SERVER_TIME
        partitions = self.places_for(time_limit, resources=self.TILE_SERVER_RESOURCES)

        for index, partition in enumerate(partitions):
            last = index == len(partitions) - 1
            submit = (f'sbatch --parsable -p {shlex.quote(partition)}{self._account_option()} {self.TILE_SERVER_RESOURCES} -t {self._time_in(partition, time_limit)} '
                      f'-J remoteraster_tile_server -o tile_server.out --wrap {shlex.quote(command)}')
            # Prints the job ID, or "PENDING <id>" if it was still waiting after PENDING_PATIENCE seconds (and has been cancelled)
            wait = '' if last else (f'for i in $(seq {self.PENDING_PATIENCE}); do [ "$(squeue -h -j "$job" -o %T 2>/dev/null)" = PENDING ] || break; sleep 1; done; '
                                    f'if [ "$(squeue -h -j "$job" -o %T 2>/dev/null)" = PENDING ]; then {self.CANCEL_COMMAND}; echo "PENDING $job"; exit 0; fi; ')

            try:
                # Grouped, so a refused submission fails the command (and the next partition is tried) instead of the wait and echo running anyway
                output = self.session.run(f'cd {shlex.quote(script_dir)} && rm -f tile_server.out && job=$({submit}) && job=${{job%%;*}} && {{ {wait}echo "$job"; }}').strip()
            except RuntimeError as e:
                if last or not (re.search(self.LIMIT_REFUSAL, str(e)) or re.search(self.SUBMIT_REFUSAL, str(e))): # refused: the next partition may take it
                    raise

                continue

            last_line = output.splitlines()[-1] if output else ''

            if not last_line.startswith('PENDING'):
                return last_line.split(';')[0]

    def warm_up(self, tile_server_time):
        # The partitions for the tile server and for an ordinary task (the first check also learns which partitions to leave out, so later ones
        # usually take one request), one after the other: the controller limits each user's rate of requests
        self.places_for(tile_server_time, resources=self.TILE_SERVER_RESOURCES)
        self.places_for('0-00:30')

    def job_state(self, job_id):
        return self.session.run(f'squeue -h -j {shlex.quote(str(job_id))} -o %T 2>/dev/null || true').strip()

    def job_state_command(self, job_id):
        return f"squeue -h -j {shlex.quote(str(job_id))} -o '%T %N' 2>/dev/null"

    def job_status(self, job_id):
        line = self.session.run(f"squeue -h -j {shlex.quote(str(job_id))} -o '%T %L %P %N' 2>/dev/null || true").strip()

        if not line:
            return {'running': False}

        state, time_left, partition, node = (line.split() + ['', '', '', ''])[:4]

        return {'running': state == 'RUNNING', 'state': state, 'time_left_s': parse_slurm_duration(time_left),
                'where': '' if ',' in partition else f'{partition} partition' + (f', {node}' if node and state == 'RUNNING' else '')} # pending in several: not listed

    def cancel(self, job_ids):
        job_ids = [str(job_id) for job_id in job_ids if job_id]

        if job_ids:
            self.session.run(f'scancel {" ".join(map(shlex.quote, job_ids))} 2>/dev/null || true')

    def cancel_named(self, prefix):
        # squeue -o '%i %j': job ID and name; the user's jobs only
        output = self.session.run(f'''ids=$(squeue -h -u "$USER" -o '%i %j' 2>/dev/null | awk -v prefix={shlex.quote(prefix)} 'index($2, prefix) == 1 {{print $1}}')
            [ -n "$ids" ] && scancel $ids 2>/dev/null
            echo $ids''')

        return len(output.split())

# FUNCTIONS #
def parse_slurm_duration(text):
    """
    Seconds in a Slurm duration, by Slurm's rules: 'minutes', 'minutes:seconds', 'hours:minutes:seconds', 'days-hours', 'days-hours:minutes' or
    'days-hours:minutes:seconds'. So a requested '0-02:00' is 2 hours, while squeue's and sinfo's '45:10' is 45 minutes. None for 'infinite',
    'UNLIMITED' and the like.
    """

    days, _, clock = text.strip().rpartition('-')

    try:
        days = int(days) if days else 0
        parts = [int(part) for part in clock.split(':')]
    except ValueError:
        return None

    if len(parts) > 3:
        return None

    if days or text.strip().count('-'): # days-hours[:minutes[:seconds]]
        hours, minutes, seconds = (parts + [0, 0])[:3]
    elif len(parts) == 3:
        hours, minutes, seconds = parts
    else: # minutes[:seconds]
        hours, (minutes, seconds) = 0, (parts + [0])[:2]

    return days * 86400 + hours * 3600 + minutes * 60 + seconds

def format_slurm_duration(seconds):
    """A duration as Slurm shows it: 'days-hours:minutes:seconds', or 'no limit'."""

    if seconds is None:
        return 'no limit'

    days, rest = divmod(seconds, 86400)

    return f'{days}-{rest // 3600:02d}:{rest % 3600 // 60:02d}:{rest % 60:02d}'

def choose_runner(session, account=None, partition=None):
    """
    The runner for this machine: Slurm when it has one (heavy work must not run on a cluster's login node). account: the Slurm account, if any;
    partition: the user's partition for every job, if any. Both are checked here, at login, rather than failing each job.
    """

    if SlurmRunner.available(session):
        runner = SlurmRunner(session, account, partition)
        runner.check_account()

        if partition:
            runner.prepare() # reads the partitions, and raises if the chosen one doesn't exist

        return runner

    raise RuntimeError('No Slurm scheduler found on this machine (sbatch is missing). RemoteRaster currently needs a Slurm cluster.')
