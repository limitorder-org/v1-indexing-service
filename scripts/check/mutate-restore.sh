#!/usr/bin/env bash
# scripts/mutate.sh puts back the file a row changes, byte for byte, however its run ends. The script runs here in a
# temporary git repository on a table of two rows, with stand-ins for cargo and psql, on a file with an uncommitted
# change away from the rows' lines:
#
# - a run puts the file back with that change after each row, each row's tests seeing that row's change alone;
# - stopped mid-row by SIGINT, SIGTERM or SIGHUP to its process group, or by SIGTERM or a hard timeout's SIGALRM to
#   the script alone, it puts the file back, stops the row's command and exits by the signal, also when the command
#   takes SIGINT itself and goes on, as a command that ends of itself just as the signal comes does to bash;
# - stopped mid-row by SIGKILL, it leaves the file changed, and its next run puts it back, says so, and runs the rows;
# - a record left with its file cut short by a write of the script's own, and a claim whose run is gone, are put back
#   and taken over by the next run, which says that it put the file back only when the file did not hold its bytes from
#   before the row already;
# - of two runs started together, one runs and the other stops (exit 2) and touches nothing, and a second run does not
#   start while the first runs;
# - a file changed while its row runs is left as it is, with its record, by that run and by the next one (exit 2).
#
# Each run starts with the signals the cases send at their default handling, as a terminal's foreground job has them,
# also when this check runs as a background job of a shell without job control, which ignores SIGINT.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

python3 -I - "$PWD/scripts/mutate.sh" "$work" <<'PY'
import os
import shutil
import signal
import subprocess
import sys
import time

script, work = sys.argv[1:]
repo = os.path.join(work, "repo")
stub = os.path.join(work, "stub")
tools = os.path.join(work, "bin")
temp = os.path.join(work, "tmp")
state = os.path.join(repo, ".git", "mutate")
lib = os.path.join(repo, "src", "lib.rs")

COMMITTED = "fn a() -> u32 {\n    let x = 1;\n    x\n}\n\nfn b() {}\n"
BEFORE = COMMITTED.replace("fn b() {}", "fn b() {} // an uncommitted change")
MUTATED = BEFORE.replace("let x = 1;", "let x = 2;")
SECOND = BEFORE.replace("-> u32", "-> u64")
TABLE = (
    "# id\tfile\tfrom\tto\tfilter\tbreaks\n"
    "r1\tsrc/lib.rs\tlet x = 1;\tlet x = 2;\ttest(=a)\tthe value\n"
    "r2\tsrc/lib.rs\t-> u32\t-> u64\ttest(=a)\tthe type\n"
)
# cargo's stand-in: `nextest run` adds the file as the row's tests see it to $MUTATE_STUB/seen, says that they run and
# as which process, then ends with the status the check writes, and, with $MUTATE_STUB/takes, takes SIGINT and goes on;
# `nextest list` fails, so that a row builds and runs every target; every other command succeeds
CARGO = """#!/usr/bin/env bash
case " $* " in
  *" nextest run "*)
    if [ -e "$MUTATE_STUB/takes" ]; then trap : INT; fi
    cat src/lib.rs >> "$MUTATE_STUB/seen"
    echo "$$" > "$MUTATE_STUB/command"
    touch "$MUTATE_STUB/running"
    while [ ! -e "$MUTATE_STUB/status" ]; do sleep 0.1; done
    exit "$(cat "$MUTATE_STUB/status")"
    ;;
  *" nextest list "*) exit 1 ;;
esac
"""
CAUGHT = "100"

failures = []


def expect(case, ok, what):
    if not ok:
        failures.append(f"{case}: {what}")


def write(path, text, mode=None):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as file:
        file.write(text)
    if mode is not None:
        os.chmod(path, mode)


def read(path):
    """The file's text; None when it does not exist."""
    if not os.path.exists(path):
        return None
    with open(path) as file:
        return file.read()


env = {k: v for k, v in os.environ.items() if k not in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE")}
env.update(
    PATH=tools + os.pathsep + env.get("PATH", ""),
    GIT_CONFIG_GLOBAL="/dev/null",
    GIT_CONFIG_NOSYSTEM="1",
    MUTATE_STUB=stub,
    TMPDIR=temp,
)


def git(*args):
    subprocess.run(
        ["git", "-c", "user.name=test", "-c", "user.email=test@localhost", "-c", "init.defaultBranch=main",
         "-c", "commit.gpgsign=false", *args],
        cwd=repo, env=env, check=True, stdout=subprocess.DEVNULL,
    )


for path in (stub, temp):
    os.makedirs(path)
write(os.path.join(tools, "cargo"), CARGO, 0o755)
write(os.path.join(tools, "psql"), "#!/bin/sh\nexit 0\n", 0o755)
os.makedirs(os.path.join(repo, "scripts"))
shutil.copy2(script, os.path.join(repo, "scripts", "mutate.sh"))
write(os.path.join(repo, "scripts", "mutations.tsv"), TABLE)
write(lib, COMMITTED)
git("init", "--quiet")
git("add", "-A")
git("commit", "--quiet", "-m", "the tree")
write(lib, BEFORE)


def process_lives(pid):
    """Whether the process lives on."""
    try:
        os.kill(pid, 0)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def process_group_lives(pgid):
    """Whether a process of the group lives on, the stand-in that a script stopped alone leaves running."""
    try:
        os.killpg(pgid, 0)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def kill_group(pgid):
    """Kills what is left of a process group. Its last process can end just before the signal: the group is then gone, or
    holds only that process, not waited for yet, which macOS refuses to signal (EPERM)."""
    try:
        os.killpg(pgid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass


def described(line):
    """A `ps` line of a process, with its state, signal masks and wait channel where /proc gives them (Linux)."""
    pid = line.split()[0]
    status, wchan = f"/proc/{pid}/status", f"/proc/{pid}/wchan"
    if not os.path.exists(status):
        return line
    fields = [f for f in read(status).splitlines() if f.split(":")[0] in ("State", "SigBlk", "SigIgn", "SigCgt")]
    return f"{line} [{'; '.join(fields)}; wchan {read(wchan) if os.path.exists(wchan) else None}]"


# the signals the cases send. A run starts with each at its default handling and unblocked, as a terminal's foreground
# job has them, whatever this check inherited: a shell without job control (`check.sh &` in a script, zsh's or bash's
# `( ... ) &`) starts its background jobs with SIGINT ignored, every process started from there inherits that, and bash
# can neither trap nor reset a signal ignored when it started, so a run would not see the case's SIGINT at all
SENT = (signal.SIGINT, signal.SIGTERM, signal.SIGHUP, signal.SIGALRM)


def default_signals():
    """In a run's process before its exec: the signals the cases send at their default handling, and unblocked."""
    for sig in SENT:
        signal.signal(sig, signal.SIG_DFL)
    signal.pthread_sigmask(signal.SIG_UNBLOCK, SENT)


class Run:
    """A run of the script in its own process group, with the signals the cases send at their default handling
    (default_signals), its output in files."""

    count = 0

    @staticmethod
    def reset():
        """Clears what the stand-in wrote for the run before."""
        for name in ("running", "status", "seen", "command"):
            if os.path.exists(os.path.join(stub, name)):
                os.remove(os.path.join(stub, name))

    def __init__(self, *args, status=None, wait_for=None):
        """Starts the script with the row ids or flags `args`; with `wait_for`, once that file exists."""
        if wait_for is None:
            Run.reset()
        if status is not None:
            write(os.path.join(stub, "status"), status)
        Run.count += 1
        self.out = os.path.join(work, f"run{Run.count}.out")
        self.err = os.path.join(work, f"run{Run.count}.err")
        with open(self.out, "w") as out, open(self.err, "w") as err:
            command = ["scripts/mutate.sh", *args]
            if wait_for is not None:
                command = ["bash", "-c", 'while [ ! -e "$0" ]; do :; done; exec "$@"', wait_for, *command]
            self.process = subprocess.Popen(
                command, cwd=repo, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=err, start_new_session=True,
                preexec_fn=default_signals,
            )

    def reach_tests(self):
        """Waits until the row's tests run; false when the run ended first or a minute passed."""
        deadline = time.monotonic() + 60
        while not os.path.exists(os.path.join(stub, "running")):
            if self.process.poll() is not None or time.monotonic() > deadline:
                return False
            time.sleep(0.05)
        return True

    def end(self):
        """The run's exit status, a negative one for a signal; the run is killed after a minute, and its processes then
        and its stderr are kept, to say where it stopped."""
        try:
            return self.process.wait(timeout=60)
        except subprocess.TimeoutExpired:
            listing = subprocess.run(["ps", "-A", "-o", "pid=,ppid=,pgid=,stat=,command="], capture_output=True,
                                     text=True).stdout
            self.hung = [described(line.strip()) for line in listing.splitlines()
                         if line.split()[2] == str(self.process.pid)]
            kill_group(self.process.pid)
            self.process.wait()
            return "no end within a minute"

    def why(self):
        """Where a run that did not end stopped: its processes (on Linux with each one's state, signal masks and kernel
        wait channel) and its stderr; nothing for one that ended."""
        if not getattr(self, "hung", None):
            return ""
        return f"; its processes {self.hung}; its stderr {self.stderr()!r}"

    def stdout(self):
        return read(self.out)

    def stderr(self):
        return read(self.err)




def caught_both(case, run):
    """The run ended with both rows caught, each row's tests seeing its own change alone, and the file put back."""
    rows = [line for line in run.stdout().splitlines() if line.startswith("| r")]
    expect(case, len(rows) == 2 and all(row.endswith("| caught |") for row in rows), f"stdout: {run.stdout()!r}")
    expect(case, read(os.path.join(stub, "seen")) == MUTATED + SECOND, "a row's tests saw another row's change")
    expect(case, read(lib) == BEFORE, "the file was not put back")
    expect(case, not os.path.exists(state), "a record is left")


case = "a run"
run = Run(status=CAUGHT)
status = run.end()
expect(case, status == 0, f"exit status {status}: {run.stderr()!r}")
expect(case, "put src/lib.rs back" not in run.stderr(), f"stderr: {run.stderr()!r}")
caught_both(case, run)

# a signal to the process group, as a terminal sends it, or to the script alone, as `kill` and a hard timeout do; the
# stand-in never ends of itself here (no status is written), so a run that waited for its command to end would not end.
# Each case runs three times: a signal to the group reaches the script and its command at once, and a race between the
# two shows only now and then.
signals = (("SIGINT", True, False), ("SIGTERM", True, False), ("SIGHUP", True, False), ("SIGTERM", False, False),
           ("SIGALRM", False, False), ("SIGINT", True, True))
for (name, group, takes), trial in [(each, trial) for trial in (1, 2, 3) for each in signals]:
    case = name + (" to the process group" if group else " to the script alone")
    case += (", its command taking it and going on" if takes else "") + f" ({trial})"
    sig = getattr(signal, name)
    if takes:
        write(os.path.join(stub, "takes"), "")
    run = Run()
    reached = run.reach_tests()
    if takes:
        os.remove(os.path.join(stub, "takes"))
    if not reached:
        expect(case, False, f"the row's tests did not run: {run.stderr()!r}")
        run.end()
        continue
    expect(case, read(lib) == MUTATED, "the row's change is not in the file")
    command = int(read(os.path.join(stub, "command")))
    if group:
        os.killpg(run.process.pid, sig)
    else:
        os.kill(run.process.pid, sig)
    status = run.end()
    expect(case, not process_lives(command), "the row's command still runs")
    if process_group_lives(run.process.pid):
        kill_group(run.process.pid)
    expect(case, status == -sig, f"exit status {status}, not the signal's{run.why()}")
    expect(case, read(lib) == BEFORE, "the file was not put back")
    expect(case, not os.path.exists(state), "a record is left")

case = "SIGKILL"
run = Run()
if run.reach_tests():
    os.killpg(run.process.pid, signal.SIGKILL)
    status = run.end()
    expect(case, status == -signal.SIGKILL, f"exit status {status}")
    expect(case, read(lib) == MUTATED, "the killed run's change is not in the file")
    expect(case, os.path.isdir(os.path.join(state, "row")), "no record of the change is left")
    run = Run(status=CAUGHT)
    status = run.end()
    expect(case, status == 0, f"the next run's exit status {status}: {run.stderr()!r}")
    expect(case, "put src/lib.rs back" in run.stderr(), f"the next run's stderr: {run.stderr()!r}")
    caught_both(case, run)
else:
    expect(case, False, f"the row's tests did not run: {run.stderr()!r}")
    run.end()



def left_record(file_text, writing):
    """A record a run that is gone left mid-row, with its claim, the file holding `file_text`."""
    gone = subprocess.Popen(["true"])
    gone.wait()
    shutil.rmtree(state, ignore_errors=True)
    os.makedirs(os.path.join(state, "row"))
    os.symlink(str(gone.pid), os.path.join(state, "lock"))
    write(os.path.join(state, "row", "path"), "src/lib.rs\n")
    write(os.path.join(state, "row", "original"), BEFORE)
    write(os.path.join(state, "row", "mutated"), MUTATED)
    if writing:
        write(os.path.join(state, "row", "writing"), "")
    write(lib, file_text)


case = "a record whose file holds its bytes from before the row"
left_record(BEFORE, writing=False)
run = Run("r1", status=CAUGHT)
status = run.end()
expect(case, status == 0, f"exit status {status}: {run.stderr()!r}")
expect(case, "put src/lib.rs back" not in run.stderr(), f"stderr: {run.stderr()!r}")
expect(case, read(lib) == BEFORE, "the file changed")
expect(case, not os.path.exists(state), "a record or the stale claim is left")

case = "a write cut short"
left_record(MUTATED[:20], writing=True)
run = Run("r1", status=CAUGHT)
status = run.end()
expect(case, status == 0, f"exit status {status}: {run.stderr()!r}")
expect(case, "put src/lib.rs back" in run.stderr(), f"stderr: {run.stderr()!r}")
expect(case, read(lib) == BEFORE, "the file was not put back")
expect(case, not os.path.exists(state), "a record or the stale claim is left")

# two runs released together by a barrier, five times: the claim lets exactly one of them run
for trial in range(5):
    case = f"two runs started together ({trial + 1})"
    Run.reset()
    barrier = os.path.join(work, "barrier")
    if os.path.exists(barrier):
        os.remove(barrier)
    pair = [Run(wait_for=barrier), Run(wait_for=barrier)]
    write(barrier, "")
    deadline = time.monotonic() + 20
    while all(run.process.poll() is None for run in pair) and time.monotonic() < deadline:
        time.sleep(0.05)
    ended = [run for run in pair if run.process.poll() is not None]
    expect(case, len(ended) == 1 and ended[0].process.returncode == 2,
           f"exit statuses {[run.process.poll() for run in pair]}: {[run.stderr() for run in ended]!r}")
    if len(ended) == 1:
        expect(case, "still running" in ended[0].stderr(), f"stderr: {ended[0].stderr()!r}")
    write(os.path.join(stub, "status"), CAUGHT)
    statuses = [run.end() for run in pair]
    expect(case, sorted(statuses, key=str) == [0, 2], f"exit statuses {statuses}")
    expect(case, read(lib) == BEFORE, "the file was not put back")
    expect(case, not os.path.exists(state), "a record is left")

case = "two runs"
first = Run()
if first.reach_tests():
    second = Run()
    status = second.end()
    expect(case, status == 2, f"the second run's exit status {status}, not 2")
    expect(case, "still running" in second.stderr(), f"the second run's stderr: {second.stderr()!r}")
    expect(case, read(lib) == MUTATED, "the second run touched the first run's change")
    write(os.path.join(stub, "status"), CAUGHT)
    status = first.end()
    expect(case, status == 0, f"the first run's exit status {status}: {first.stderr()!r}")
    expect(case, read(lib) == BEFORE, "the file was not put back")
    expect(case, not os.path.exists(state), "a record is left")
else:
    expect(case, False, f"the row's tests did not run: {first.stderr()!r}")
    first.end()

case = "a change while the row runs"
EDITED = MUTATED + "// written while the row ran\n"
run = Run()
if run.reach_tests():
    write(lib, EDITED)
    write(os.path.join(stub, "status"), CAUGHT)
    status = run.end()
    expect(case, status == 2, f"exit status {status}, not 2")
    expect(case, "left as it is" in run.stderr(), f"stderr: {run.stderr()!r}")
    expect(case, read(lib) == EDITED, "the file was overwritten")
    expect(case, os.path.isdir(os.path.join(state, "row")), "no record is left")
    run = Run(status=CAUGHT)
    status = run.end()
    expect(case, status == 2, f"the next run's exit status {status}, not 2")
    expect(case, "left as it is" in run.stderr(), f"the next run's stderr: {run.stderr()!r}")
    expect(case, read(lib) == EDITED, "the next run overwrote the file")
else:
    expect(case, False, f"the row's tests did not run: {run.stderr()!r}")
    run.end()

for failure in failures:
    print(f"mutate-restore: {failure}", file=sys.stderr)
if failures:
    sys.exit(1)
print(f"mutate-restore: ok ({Run.count} runs)")
PY
