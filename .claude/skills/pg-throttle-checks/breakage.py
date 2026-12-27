#!/usr/bin/env python3
"""Break one line at a time and check that the test suite notices.

Works on a COPY of the repository, so the real one stays free to edit and to test while this runs.
The copy leaves out .git and build folders (SKIP below) and links node_modules and virtualenvs to the original.

    python3 breakage.py <repo> <list.py> [--cmd "npm test"] [--timeout 120] [--env KEY=VALUE]... [--check] [label]...

<list.py> defines BREAKAGES, a list of (file, old, new, label):
    file   path inside the repo, e.g. "src/engine.js"
    old    text that occurs exactly once in that file
    new    what replaces it (may be "")
    label  what is broken, in a few words: "runs a job after stop"

--cmd      the test command, run in the copy (default: npm test)
--timeout  seconds one run of the suite may take before it is killed (default: 120)
--check    only verify the list against the source, in a second or two; run it after editing the source
label...   run only these (the whole label, exactly); costs one untouched run plus one run per label

Output, one line per breakage: `caught` (the suite failed, or hung and was killed) or `SURVIVED` (the suite still
passed: a gap in the tests). Before anything runs, the list is checked: an entry whose `old` does not occur
exactly once is reported as stale and nothing else happens. Exit code 0 only when every breakage was caught.
"""
import argparse, os, runpy, shutil, signal, subprocess, sys, tempfile, time

SKIP = ('.git', 'node_modules', '.venv', 'venv', 'target', 'dist', '__pycache__', '.DS_Store')
LINK = ('node_modules', '.venv', 'venv')  # needed to run the tests, too big to copy, never edited here


def run(cmd, cwd, env, timeout):
    """Exit code of the test command, or 'hung' if it had to be killed."""
    process = subprocess.Popen(cmd, shell=True, cwd=cwd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, start_new_session=True)
    try:
        return process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)  # the whole group: test runners start children
        process.wait()
        return 'hung'


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('repo')
    parser.add_argument('list')
    parser.add_argument('labels', nargs='*')
    parser.add_argument('--cmd', default='npm test')
    parser.add_argument('--timeout', type=int, default=120)
    parser.add_argument('--env', action='append', default=[])
    parser.add_argument('--check', action='store_true')
    args = parser.parse_intermixed_args()

    repo = os.path.abspath(args.repo)
    breakages = runpy.run_path(args.list)['BREAKAGES']
    unknown = set(args.labels) - {b[3] for b in breakages}
    if unknown:
        sys.exit(f'no such label: {sorted(unknown)}')

    stale = [label for file, old, new, label in breakages if open(os.path.join(repo, file)).read().count(old) != 1]
    if args.check or stale:
        print(f'{len(breakages)} listed, stale: {stale or "none"}')
        sys.exit(1 if stale else 0)

    env = dict(os.environ)
    for pair in args.env:
        key, _, value = pair.partition('=')
        env[key] = value

    work = tempfile.mkdtemp(prefix='breakage-')
    copy = os.path.join(work, os.path.basename(repo))
    shutil.copytree(repo, copy, ignore=shutil.ignore_patterns(*SKIP))
    for name in LINK:
        if os.path.exists(os.path.join(repo, name)):
            os.symlink(os.path.join(repo, name), os.path.join(copy, name))

    try:
        began = time.time()
        if run(args.cmd, copy, env, args.timeout) != 0:
            sys.exit(f'the suite does not pass on the untouched copy ({args.cmd}): fix that first')
        print(f'untouched copy passes in {time.time() - began:.0f} s')

        bad = 0
        chosen = [b for b in breakages if not args.labels or b[3] in args.labels]
        for file, old, new, label in chosen:
            path = os.path.join(copy, file)
            source = open(path).read()
            open(path, 'w').write(source.replace(old, new))
            began = time.time()
            try:
                code = run(args.cmd, copy, env, args.timeout)
            finally:
                open(path, 'w').write(source)
            took = f'{time.time() - began:.0f} s'
            if code == 0:
                bad += 1
                print(f'SURVIVED  {label}')
            elif code == 'hung':
                print(f'caught    {label}  (hung: killed after {took})')
            else:
                print(f'caught    {label}  ({took})')
            sys.stdout.flush()
        print(f'{len(chosen)} breakages, {bad} survived')
        sys.exit(1 if bad else 0)
    finally:
        shutil.rmtree(work, ignore_errors=True)


if __name__ == '__main__':
    main()
