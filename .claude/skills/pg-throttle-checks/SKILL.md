---
name: pg-throttle-checks
description: Use when a change to pg-throttle's src/ needs more than `npm test` - before a release, after touching the loop, the limiter, the claim query or the stop/start path, or when asked whether the tests would notice a bug.
---

# Deeper checks for pg-throttle

`npm test` at 100% coverage shows that every line ran. These three show what it cannot. All run from the repository root and need a Postgres (see CLAUDE.md for a throwaway one).

| Check | Finds | Takes |
|---|---|---|
| Breakage check | a line the tests run but do not test | 5 to 8 minutes |
| Chaos run | a lost job, a job run without being recorded, a rate limit exceeded | 15 seconds |
| Type check | `index.d.ts` out of step with the code | 5 seconds |

## Breakage check

`breakages.py` lists 49 small breakages of `src/`: a guard removed, a limit off by one, a default changed. `breakage.py` applies one at a time **to a copy of the repository** and runs the suite. Every one must be caught.

```sh
python3 .claude/skills/pg-throttle-checks/breakage.py . .claude/skills/pg-throttle-checks/breakages.py --check
python3 .claude/skills/pg-throttle-checks/breakage.py . .claude/skills/pg-throttle-checks/breakages.py \
  --env DATABASE_URL=postgres://postgres@127.0.0.1:54329/mut
```

- Give it **its own database** (`createdb mut`), not the one you run `npm test` against: both use the schema `throttle_test`.
- `--check` takes a second and only says which entries no longer match the source. Run it after every edit of `src/` and fix the entries then.
- After a small change, run only the labels it touches: add them at the end of the command, each in quotes.
- Run the whole list once, at the end, in the background. It works on a copy, so you can go on editing.
- `SURVIVED` means the tests have a gap: write the test, don't delete the entry.
- When you add a guard, a limit or a default to `src/`, add its breakage to the list.

Some entries make many tests wait for their 10-second limit, so a single one can take a minute. `rate wait ignores stop` blocks the event loop and is killed after `--timeout` (120 seconds).

## Chaos run

```sh
DATABASE_URL=postgres://postgres@127.0.0.1:54329/soak node .claude/skills/pg-throttle-checks/chaos.js
```

One query in fifty fails, half of them after the database has done the work. Handlers throw, hang and return values Postgres cannot store, while the worker is stopped and started at random. It must end with `all invariants hold`: every job `C` or `F`, no job run more often than its retries allow, no rate window exceeded.

## Type check

TypeScript is not a dependency. Use one that is already on the machine (`find ~ -path '*node_modules/typescript/lib/tsc.js' -maxdepth 6 2>/dev/null | head -1`):

```sh
T=$(mktemp -d); mkdir "$T/node_modules"; ln -s "$PWD" "$T/node_modules/pg-throttle"
cat > "$T/use.mts" <<'TS'
import { createWorker, setup, type Worker } from 'pg-throttle';
const db = { query: async (_text: string, _params?: unknown[]) => ({ rows: [] as any[] }) };
await setup(db, { schema: 'jobs' });
const worker: Worker<{ text: string }, number> = createWorker(db, { topic: 'T', handler: job => job.data.text.length });
worker.on('completed', (job, result) => void [job.id.length, result.toFixed()]);
await worker.addJob({ scope: 'A', data: { text: 'hi' } });
// @ts-expect-error a worker adds jobs to its own topic only
await worker.addJob({ topic: 'OTHER' });
// @ts-expect-error removed in 0.2
worker.run({});
TS
(cd "$T" && node <path to tsc.js> --noEmit --strict --target es2022 --module node16 --moduleResolution node16 use.mts)
```

No output means the types hold. Extend `use.mts` when the public surface changes.

## What these do not cover

Only the Node.js and Postgres on this machine. The CI matrix (Node 22, 24, 26 with Postgres 15 and 19) runs on GitHub alone, so a pull request is the only check of the other versions.
