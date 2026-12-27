# pg-throttle

A durable job queue in one Postgres table, with in-process rate limiting per topic and per scope. CommonJS, Node.js 22 or newer, no runtime dependencies. On npm as `pg-throttle`, on GitHub as `Bayramooov/pg-throttle`.

It was built for Telegram broadcasting: 30 messages a second per bot (`topicRate`), 1 a second per chat (`scopeRate`), 40 to 60 thousand jobs added at once. Judge every change against that case first, and count its cost in database statements per job: today about one per job, plus one claim per batch.

## What the code must be

Elegant first, then simple, then short. In practice:

- **Readable before short.** A plain line more is better than a dense line less: no `await` inside a condition, no `return emit(...)`, no `a && b()` as an `if`. Never change code only to save lines.
- **Comments only for what the code cannot show**: a reason, a trap, a limit. Short, about this version only. No history, nothing that repeats the code.
- **The smallest public surface.** Two functions, eight worker methods, six events. A new option, method or export is the maintainer's decision: propose it, don't add it.
- **Documents in plain words, and short.** MIGRATION.md is the list of what breaks, a line or two each.
- **Versions follow semver.org strictly.** While the major is 0, a breaking release raises the minor. Tags carry no `v`.

## Decisions that are settled

Do not reopen these without a new failure that you have reproduced. Show the failure, then ask.

- **One worker per topic.** The limiter lives in the worker's memory. A worker adds jobs to its own topic only.
- **A batch is claimed in one statement** (`FOR UPDATE SKIP LOCKED`), and `R` means claimed. After a hard crash every claimed job of that batch spends one attempt. Claiming job by job was tried and taken out: twice the statements for the main use case.
- **The limiter decides in one step**, at the moment a handler starts.
- **Results are read from events or from the row.** `run()` and `getResult()` were removed in 0.2.0.
- **A job waiting for its rate holds its slot.** Known, and planned for 0.3.0: [issue 3](https://github.com/Bayramooov/pg-throttle/issues/3). The README section "Choosing rates" steers users around it.
- **`pg` is a dev dependency only**, for the tests. Dependabot watches it; there is no audit job.

## Working here

```sh
DATABASE_URL=postgres://postgres:postgres@localhost:5432/postgres npm test
```

- The tests need a real Postgres and fail below 100% line, branch and function coverage. A run takes about 6 seconds.
- No test may wait forever: `--test-timeout=10000`, and the test helper gives workers a 3-second `handlerTimeoutMs`.
- Tests read a job's outcome from the table, not from events. Topics and scopes in tests are upper case (`^[A-Z0-9_.:-]{1,64}$`); the test schema is `throttle_test`, because Postgres refuses a schema name that starts with `pg_`.
- The table definition lives twice, in `src/model.js` and in README.md. A test compares them.
- The default branch is `master`. Pull requests are merged with a merge commit.
- A release is a GitHub release whose tag is the version in package.json. `publish.yml` then publishes to npm; no token is stored.

No Postgres at hand and no Docker? A throwaway one from Homebrew's `postgresql@16`:

```sh
PGBIN=/opt/homebrew/opt/postgresql@16/bin; S=$(mktemp -d)
$PGBIN/initdb -D "$S/pgdata" -U postgres -A trust --locale=C -E UTF8
LC_ALL=C $PGBIN/pg_ctl -D "$S/pgdata" -o "-p 54329 -c listen_addresses=127.0.0.1 -c unix_socket_directories='' -c fsync=off" -l "$S/pg.log" -w start
DATABASE_URL=postgres://postgres@127.0.0.1:54329/postgres npm test
$PGBIN/pg_ctl -D "$S/pgdata" -m fast -w stop
```

The options matter: without them `initdb` and `pg_ctl` fail on macOS (socket path too long, invalid locale).

After a change to `src/`, the deeper checks are in `.claude/skills/pg-throttle-checks`. Shipping a version is in `.claude/skills/pg-throttle-release`.
