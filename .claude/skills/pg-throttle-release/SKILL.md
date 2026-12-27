---
name: pg-throttle-release
description: Use when a pg-throttle change is ready to ship - committing, opening or merging its pull request, cutting a release, publishing to npm, or tidying branches and tags afterwards.
---

# Releasing pg-throttle

A release is a GitHub release whose tag is the version in package.json. Publishing it starts `publish.yml`, which publishes to npm through Trusted Publishing: no token exists anywhere.

Committing, pushing, merging and releasing each need the maintainer's word, for this release. He reviews every change himself first.

| Step | Done when |
|---|---|
| 1. Version and notes | package.json, package-lock.json, CHANGELOG.md and MIGRATION.md agree |
| 2. Pull request | all six CI jobs are green on the commit you will merge |
| 3. Merge | `master` is a merge commit and CI is green on it |
| 4. Release | the tag is on that merge commit and `publish.yml` is green |
| 5. Check npm | the published package installs and runs |
| 6. Tidy | local and GitHub are identical: one branch, the same tags |

## 1. Version and notes

- semver.org, strictly. While the major is 0: a breaking change raises the minor, anything else the patch.
- `npm version <x.y.z> --no-git-tag-version` changes package.json and the lock file together.
- CHANGELOG.md: the `[Unreleased]` entries move under `## [x.y.z] - <the day of the release>`. If the release slips a day, the date changes.
- MIGRATION.md lists what breaks, a line or two each. No breaking change, no new section.
- `npm pack --dry-run` shows what will be published: 10 files, from `files` in package.json.

## 2. Pull request

```bash
git push -u origin <branch>
gh pr create --base master --title "<what changed>" --body-file <file>
gh pr checks <N> --watch
```

CI runs Node 22, 24 and 26 against Postgres 15 and 19. Only one of those pairs can be run locally, so read a red job's log before assuming a flaky test: `gh run view <run> --log-failed`.

## 3. Merge

```bash
gh pr merge <N> --merge --delete-branch
git switch master && git pull --ff-only
```

Always a merge commit; that is how every earlier pull request went in. The push to `master` starts CI once more: wait for it before the release.

## 4. Release

```bash
V=$(node -p "require('./package.json').version")
git tag -l "$V"; git ls-remote --tags origin "$V"     # both empty
gh release create "$V" --target master --title "$V" --notes-file <the CHANGELOG section for this version>
gh run watch $(gh run list --workflow publish.yml --limit 1 --json databaseId --jq '.[0].databaseId') --exit-status
```

The tag is the bare version, no `v`: `publish.yml` refuses a tag that differs from package.json.

If the publish step fails with `npm error 404 Not Found - PUT https://registry.npmjs.org/pg-throttle`, npm does not trust the workflow. The 404 means "no permission", not "no package". That trust is set on npmjs.com (pg-throttle → Settings → Trusted Publisher → GitHub Actions: user `Bayramooov`, repository `pg-throttle`, workflow filename `publish.yml`, no environment) and only the maintainer can do it. Every field is case-sensitive, npm checks nothing when the entry is saved, and an entry cannot be edited, only deleted and made again. On 0.2.0 the entry was first missing and then had the user name in lower case; both gave the same 404.

The workflow itself is not the cause when the log shows npm 11.5.1 or newer and the tarball listing before the error. The job's "GITHUB_TOKEN Permissions" block never lists `id-token`, also when it is granted.

Afterwards run the failed job again; the release and the tag stay as they are:

```bash
gh run rerun <run> --failed && gh run watch <run> --exit-status
```

Never publish from a laptop instead: the package would lose its provenance.

A version that reached npm cannot be published again. A release that went out wrong is answered with the next patch version.

## 5. Check npm

```bash
npm view pg-throttle version dist.attestations.provenance.predicateType
T=$(mktemp -d) && cd "$T" && npm init -y >/dev/null && npm install pg-throttle@<x.y.z> pg
```

Then run one job through it against a real Postgres: `setup`, `createWorker`, `addJob`, wait for `completed`, `stop`. The local npm cache can show the old version for minutes: add `--prefer-online`, and check with `npm audit signatures` that the package carries its attestation.

## 6. Tidy

```bash
git fetch --prune --tags origin
git switch master && git reset --hard origin/master
git branch --format='%(refname:short)' | grep -v '^master$'      # delete what is listed: git branch -D
git ls-remote --heads --tags origin                               # master, and one tag per release
git status -sb; git rev-parse HEAD origin/master
```

Done when the last line prints one commit twice, the status shows nothing, and the tags on both sides are the same list.
