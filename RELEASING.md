# Releasing

How maintainers cut a new `@werken/*` release to npm. Both packages
(`@werken/cloudevents` and `@werken/nestjs-google-pubsub`) are versioned and published **in
lockstep** — they always share the same version number.

Publishing uses **your local npm credentials** (`~/.npmrc`). There is intentionally **no CI publish
workflow**, so a release is never a side effect of merging.

## Tooling

Both phases use [release-it](https://github.com/release-it/release-it) +
[`@release-it/conventional-changelog`](https://github.com/release-it/conventional-changelog):

- **Phase 1** uses [`.release-it.json`](./.release-it.json) as a **prepare-only** config: it bumps
  the root and both packages, generates the `CHANGELOG.md` section, and commits — but does **not**
  tag, push, or publish.
- **Phase 2** uses [`.release-it.publish.json`](./.release-it.publish.json) with `--no-increment`
  (no bump): it tags `v<version>`, **pushes the tag itself** (`git.push`), creates a **GitHub
  release** named `v<version>` (`github.release`). The publish itself is
  [`scripts/publish.sh`](./scripts/publish.sh), which `pnpm run release:publish` runs right after
  release-it finishes — not as a release-it hook, because hooks never get a terminal for npm's
  authentication challenge (see Footguns). release-it's own npm plugin is disabled
  (`npm.publish: false`) so the publish goes through that script's `--filter "./packages/*"`
  allowlist, which is what stops an example that forgot `"private": true` from reaching npm.
  The CHANGELOG holds the notes; the GitHub release body is generated from it.

The internal dependency needs no re-pinning. `@werken/nestjs-google-pubsub` depends on
`@werken/cloudevents` as `workspace:^`, which pnpm rewrites to `^<version>` at publish time.

## Prerequisites

- **You can publish to the `werken` scope** — `npm org ls werken` should list you. A scope is not
  created implicitly by publishing, so the organisation has to exist first.
- You are logged in: `npm whoami` prints your username. If it prints `E401`, run `npm login`.
- The GitHub CLI is authenticated (`gh auth status`).
- `main` is green and you are up to date: `git checkout main && git pull`.

> **`main` is not branch-protected in this repo**, so Phase 1 can commit and push straight to
> `main`. If a ruleset is added later, run Phase 1 on a `chore/release-*` branch and merge it via
> PR before Phase 2 — the configs need no change for that.

## Choosing the version

Versions follow [SemVer](https://semver.org/), derived from the
[Conventional Commits](https://www.conventionalcommits.org/) since the last release:

| Commits since last release           | Bump      |
| ------------------------------------ | --------- |
| `fix:`                               | **patch** |
| `feat:`                              | **minor** |
| any `!` or `BREAKING CHANGE:` footer | **major** |

release-it computes the recommended bump from the last git tag, so pass the version explicitly
whenever the history and the registry might disagree — and always for the first release of a line,
where there is nothing to compute from.

> **Merge content PRs with a merge commit or rebase, not squash.** Squashing collapses the
> individual `feat:`/`fix:`/`!` commits into one, so conventional-changelog can no longer detect the
> bump or list the changes. (The Phase 1 release commit itself is a single commit — squash it
> freely if it goes through a PR.)

## Phase 1 — prepare the version bump

Run from an up-to-date `main`. Set `VERSION` to the release you are cutting — deliberately left
empty, so pasting this unedited does nothing rather than cutting whatever number the docs happened
to carry.

The bump is gated on `VERSION` rather than merely checked. `${VERSION:?...}` on its own line would
not do: it aborts a script, but an **interactive** shell only prints the message and carries on to
the next line — which is the paste this guard exists for.

```bash
VERSION= # ← set this first, e.g. VERSION=0.4.0

# Prepare-only: bumps the root and both packages, writes the CHANGELOG section, and commits
# "chore: release v$VERSION". Nothing is tagged, pushed, or published.
if [ -z "$VERSION" ]; then
  echo "VERSION is empty — set it to the release you are cutting, e.g. VERSION=0.4.0" >&2
else
  pnpm exec release-it "$VERSION" --ci
fi
```

Verify, then push:

```bash
pnpm run build && pnpm test
git push origin main
```

## Phase 2 — tag & publish

Phase 2 takes no version argument. `--no-increment` means "publish what Phase 1 already committed",
so there is nothing here to keep in sync with the version — and nothing to get wrong. It first checks
that the committed version is not already tagged, locally or on the remote, and stops with a
pointer to Phase 1 if it is: release-it itself only warns and keeps prompting.

The simplest path prompts for npm's authentication interactively, which avoids racing a one-time
password's ~30 second expiry. **Run it in a real terminal of your own**, not through a tool that
runs commands without a TTY (an agent's shell, a `!`-prefixed command in Claude Code, a CI step).
`release:publish` runs release-it first, then `scripts/publish.sh` in the same terminal; depending on
your npm account, the challenge is either a one-time password or a browser approval — pnpm prints
a link and a QR code; open it and approve before the command can finish.

```bash
git checkout main
git pull
pnpm install --frozen-lockfile
pnpm run build && pnpm test          # dist/ must exist — `files` ships only dist

# Prompts before tagging, pushing, creating the GitHub release, and publishing.
pnpm run release:publish
```

For automation, run release-it without prompts, then pass a one-time password to the publish.
Generate it immediately before running. An account that authenticates by browser approval cannot
publish without a terminal at all.

```bash
pnpm exec release-it --no-increment --ci --config .release-it.publish.json
NPM_OTP=123456 sh scripts/publish.sh
```

Either way release-it pushes the tag and creates the GitHub release — there is no separate
`git push origin v<version>` step.

Verify:

Read the version back out of the repo rather than retyping it. Phase 1 committed it, so this cannot
disagree with what was just released — and a checklist that silently checks the wrong version, or
an empty one, is worse than no checklist.

```bash
VERSION=$(node -p "require('./package.json').version")

for p in cloudevents nestjs-google-pubsub; do printf "@werken/%s: " "$p"; npm view "@werken/$p" version; done
git ls-remote --tags origin "v$VERSION"   # the tag reached the remote
gh release view "v$VERSION" --json name,isDraft

# What actually shipped, from the registry rather than the local build — a stale or missing dist
# publishes silently and cannot be undone.
npm pack "@werken/nestjs-google-pubsub@$VERSION" --silent | xargs tar -tzf | head
```

## Footguns

- **Build before Phase 2.** Both packages ship `files: ["dist"]` and nothing regenerates it during
  publish. Publishing without a build produces packages containing only `package.json` and the
  README, and that cannot be undone — see below.
- **`release-it --dry-run` still executes the lifecycle hooks.** `before:bump` runs `npm version`,
  which **mutates** every package.json. It is not side-effect-free — run it on a throwaway branch
  you can discard, not on `main`.
- **Don't run `pnpm run release -- … --ci`.** pnpm forwards the literal `--`, which yargs treats as
  "end of options", so `--ci` is parsed as a positional and release-it stays **interactive** (then
  hangs in a non-TTY shell). Use `pnpm exec release-it <version> --ci`.
- **Never move the publish back into a release-it hook.** release-it 21 runs a string hook through
  `child_process.exec`, which pipes stdin, stdout and stderr — so a hook never has a terminal, however
  the release was started. npm's challenge cannot be shown and pnpm fails with
  `ERR_PNPM_OTP_NON_INTERACTIVE` **after the tag and GitHub release already exist**. Until 0.9.0 the
  publish was an `after:release` hook, and it failed this way on 0.7.0, 0.8.0 and 0.9.0 even from a
  real terminal. `release:publish` now chains `scripts/publish.sh` after release-it instead, and a
  pnpm script passes its terminal through.
- **npm will ask for authentication, and nothing without a terminal can answer it.** A package
  being created for the first time always triggers the challenge, and accounts set to "auth and
  writes" get it on every publish. Run Phase 2 in your own terminal; without one (CI, an agent's
  shell, Claude Code's `!` prefix) only a one-time password passed through `NPM_OTP` works, and
  codes expire in about 30 seconds. To recover a release that tagged but did not publish, see
  Troubleshooting.
- **pnpm's ✅ is not proof the version is on the registry.** Check `npm view @werken/<pkg> versions`
  rather than trusting the publish output: on 0.7.0 and 0.7.1 the version only appeared once the
  browser approval was completed, though pnpm had already reported success. Even after a real
  publish, allow a few minutes — the version listing can lead the tarball download, which can 404
  for several minutes, so `npm pack` in the verify step may need a retry.
- **Publishing is irreversible.** npm does not allow re-publishing a version+name, and unpublishing
  public packages is heavily restricted. If a Phase 2 publish fails partway, re-running is safe:
  `pnpm -r publish` **skips versions already on the registry** and publishes only the missing ones.
- **`git push` runs a semgrep pre-push hook (~60s)** — don't kill it early. Tag-only pushes are
  fast.

## Troubleshooting

**npm has a version that `main` never tagged.** This happens if a release published but the tag was
never pushed. Do **not** re-publish that version: move to the next version number, document the
orphaned one, and release forward.

**`pnpm -r publish` fails with `ENEEDAUTH`.** Your `~/.npmrc` token has expired. Run `npm login` and
re-run Phase 2 — already-published packages are skipped.

**The tag and the GitHub release exist, but npm does not have the version.** Phase 2 got as far as
publishing and stopped there — typically `ERR_PNPM_OTP_NON_INTERACTIVE` (no terminal for npm's
challenge), or a challenge that was never approved. Do **not** re-run `pnpm run release:publish`:
it would try to create the tag and the release again. From the tagged commit, in your own terminal,
build and run only the publish step, then approve npm's challenge when it appears:

```bash
git checkout "v$(node -p "require('./package.json').version")"   # or stay on main if it is the tag
pnpm install --frozen-lockfile
pnpm run build                         # dist/ must match the tag — it is what ships
sh scripts/publish.sh                  # the same publish release:publish runs, --filter included
```

Already-published packages are skipped, so this is safe to repeat. Then run the verify block above.
