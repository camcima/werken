# Releasing

How maintainers cut a new release of `@werken/cloudevents` and `@werken/nestjs-google-pubsub`. Releases are prepared
through a pull request, tagged from `main`, and published **by CI** with npm
trusted publishing, so every version carries provenance.

There is no npm token, no 2FA prompt, no `GITHUB_TOKEN` to export and no admin
bypass: nothing is published from a laptop (apart from the one-time placeholder that
[bootstraps a brand-new package](#first-release-of-a-new-package)).

All packages are versioned and published in lockstep: they always share one version number, and
the `v<version>` tag must equal every published package's version.

## Overview

1. **Prepare (laptop, through a PR):** on a `chore/release-*` branch, `pnpm release` bumps the
   version, updates `CHANGELOG.md` and commits `chore(release): v<version>`. Open a PR and merge it.
2. **Tag (laptop, on `main`):** `pnpm release:tag` creates and pushes the annotated tag `v<version>`.
3. **Publish (CI):** the tag triggers `.github/workflows/release.yml`, whose `build` job
   verifies the tag against every package's version, builds, runs `verify:pack` and packs the
   tarballs with a read-only token; the `publish` job, the only one that can publish, publishes
   each tarball with provenance and creates the GitHub Release from the `CHANGELOG.md` section.

`main` is protected by the "Protect main" ruleset (PR required, squash only, required checks
`ci-ok` and `pr-title`), so the bump goes through a PR. The tag is the only thing pushed
directly, and tags matching `v*` can be created only by admins ("Protect release tags").

## Package setup

The workflows, hooks and `.release-it.json` call these package scripts, so every repo
defines all of them:

| Script          | Command                                                                                            | Used by                               |
| --------------- | -------------------------------------------------------------------------------------------------- | ------------------------------------- |
| `lint`          | `typecheck`, `oxlint --deny-warnings`, then the `lint:no-deep-imports` and `lint:neutrality` gates | CI, `release-it` `before:init`        |
| `format:check`  | `oxfmt --check`                                                                                    | CI                                    |
| `test`          | `vitest run`                                                                                       | CI, `release-it` `before:init`        |
| `test:coverage` | `vitest run --coverage` plus the JUnit reporter                                                    | CI (Node 22 leg, uploaded to Codecov) |
| `build`         | `sh scripts/build.sh` (dual ESM + CJS)                                                             | CI, `release.yml`, `after:bump`       |
| `verify:pack`   | `node scripts/verify-pack.mjs --with @nestjs/testing@^11`                                          | CI, `after:bump`                      |
| `release`       | `release-it`                                                                                       | Prepare the release commit (phase 1)  |
| `release:tag`   | `node scripts/release-guard.mjs tag`                                                               | Tag and push from `main` (phase 2)    |
| `prepare`       | `lefthook install`                                                                                 | `pnpm install` (git hooks)            |

Required devDependencies: `release-it`, `@release-it/conventional-changelog`, `publint`,
`@arethetypeswrong/cli` (`verify-pack.mjs` runs `publint` and `attw`), `lefthook`,
`@commitlint/cli` and `@commitlint/config-conventional`, `oxlint`, `oxlint-tsgolint` (the
type-aware rules) and `oxfmt` (pinned exactly, Dependabot `oxc` group), plus whatever `lint`, `format:check`,
`test` and `build` use.

`verify:pack` here runs the **full attw profile** (no `--attw-profile`), which also checks
`node10` resolution. `@werken/nestjs-google-pubsub` ships `typesVersions` for its `./testing`
subpath and `@werken/cloudevents` has one root entry that `node10` resolves through `types`, so both
pass it. `--with @nestjs/testing@^11` installs the optional peer that the `./testing` entry point
imports, so it can be loaded. The same arguments are used by the "Verify packed tarballs" step of
the `build` job in `release.yml` (keep them identical).

The repo-specific lockstep hooks in `.release-it.json` run `npm version` in every workspace
(`before:bump`) and re-lock (`pnpm install --lockfile-only`, first in `after:bump`) before the
standard `build` and `verify:pack`.

The repo also keeps `lint:no-deep-imports`, `lint:neutrality` and `lint:dead-code` (see
[CONTRIBUTING.md](./CONTRIBUTING.md#quality-gates)); `lint:no-deep-imports` and `lint:neutrality` run inside `lint`; CI runs `lint:dead-code` on every `Test` leg.

## Prerequisites

- Node.js 24 and `pnpm install` done (the `prepare` script installs the git hooks).
- Each published package has a **trusted publisher** on npmjs.com naming this repository and the
  workflow file `release.yml` (npm validates the calling workflow's filename).
- `main` is green and you are up to date: `git checkout main && git pull`.

## First release of a new package

npm only lets you add a trusted publisher to a package that already exists, so CI cannot publish
a brand-new package name. `release-guard.mjs publish` checks every package before publishing
anything and stops with "`<name>` does not exist on npm yet" instead of publishing half a
release. The package owner bootstraps each new package once, by hand:

1. Publish a placeholder version under a non-`latest` dist-tag:

   ```bash
   mkdir -p /tmp/bootstrap && cd /tmp/bootstrap
   printf '{ "name": "%s", "version": "0.0.0-bootstrap.0" }\n' "<package-name>" > package.json
   npm login
   npm publish --access public --tag bootstrap
   ```

   A package needs a `latest` tag, so npm may point `latest` at the placeholder too; the first
   stable release from CI moves it.

2. On npmjs.com, open the package's **Settings** and add a **trusted publisher**: GitHub Actions,
   owner `camcima`, this repository, workflow filename `release.yml`, no environment.
3. In the same settings, set **Publishing access** to "Require two-factor authentication and
   disallow tokens".
4. Release normally (phases 1 to 3 below). Optionally remove the placeholder tag afterwards with
   `npm dist-tag rm <package-name> bootstrap`.

Both existing packages have their trusted publisher, and CI has published them since v0.10.0.

## Choosing the version

Versions follow [SemVer](https://semver.org/), derived from the
[Conventional Commits](https://www.conventionalcommits.org/) since the last release:

| Commits since last release           | Bump      |
| ------------------------------------ | --------- |
| `fix:`                               | **patch** |
| `feat:`                              | **minor** |
| any `!` or `BREAKING CHANGE:` footer | **major** |

While the version is 0.x, a breaking change bumps the **minor** instead, as in 0.8.0, 0.9.0 and
0.10.0. A `^0.x.y` range does not cross minors, so consumers still opt in to it. Moving to 1.0.0 is a
deliberate decision to call the API stable, not something a `!` triggers.

The version is always passed explicitly (`ignoreRecommendedBump: true`), so the semver decision
stays with the maintainer. Pre-releases use `-alpha.N`, `-beta.N` or `-rc.N`; CI publishes them
under the matching dist-tag and marks the GitHub Release as a pre-release.

Squash titles are what the changelog parses (the `pr-title` check enforces the format), so
type each PR title for what it contains.

## Phase 1: prepare the release PR

```bash
VERSION=1.2.3
git checkout main && git pull
git checkout -b chore/release-$VERSION
pnpm release $VERSION
```

`release-it` first runs `scripts/release-guard.mjs prepare`, which fails unless you are on a
`chore/release-*` branch with a clean working tree, then lint and tests. It then bumps the
version, writes the `CHANGELOG.md` section, rebuilds, runs `verify:pack` and commits
`chore(release): v$VERSION`. It does **not** tag, push, publish or create a GitHub Release.

Push and open the PR (title `chore(release): v$VERSION`):

```bash
git push -u origin chore/release-$VERSION
gh pr create --base main --title "chore(release): v$VERSION" --body "Release v$VERSION"
```

Wait for CI, then squash-merge. Review the generated `CHANGELOG.md` section in the PR: it is
the text the GitHub Release will show, and you can hand-edit it before merging.

## Phase 2: tag from `main`

```bash
git checkout main && git pull
pnpm release:tag
```

`scripts/release-guard.mjs tag` fails if the tag already exists locally or on the remote, if the
working tree is dirty or if `HEAD` is not `origin/main`. Otherwise it creates and pushes `v<version>`.

## Phase 3: CI publishes

Watch the **Release** workflow run. It fails before publishing if the tag does not equal every
published package's version, or if the `CHANGELOG.md` section for the version is empty.

Verify:

```bash
npm view @werken/cloudevents version
npm view @werken/nestjs-google-pubsub version
gh release view v$VERSION
```

and check the provenance badge on the package's npm page.

## Known limitations

- **Stable backports.** CI publishes every stable version as `latest` and marks its GitHub Release
  as "Latest", so a backport such as `v1.4.3` after `v2.0.0` would move both back to the 1.x line.
  Backports are out of scope for the automated flow: open an issue first, or publish the backport
  manually under an explicit dist-tag (for example `--tag v1-latest`).

- **Issue links in the changelog.** The shared `.release-it.json` cannot set
  `parserOpts.issuePrefixes` to "`#` followed by a digit": the commit parser escapes string
  prefixes, and JSON cannot hold a regular expression. Text like `#fff` in a commit body may
  therefore be linked as an issue. If that bites, use a `.release-it.cjs` with
  `parserOpts: { issuePrefixes: [/#(?=\d)/] }` in that repo.

## Troubleshooting

**The Release workflow failed before publishing.** Fix the cause (for example an empty
changelog section) on `main`, then move the tag: delete it on the remote
(`git push origin :refs/tags/v$VERSION`, admin only) **and** locally (`git tag -d v$VERSION`;
`release:tag` refuses a tag that exists locally), then run `pnpm release:tag` again.

**"`<name>` does not exist on npm yet".** The package has never been published, so it has no
trusted publisher. Bootstrap it ([First release of a new package](#first-release-of-a-new-package)),
then re-run the failed workflow; nothing was published.

**The workflow failed partway through publishing a monorepo.** Re-run the failed jobs: the
publish step skips versions that already exist on npm and publishes only the missing ones, and
the GitHub Release step skips an existing release.

**`pnpm release` refuses to start.** `release-guard.mjs prepare` requires a `chore/release-*`
branch and a clean tree. Do not run it on `main`; the ruleset would reject the push anyway.

**`release-it --dry-run` still runs the hooks.** `before:init` and `after:bump` execute, and
`after:bump` builds. Run a dry run on a throwaway branch.
