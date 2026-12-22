# Contributing to werken

Thanks for your interest in contributing! This document covers the basics.

## Prerequisites

- Node.js 22, 24 or 26 for development, tests and builds; `engines` declares `>=22` and CI runs
  all three majors as a matrix, for unit and integration tests alike (the SIGTERM drain test spawns
  a child process and is the most Node-version-sensitive code here). `.nvmrc` pins 24 for local
  development
- Node.js 24 to cut a release
- pnpm (the version is pinned by `packageManager`; use [Corepack](https://nodejs.org/api/corepack.html) or `npm i -g pnpm`)
- On Windows, use [WSL](https://learn.microsoft.com/windows/wsl/): the release scripts spawn
  `pnpm` and `npm` without a shell, and the git hooks run multi-line `sh` commands

## Setup

```bash
git clone https://github.com/camcima/werken.git
cd werken
pnpm install
```

`pnpm install` also installs the git hooks (`prepare` runs `lefthook install`; `lefthook` is allowed
to run its install script in `pnpm-workspace.yaml`). If the hooks are missing, run
`pnpm run hooks:install`.

## Development workflow

```bash
pnpm test              # run the unit tests
pnpm run test:watch    # watch mode
pnpm run lint          # type check (tsconfig.json), oxlint, deep-import and neutrality gates
pnpm run format        # format with oxfmt
pnpm run format:check  # check formatting without writing
pnpm run build         # dual ESM + CJS build of both packages
pnpm run verify:pack   # pack the tarballs and check them as a consumer would
```

CI and the release tooling rely on these scripts plus `test:coverage`, `release`, `release:tag`
and `prepare`; [RELEASING.md](./RELEASING.md#package-setup) lists all of them and the
devDependencies they need.

The repository is a pnpm workspace of two published packages (`packages/cloudevents` and
`packages/nestjs-google-pubsub`) and three private examples (`examples/*`).

## Quality gates

CI runs these (and `pnpm run lint` covers the type check, oxlint and the two `lint:*` gates). `pnpm run <name>`:

| Gate                     | What it enforces                                                                                                     |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------- |
| `build`                  | Dual ESM + CJS compile via project references                                                                        |
| `lint`                   | `typecheck`, oxlint (including a `no-restricted-imports` rule for Nest internals), then the two `lint:*` gates below |
| `typecheck`              | `tsc` over src, tests, the examples and the root configs                                                             |
| `format:check`           | oxfmt                                                                                                                |
| `test` / `test:coverage` | Vitest; `test:coverage` also writes `coverage/lcov.info` and the JUnit report                                        |
| `lint:no-deep-imports`   | Acceptance criterion 11: no `@nestjs/*/dist/*` or `/internal/*` imports                                              |
| `lint:neutrality`        | Acceptance criterion 13: no employer or domain nouns in `packages/*/src`                                             |
| `lint:dead-code`         | Knip: unused files, exports and dependencies across the workspace                                                    |
| `verify:pack`            | Packs both tarballs, loads every entry point as ESM and CommonJS, runs publint and attw                              |

The `lint:*` checks exist because this library is meant to be handed to another team and reused
unmodified. If a change seems to require the library to understand a domain concept, the design is
wrong: raise it rather than adding the term to the denylist.

## Git hooks

[Lefthook](https://github.com/evilmartians/lefthook) runs these checks:

- **pre-commit** (in parallel): `oxlint --deny-warnings` and `oxfmt --check` on staged files, plus
  `gitleaks git --pre-commit --staged --redact` when [gitleaks](https://github.com/gitleaks/gitleaks) is installed
- **commit-msg**: commitlint validates the message against Conventional Commits
- **pre-push**: gitleaks over the commits being pushed (`@{u}..HEAD`, or `origin/main..HEAD` on a
  branch with no upstream), when installed

`lefthook.yml` is copied from the camcima library standard, so the repo-specific checks are not hook
jobs: `lint:no-deep-imports` and `lint:neutrality` run as part of `pnpm run lint`, and `test`,
`typecheck`, `lint:dead-code` and semgrep run in CI (run them locally before pushing).

Install gitleaks if you can; CI scanning does not replace catching a secret before it is pushed.

## Conventional Commits

Commit messages and **pull request titles** must follow
[Conventional Commits](https://www.conventionalcommits.org/). Pull requests are squash-merged and
the squash title is what feeds `CHANGELOG.md`, so the `pr-title` check enforces it.

```
<type>[optional scope]: <description>

[optional body]

[optional footer(s)]
```

Common types: `feat`, `fix`, `docs`, `style`, `refactor`, `test`, `chore`, `build`, `ci`, `perf`.
`feat`, `fix`, `perf`, `revert`, `docs` and `refactor` appear in the changelog; the rest are hidden.
Type the title for what the change contains: a `fix:` that also adds public API undersells the release.

## Dead code

`pnpm run lint:dead-code` runs [Knip](https://knip.dev) over the whole workspace and fails on
unused files, exports or dependencies. It is a **pre-push** gate rather than pre-commit: resolving
the workspace graph is too slow to pay on every commit, and a symbol usually loses its last caller
a commit or two before a branch is finished.

It earns its place because the published API is deliberately narrow. Once `src/index.ts` stops
re-exporting the engine, an internal symbol that loses its last caller becomes genuinely
unreachable rather than "maybe someone imports it" — and nothing else notices. `tsc` does not
report an unused export, and oxlint only ever sees one file at a time.

Two things in `knip.ts` are worth knowing before you edit it:

- **`src/internal.ts` is aliased, not an entry point.** It is absent from the package's `exports`
  map, so only this repo's tests reach it, through a vitest alias. `knip.ts` teaches Knip the same
  alias so the report is truthful. It is deliberately not registered as an entry, because an
  entry's exports are exempt from the unused-export report — and a re-export there that no test
  uses is exactly the dead code worth hearing about.
- **The integration workers are entry points.** `dist-smoke-worker.*` and `sigterm-worker.mjs` are
  spawned as child processes rather than imported, so nothing in the module graph points at them.

## Tests

Test-driven: write the failing test first.

The suite is split in two, and each half runs in its own CI job:

| Command                     | Covers                                         | Needs                  |
| --------------------------- | ---------------------------------------------- | ---------------------- |
| `pnpm test`                 | unit tests                                     | nothing                |
| `pnpm run test:integration` | the integration suite, including both examples | `docker compose up -d` |

Neither command reports skipped tests, and that is deliberate. The two suites are separated by
config — `vitest.config.ts` excludes `tests/integration/**`, and `vitest.integration.config.ts`
owns it — rather than by runtime `skipIf` alone. A run that reports "6 skipped" is
indistinguishable from one where those tests silently stopped working, and that ambiguity is the
problem worth removing. On top of that, `pnpm run test:integration` sets
`WERKEN_REQUIRE_INTEGRATION=1`, which turns a missing backend into a failure instead of a skip. CI
sets the same flag, so the integration job cannot go green without actually running.

Integration tests use the Pub/Sub **emulator**, which supports schemas, so no GCP project or
credentials are needed:

```bash
docker compose up -d           # Pub/Sub emulator + Postgres, images matching CI
pnpm run build                 # the SIGTERM and dist-smoke tests run against dist/
pnpm run test:integration
docker compose down
```

The compose Postgres publishes on **55432**, not 5432, because a developer machine very often
already runs one there. That collision is silent — the container simply fails to publish and the
tests then talk to your database instead.

## Making changes

1. Create a feature branch from `main`.
2. Make your changes, with tests for any new or changed behavior.
3. Make sure `pnpm test`, `pnpm run lint`, `pnpm run format:check` and the three `lint:*` checks pass.
4. Update the documentation if the public API changes.
5. Open a pull request. CI must pass (`ci-ok` is the required check, plus `pr-title`).

## Dependencies

- pnpm refuses packages published less than 7 days ago (`minimumReleaseAge`); Dependabot waits
  the same 7 days before opening a PR.
- Install scripts are denied by default. Allowing one means an `allowBuilds` entry in
  `pnpm-workspace.yaml` with a reason.
- Security advisories are scanned by OSV-Scanner and the scan blocks CI. Ignoring one needs a
  per-advisory `[[IgnoredVulns]]` entry in `osv-scanner.toml` with an `ignoreUntil` date at most
  90 days out and a reason.

## Releasing

Maintainers: see [RELEASING.md](./RELEASING.md). Releases are published by CI; nothing is
published from a laptop.

## License

By contributing, you agree that your contributions will be licensed under the project's license.
