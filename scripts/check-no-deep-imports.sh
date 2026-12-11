#!/bin/sh
# Acceptance criterion 11 — no import from a Nest path containing /dist/ or /internal/.
#
# Nest 12's ESM migration calls out deep imports as a breaking hazard, and a transport strategy is
# exactly the kind of code that tends to reach inside. Where a type is not publicly exported,
# re-declare a minimal structural type locally instead (§2.3).
#
# A backstop to oxlint's no-restricted-imports (the override in .oxlintrc.json, which covers .ts,
# .js, .cjs and .mjs and parses imports properly). This script is independent of the linter: it
# matches the quoted specifier itself rather than any one import syntax or file type: `from "…"`, a side-effect `import "…"`, `require("…")` and `import("…")` all contain it,
# and a specifier cannot wrap onto another line even when the import statement does.
set -e

# Resolved from the script, not the working directory, so running it from elsewhere checks the
# repository rather than silently finding nothing.
root=$(CDPATH='' cd -- "$(dirname -- "$0")/.." && pwd)
cd "$root"

# Spelled out rather than globbed into grep: an unmatched glob reaches grep as a literal path, and
# a failed scan must never read as a clean one.
dirs=""
for dir in packages/*/src; do
  [ -d "$dir" ] && dirs="$dirs $dir"
done
if [ -z "$dirs" ]; then
  echo "ERROR: no packages/*/src directories under $root — nothing to scan." >&2
  exit 1
fi

# Every source extension the build accepts (tsconfig.base.json sets allowJs).
set -f
INCLUDES="--include=*.ts --include=*.mts --include=*.cts --include=*.tsx --include=*.js --include=*.mjs --include=*.cjs --include=*.jsx"

# A bare `@nestjs/core/dist` is as much a deep import as `@nestjs/core/dist/x.js`: it resolves to
# the directory's index.
PATTERN="['\"\`]@nestjs/[^'\"\`]*/(dist|internal)(/[^'\"\`]*)?['\"\`]"

# grep exits 1 for "no matches" and 2 for an error. Only the first is a pass.
set +e
# shellcheck disable=SC2086 # word splitting of $INCLUDES and $dirs is intended
matches=$(grep -rnE $INCLUDES "$PATTERN" $dirs)
status=$?
set -e

if [ "$status" -gt 1 ]; then
  echo "ERROR: no-deep-imports scan failed (grep exit $status)." >&2
  exit 1
fi

if [ -n "$matches" ]; then
  echo "ERROR: deep import into Nest internals (acceptance criterion 11)." >&2
  echo "$matches" >&2
  echo "" >&2
  echo "Import from a public entry point (@nestjs/common, @nestjs/core, @nestjs/microservices)." >&2
  echo "If the type is not publicly exported, re-declare a minimal structural type locally." >&2
  exit 1
fi

# shellcheck disable=SC2086
scanned=$(grep -rlE $INCLUDES "" $dirs | wc -l)
if [ "$scanned" -eq 0 ]; then
  echo "ERROR: no source files found under$dirs — nothing was scanned." >&2
  exit 1
fi

echo "no-deep-imports: OK ($scanned files)"
