#!/bin/sh
# Stops `pnpm run release:publish` before release-it starts when the version Phase 1 committed is
# already tagged — that is, when there is nothing new to release.
#
# release-it does not refuse on its own: it warns "Tag already exists" and carries on prompting, so
# a re-run against a finished release reaches the GitHub release step (which then fails, the
# release already existing) or, failing that, a publish that skips every package. Nothing breaks,
# but it is confusing, and the usual cause is simply that Phase 1 has not been run for the next
# version yet. Checked both locally and on the remote, since either can be missing the tag.
set -e

version=$(node -p "require('./package.json').version")
tag="v$version"

if git rev-parse -q --verify "refs/tags/$tag" >/dev/null ||
  [ -n "$(git ls-remote --tags origin "refs/tags/$tag")" ]; then
  echo "ERROR: $tag is already tagged, so there is nothing new to release." >&2
  echo "Run Phase 1 for the next version first (see RELEASING.md)." >&2
  echo "To finish a release that was tagged but never reached npm, run: sh scripts/publish.sh" >&2
  exit 1
fi

echo "check-unreleased: $tag is not tagged yet — releasing it."
