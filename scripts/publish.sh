#!/bin/sh
# Publishes every public workspace package.
#
# The --filter allowlist is load-bearing: `pnpm -r publish` publishes every workspace that is not
# marked private, so an example that forgets `"private": true` would be published to npm as a real
# package — irreversibly. Restricting to ./packages/* makes that impossible by construction rather
# than by every example remembering to opt out.
#
# Run by `pnpm run release:publish` AFTER release-it has tagged, pushed and created the GitHub
# release — deliberately not as a release-it hook. release-it 21 runs a string hook through
# child_process.exec, which pipes stdin, stdout and stderr, so a hook never has a terminal however
# the release was started: npm's authentication challenge (a one-time password or a browser
# approval) cannot be shown, and pnpm dies with ERR_PNPM_OTP_NON_INTERACTIVE after the tag already
# exists. That happened on 0.7.0, 0.8.0 and 0.9.0. A pnpm script passes its terminal through, so
# chaining this after release-it in package.json gives the publish the terminal it needs.
#
# It can also be run on its own — `sh scripts/publish.sh` — to publish a release that is already
# tagged; versions already on the registry are skipped. For automation without a terminal, pass a
# one-time password in (a browser-approval account cannot be automated this way):
#
#   pnpm exec release-it --no-increment --ci --config .release-it.publish.json
#   NPM_OTP=123456 sh scripts/publish.sh
#
# Codes expire in about 30 seconds, so generate one immediately before running.
set -e

if [ -n "$NPM_OTP" ]; then
  exec pnpm -r --filter "./packages/*" publish --no-git-checks --otp "$NPM_OTP"
fi

exec pnpm -r --filter "./packages/*" publish --no-git-checks
