#!/bin/sh
# Usage: check-sandbox-entitlement.sh <path to a signed .appex or .app>
#
# Fails unless the code signature carries com.apple.security.app-sandbox = true
# (PlugInKit ignores an unsandboxed Finder Sync extension).
#
# `codesign -d --entitlements` changed its flags and output across macOS
# releases ('- --xml' vs ':-', a blob header before the plist, a deprecation
# warning on stderr), and the Intel and Apple Silicon runners are not on the
# same macOS. So: try each form, read the raw bytes with grep -a instead of
# piping into plutil, and print what every form returned when none matches.
set -u

target=${1:?usage: check-sandbox-entitlement.sh <path>}
out=$(mktemp "${TMPDIR:-/tmp}/entitlements.XXXXXX")
trap 'rm -f "$out"' EXIT

for form in ":-" "- --xml" "-"; do
	# $form is deliberately unquoted: "- --xml" is two arguments.
	# shellcheck disable=SC2086
	codesign -d --entitlements $form "$target" >"$out" 2>&1 || true
	if grep -a -A1 'com.apple.security.app-sandbox' "$out" | grep -aq '<true/>'; then
		echo "sandbox entitlement present on $target (codesign --entitlements $form)"
		exit 0
	fi
	echo "--- codesign -d --entitlements $form (no sandbox entitlement found):" >&2
	cat -v "$out" | head -40 >&2
done

echo "::error::$target is not signed with com.apple.security.app-sandbox" >&2
exit 1
