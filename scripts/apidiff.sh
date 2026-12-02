#!/bin/sh
# Compares the exported API of the public packages with a released version
# and fails if anything was removed or changed (additions are listed).
# Usage: scripts/apidiff.sh [ref]   (default v0.1.2)
set -eu
cd "$(dirname "$0")/.."
root=$(pwd)
ref=${1:-v0.1.2}
tmp=$(mktemp -d)
trap 'rm -r "$tmp"' EXIT
git archive "$ref" | tar -x -C "$tmp"
go build -o "$tmp/apidiff" ./scripts/apidiff
status=0
for pkg in . blobmsg; do
	(cd "$tmp/$pkg" && "$tmp/apidiff") >"$tmp/before.txt"
	(cd "$root/$pkg" && "$tmp/apidiff") >"$tmp/after.txt"
	removed=$(comm -23 "$tmp/before.txt" "$tmp/after.txt")
	added=$(comm -13 "$tmp/before.txt" "$tmp/after.txt")
	echo "== package $pkg: $(wc -l <"$tmp/before.txt" | tr -d ' ') items in $ref"
	if [ -n "$removed" ]; then
		echo "REMOVED OR CHANGED:"
		echo "$removed"
		status=1
	fi
	echo "added:"
	echo "$added" | sed 's/^/  /'
done
exit $status
