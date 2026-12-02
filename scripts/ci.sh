#!/bin/sh
# Local/CI gate: formatting, vet, unit tests, cross-compilation.
set -eu

cd "$(dirname "$0")/.."

echo "== gofmt"
unformatted=$(gofmt -l .)
if [ -n "$unformatted" ]; then
	echo "gofmt needed:" >&2
	echo "$unformatted" >&2
	exit 1
fi

echo "== go vet"
go vet ./...

# Minimum statement coverage, percent. Set a few points below the measured
# values (root 86.6, blobmsg 86.2, internal/blob 95.0, total 86.6) so that
# noise does not fail the build but a real drop does. internal/fakeubusd is
# a test-only stand-in, compat/ holds benchmark and size programs; both are
# excluded.
MIN_TOTAL=${MIN_TOTAL:-84}
MIN_PKG="ubusio:84 ubusio/blobmsg:84 ubusio/internal/blob:92"

workdir=$(mktemp -d)
outdir=$workdir/bin
mkdir "$outdir"
trap 'rm -r "$workdir"' EXIT

echo "== go test (race, coverage)"
if ! go test -race -count=1 -coverprofile="$workdir/cover.out" ./... >"$workdir/test.log" 2>&1; then
	cat "$workdir/test.log"
	exit 1
fi
cat "$workdir/test.log"

echo "== coverage"
grep 'coverage:' "$workdir/test.log" | grep -v -e fakeubusd -e /compat/ -e /scripts/ || true
grep -v -e '/internal/fakeubusd/' -e '/compat/' -e '/scripts/' "$workdir/cover.out" >"$workdir/cover-nofake.out"
total=$(go tool cover -func="$workdir/cover-nofake.out" | awk '/^total:/ { sub("%", "", $3); print $3 }')
echo "total (without internal/fakeubusd, compat/ and scripts/): $total% (minimum $MIN_TOTAL%)"
fail=0
if ! awk -v t="$total" -v m="$MIN_TOTAL" 'BEGIN { exit !(t + 0 >= m + 0) }'; then
	echo "coverage below minimum: total $total% < $MIN_TOTAL%" >&2
	fail=1
fi
module=$(go list -m)
for entry in $MIN_PKG; do
	pkg=${entry%%:*}
	min=${entry##*:}
	pkg=$module${pkg#ubusio}
	got=$(awk -v p="$pkg" '$1 == "ok" && $2 == p { for (i = 1; i <= NF; i++) if ($i == "coverage:") { v = $(i + 1); sub("%", "", v); print v } }' "$workdir/test.log")
	if [ -z "$got" ]; then
		echo "no coverage result for $pkg" >&2
		fail=1
	elif ! awk -v t="$got" -v m="$min" 'BEGIN { exit !(t + 0 >= m + 0) }'; then
		echo "coverage below minimum: $pkg $got% < $min%" >&2
		fail=1
	fi
done
[ "$fail" -eq 0 ] || exit 1

echo "== lifecycle stress (race, ${STRESSTIME:-20s})"
UBUSIO_STRESS=${STRESSTIME:-20s} go test -race -count=1 -run TestLifecycleStress .

echo "== cross-build (CGO_ENABLED=0)"
for target in linux/amd64 linux/386 linux/arm64 linux/arm/5 linux/arm/7 linux/mips linux/mipsle; do
	os=${target%%/*}
	rest=${target#*/}
	arch=${rest%%/*}
	arm=
	if [ "$arch" = arm ]; then arm=${rest#*/}; fi
	echo "   $target"
	CGO_ENABLED=0 GOOS=$os GOARCH=$arch GOARM=$arm go vet ./...
	CGO_ENABLED=0 GOOS=$os GOARCH=$arch GOARM=$arm go test -c -o "$outdir/" ./...
done

# Platforms without SCM_RIGHTS must keep compiling (library, tests and
# stand-in); they are only built and vetted.
echo "== compat tests and benchmark programs vet"
CGO_ENABLED=0 GOOS=linux go vet -tags compat .

echo "== other platforms (build and vet only)"
for target in windows/amd64 plan9/amd64 freebsd/amd64 darwin/arm64; do
	os=${target%%/*}
	arch=${target#*/}
	echo "   $target"
	CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build ./...
	CGO_ENABLED=0 GOOS=$os GOARCH=$arch go vet ./...
done

echo "== ok"
