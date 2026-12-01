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

echo "== go test"
go test -race -count=1 ./...

echo "== cross-build (CGO_ENABLED=0)"
outdir=$(mktemp -d)
trap 'rm -r "$outdir"' EXIT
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

echo "== ok"
