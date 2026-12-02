#!/bin/sh
# Builds the programs of compat/size for the router architectures with the
# usual flags and prints the sizes (see docs/size.md). Stdlib only.
set -eu
cd "$(dirname "$0")/.."
out=$(mktemp -d)
trap 'rm -r "$out"' EXIT
printf '%-10s %12s %12s\n' program linux/arm64 linux/mipsle
for p in hello minicall base full httpbase httpfull; do
	line=$(printf '%-10s' "$p")
	for t in arm64 mipsle; do
		mips=
		[ "$t" = mipsle ] && mips=softfloat
		CGO_ENABLED=0 GOOS=linux GOARCH=$t GOMIPS=$mips \
			go build -trimpath -buildvcs=false -ldflags='-s -w' -o "$out/$p-$t" "./compat/size/$p"
		line="$line $(printf '%12d' "$(wc -c <"$out/$p-$t")")"
	done
	echo "$line"
done
