#!/bin/sh
# Builds a directory with everything needed to run the compatibility tests
# and the benchmark on a target against its own ubusd, without Docker:
# cross compiled Go test binaries and benchmark client, optionally the C
# peer and benchmark client on libubus, run-on-target.sh and
# bench-on-target.sh. Nothing is copied to or run on any other host.
#
# Usage: compat/bundle.sh OUTDIR
#
# Environment:
#   ARCHS       targets: arm64 arm/7 arm/5 mips mipsle amd64
#               (default: "arm64")
#   UNIT=0      leave out the unit test binaries
#   PEER_ARCH   target to build compat/peer.c and compat/benchc.c for (needs a cross toolchain
#               with libubus and libubox for the release of the target)
#   TOOLCHAIN   toolchain directory (its bin/*-gcc is used)
#   SYSROOT     target directory with usr/include and usr/lib
#   STAGING_DIR exported for OpenWrt toolchains (default: dir of TOOLCHAIN)
#
# Example (OpenWrt 25.12 tree, read-only):
#   S=/path/to/openwrt/staging_dir
#   ARCHS=arm64 PEER_ARCH=arm64 \
#   TOOLCHAIN=$S/toolchain-aarch64_cortex-a53_gcc-14.3.0_musl \
#   SYSROOT=$S/target-aarch64_cortex-a53_musl compat/bundle.sh /tmp/ubusio-bundle
set -eu

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
out=${1:?usage: compat/bundle.sh OUTDIR}
mkdir -p "$out"
out=$(cd "$out" && pwd)
ARCHS=${ARCHS:-arm64}

for a in $ARCHS; do
	goarch=${a%%/*}
	goarm=
	gomips=
	case $a in
	arm/*) goarm=${a#*/} ;;
	mips | mipsle) gomips=softfloat ;;
	esac
	dir=$out/$goarch$goarm
	mkdir -p "$dir"
	echo "== $a -> $dir"
	(cd "$root" &&
		export CGO_ENABLED=0 GOOS=linux GOARCH="$goarch" GOARM="$goarm" GOMIPS="$gomips" &&
		go test -tags compat -c -o "$dir/ubusio-compat.test" . &&
		go build -ldflags='-s -w' -o "$dir/benchgo" ./compat/benchgo &&
		if [ "${UNIT:-1}" = 1 ]; then
			go test -c -o "$dir/unit-ubusio.test" . &&
				go test -c -o "$dir/unit-blobmsg.test" ./blobmsg &&
				go test -c -o "$dir/unit-blob.test" ./internal/blob
		fi)
	if [ "${PEER_ARCH:-}" = "$a" ]; then
		: "${TOOLCHAIN:?set TOOLCHAIN}" "${SYSROOT:?set SYSROOT}"
		cc=$(find "$TOOLCHAIN/bin" -name '*-gcc' | head -1)
		[ -n "$cc" ] || { echo "no gcc in $TOOLCHAIN/bin" >&2; exit 1; }
		for src in peer:-O1 benchc:-O2; do
			STAGING_DIR=${STAGING_DIR:-$(dirname "$TOOLCHAIN")} "$cc" "${src#*:}" -Wall \
				-o "$dir/${src%%:*}" "$here/${src%%:*}.c" \
				-I"$SYSROOT/usr/include" -L"$SYSROOT/usr/lib" -lubus -lubox
		done
		echo "   peer and benchc built with $cc"
	fi
	cp "$here/run-on-target.sh" "$here/bench-on-target.sh" "$here/pivot.awk" "$dir/"
	(cd "$root" && git rev-parse HEAD 2>/dev/null) >"$dir/COMMIT" || true
done
echo "Copy one architecture directory to the target and run ./run-on-target.sh or ./bench-on-target.sh there."
