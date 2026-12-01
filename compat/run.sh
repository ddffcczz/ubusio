#!/bin/sh
# Runs the compatibility tests (compat_test.go) against real ubusd, the
# ubus CLI and a libubus C peer, for every version in versions.sh and
# every Go architecture in ARCHS. Non-native architectures run under
# qemu-user; the C side always runs natively.
#
# Requirements: everything build.sh needs, Go >= 1.23, and for foreign
# architectures qemu-user (qemu-aarch64, qemu-arm, ... in PATH, or
# binfmt_misc registrations).
#
# Environment:
#   ARCHS          space separated GOARCH[/GOARM] list
#                  (default: "amd64 arm64 arm/7" on x86_64 hosts)
#   WORK           build directory (default: compat/build)
#   ACL_USER       unprivileged user for the ACL test (root only;
#                  default: nobody when running as root)
#   SKIP_BUILD=1   reuse an existing build
#   TEST_FLAGS     extra flags for the test binaries (e.g. -test.v)
#   TESTBIN_DIR    directory with prebuilt test binaries named
#                  ubusio-compat-<goarch><goarm>.test (Go is then not
#                  needed on this host; build them elsewhere with
#                  CGO_ENABLED=0 GOOS=linux go test -tags compat -c)
set -eu

here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/.." && pwd)
. "$here/versions.sh"
WORK=${WORK:-$here/build}
ARCHS=${ARCHS:-"amd64 arm64 arm/7"}
TEST_FLAGS=${TEST_FLAGS:-}

if [ "${SKIP_BUILD:-0}" != 1 ]; then
	"$here/build.sh" "$WORK"
fi
WORK=$(cd "$WORK" && pwd)

if [ "$(id -u)" = 0 ]; then
	ACL_USER=${ACL_USER:-nobody}
else
	ACL_USER=
fi

qemu_for() { # goarch
	case $1 in
	amd64) echo qemu-x86_64 ;;
	arm64) echo qemu-aarch64 ;;
	arm) echo qemu-arm ;;
	386) echo qemu-i386 ;;
	mips) echo qemu-mips ;;
	mipsle) echo qemu-mipsel ;;
	*) echo "qemu-$1" ;;
	esac
}

case $(uname -m) in
x86_64) native=amd64 ;;
aarch64 | arm64) native=arm64 ;;
armv7* | armv6*) native=arm ;;
i?86) native=386 ;;
*) native=$(uname -m) ;;
esac
bindir=${TESTBIN_DIR:-$WORK/tests}
mkdir -p "$bindir"
[ -n "${TESTBIN_DIR:-}" ] || for a in $ARCHS; do
	goarch=${a%%/*}
	goarm=
	[ "$goarch" = arm ] && goarm=${a#*/}
	echo "== build test binaries $a"
	(cd "$root" && CGO_ENABLED=0 GOOS=linux GOARCH=$goarch GOARM=$goarm \
		go test -tags compat -c -o "$bindir/ubusio-compat-$goarch$goarm.test" . &&
		for pkg in . ./blobmsg ./internal/blob; do
			name=$(basename "$(cd "$pkg" && pwd)")
			CGO_ENABLED=0 GOOS=linux GOARCH=$goarch GOARM=$goarm \
				go test -c -o "$bindir/unit-$name-$goarch$goarm.test" "$pkg"
		done)
done

runner_for() { # goarch -> command prefix ("" = native or binfmt)
	if [ "$1" = "$native" ]; then
		return
	fi
	r=$(qemu_for "$1")
	if command -v "$r" >/dev/null 2>&1; then
		echo "$r"
	fi
}

fail=0

# Unit tests (no ubusd needed) on every architecture, so that e.g. 32-bit
# ARM decoding is exercised exactly like 64-bit.
for a in $ARCHS; do
	goarch=${a%%/*}
	goarm=
	[ "$goarch" = arm ] && goarm=${a#*/}
	runner=$(runner_for "$goarch")
	for bin in "$bindir"/unit-*-"$goarch$goarm".test; do
		[ -f "$bin" ] || continue
		chmod 755 "$bin"
		echo "== unit $(basename "$bin")"
		if (cd /tmp && $runner "$bin" -test.count 1 $TEST_FLAGS); then
			echo "PASS unit $(basename "$bin")"
		else
			echo "FAIL unit $(basename "$bin")"
			fail=1
		fi
	done
done

for v in $VERSIONS; do
	name=${v%%:*}
	prefix=$WORK/$name/prefix
	ubusd=$(find "$prefix" -type f -name ubusd | head -1)
	ubus=$(find "$prefix" -type f -name ubus -perm -u+x | head -1)
	for a in $ARCHS; do
		goarch=${a%%/*}
		goarm=
		[ "$goarch" = arm ] && goarm=${a#*/}
		bin=$bindir/ubusio-compat-$goarch$goarm.test
		runner=
		if [ "$goarch" != "$native" ]; then
			runner=$(qemu_for "$goarch")
			if [ -n "$runner" ] && ! command -v "$runner" >/dev/null 2>&1; then
				# Rely on binfmt_misc if registered.
				runner=
			fi
		fi
		echo "== $name / $a"
		# The ACL test re-executes the test binary as ACL_USER: only
		# natively, from a directory that user can reach.
		acl_user=
		if [ -n "$ACL_USER" ] && [ -z "$runner" ] && [ "$goarch" = "$native" ]; then
			acl_user=$ACL_USER
			tmp=$(mktemp -d)
			chmod 755 "$tmp"
			cp "$bin" "$tmp/"
			bin=$tmp/$(basename "$bin")
		fi
		chmod 755 "$bin"
		if LD_LIBRARY_PATH=$prefix/lib \
			UBUSIO_UBUSD=$ubusd UBUSIO_UBUS=$ubus UBUSIO_PEER=$WORK/$name/peer \
			UBUSIO_ACL_USER=$acl_user \
			$runner "$bin" -test.run '^TestCompat' -test.count 1 $TEST_FLAGS; then
			echo "PASS $name $a"
		else
			echo "FAIL $name $a"
			fail=1
		fi
	done
done
exit $fail
