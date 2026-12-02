#!/bin/sh
# Builds libubox and ubus (ubusd, ubus CLI, libubus) for every version in
# versions.sh, plus the C test peer, into $WORK/<version>/.
#
# Requirements: git, cmake, make, a C compiler, pkg-config, json-c
# headers (Debian: libjson-c-dev). Linux only.
#
# Usage: compat/build.sh [workdir]   (default: compat/build)
set -eu

here=$(cd "$(dirname "$0")" && pwd)
. "$here/versions.sh"
WORK=${1:-$here/build}
mkdir -p "$WORK/src"
WORK=$(cd "$WORK" && pwd)

fetch() { # url dir
	if [ ! -d "$2/.git" ]; then
		git clone --quiet "$1" "$2"
	else
		git -C "$2" fetch --quiet origin
	fi
}

fetch "$LIBUBOX_URL" "$WORK/src/libubox.git"
fetch "$UBUS_URL" "$WORK/src/ubus.git"

# Old releases do not build warning-free with current compilers; drop
# -Werror in the build copies only.
relax() {
	find "$1" -name CMakeLists.txt -exec sed -i \
		-e 's/-Werror=[a-z-]*//g' -e 's/-Werror//g' {} +
}

checkout() { # repo commit dest
	rm -rf "$3"
	git -C "$1" worktree prune
	git -C "$1" worktree add --quiet --detach "$3" "$2"
	relax "$3"
}

for v in $VERSIONS; do
	name=${v%%:*}
	rest=${v#*:}
	ubox_rev=${rest%%:*}
	ubus_rev=${rest#*:}
	out=$WORK/$name
	prefix=$out/prefix
	echo "== $name (libubox $ubox_rev, ubus $ubus_rev)"
	mkdir -p "$out"

	checkout "$WORK/src/libubox.git" "$ubox_rev" "$out/libubox"
	cmake -S "$out/libubox" -B "$out/libubox-build" \
		-DCMAKE_INSTALL_PREFIX="$prefix" -DBUILD_LUA=OFF -DBUILD_EXAMPLES=OFF \
		-DCMAKE_BUILD_TYPE=RelWithDebInfo >/dev/null
	make -s -C "$out/libubox-build" -j"$(nproc)" install >/dev/null

	checkout "$WORK/src/ubus.git" "$ubus_rev" "$out/ubus"
	cmake -S "$out/ubus" -B "$out/ubus-build" \
		-DCMAKE_INSTALL_PREFIX="$prefix" -DCMAKE_PREFIX_PATH="$prefix" \
		-DBUILD_LUA=OFF -DBUILD_EXAMPLES=OFF -DCMAKE_BUILD_TYPE=RelWithDebInfo \
		-DCMAKE_C_FLAGS="-I$prefix/include" >/dev/null
	make -s -C "$out/ubus-build" -j"$(nproc)" install >/dev/null

	cc -O1 -g -Wall -o "$out/peer" "$here/peer.c" \
		-I"$prefix/include" -L"$prefix/lib" -Wl,-rpath,"$prefix/lib" \
		-lubus -lubox
	cc -O2 -g -Wall -o "$out/benchc" "$here/benchc.c" \
		-I"$prefix/include" -L"$prefix/lib" -Wl,-rpath,"$prefix/lib" \
		-lubus -lubox
	echo "   ubusd: $prefix/sbin/ubusd"
	echo "   ubus:  $prefix/bin/ubus"
	echo "   peer:  $out/peer"
done
