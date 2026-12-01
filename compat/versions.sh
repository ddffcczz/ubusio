# Upstream commits packaged by the OpenWrt releases under test.
# Sourced by build.sh and run.sh.

LIBUBOX_URL=${LIBUBOX_URL:-https://git.openwrt.org/project/libubox.git}
UBUS_URL=${UBUS_URL:-https://git.openwrt.org/project/ubus.git}

# name:libubox-commit:ubus-commit
VERSIONS="
openwrt-25.12:7dd127841e82eb1cfb61185da37dde7b9bd9ba6d:24864e7840b3a02a9ef76284a373f6b2f00b8a9b
openwrt-21.02:b14c4688612c05c78ce984d7bde633bce8703b1e:4fc532c8a55ba8217ad67d7fd47c5eb9a8aba044
"
