#!/bin/sh
# Runs the bundled compatibility tests on a target (busybox sh is enough).
# Every test starts its own private ubusd on a socket in a temporary
# directory; the system bus is never used.
#
# Environment:
#   UBUSD     ubusd binary (default /sbin/ubusd)
#   UBUS      ubus CLI (default /bin/ubus)
#   PEER      libubus peer (default ./peer if present; without it the tests
#             that need it are skipped)
#   SOCKET    use an already running private ubusd
#             ("ubusd -s /tmp/x/ubus.sock") instead of starting one; tests
#             that restart the daemon or need ACL files are then skipped
#   ACL_USER  unprivileged user for the ACL test (needs root and the peer)
#   UNIT=1    also run the unit test binaries
#   RUN       test filter (default '^TestCompat')
set -u
cd "$(dirname "$0")" || exit 1
UBUSD=${UBUSD:-/sbin/ubusd}
UBUS=${UBUS:-/bin/ubus}
if [ -z "${PEER:-}" ] && [ -x ./peer ]; then PEER=$PWD/peer; fi
fail=0

[ -x "$UBUS" ] || { echo "no ubus CLI at $UBUS" >&2; exit 1; }
if [ -z "${SOCKET:-}" ]; then
	[ -x "$UBUSD" ] || { echo "no ubusd at $UBUSD" >&2; exit 1; }
fi
[ "$(id -u)" = 0 ] || echo "warning: not root: monitor and ACL tests cannot pass, and ubusd may refuse unprivileged publishing" >&2
[ -n "${PEER:-}" ] || echo "no libubus peer: tests that need it are skipped"

if [ "${UNIT:-0}" = 1 ]; then
	for t in unit-*.test; do
		echo "== $t"
		(cd /tmp && "$OLDPWD/$t" -test.count 1) || fail=1
	done
fi

echo "== compat ($(cat COMMIT 2>/dev/null))"
UBUSIO_UBUSD=$UBUSD \
	UBUSIO_SOCKET=${SOCKET:-} \
	UBUSIO_UBUS=$UBUS \
	UBUSIO_PEER=${PEER:-} \
	UBUSIO_ACL_USER=${ACL_USER:-} \
	./ubusio-compat.test -test.run "${RUN:-^TestCompat}" -test.count 1 -test.v -test.timeout 10m >compat.log 2>&1 || fail=1
grep -E '^(=== RUN|--- |PASS|FAIL|ok|panic)|SKIP' compat.log | grep -v '^=== RUN'
echo "passed: $(grep -c '^--- PASS' compat.log)  failed: $(grep -c '^--- FAIL' compat.log)  skipped: $(grep -c '^--- SKIP' compat.log)  (full log: $PWD/compat.log)"
exit $fail
