#!/bin/sh
# The benchmark of bench.sh on a target such as an OpenWrt board, against
# the target's own ubusd and libubus. One command measures every scenario
# with both clients and writes a markdown report with a description of the
# stand. Needs only a small BusyBox. Run as root from a directory made by
# bundle.sh (benchgo, benchc, peer, pivot.awk). Every run starts a private
# ubusd on a socket in a temporary directory; the system bus is not used.
#
# Environment:
#   RUNS    repetitions of every scenario, alternating the clients
#           (default 5)
#   OUT     directory for report.md, the raw values and logs
#           (default /tmp/ubusio-bench-result)
#   UBUSD   ubusd binary (default /sbin/ubusd)
#   COMPAT=0, UNIT=0  leave out the compatibility or the unit tests, which
#           run after the benchmark when run-on-target.sh is present
set -u
here=$(cd "$(dirname "$0")" && pwd)
cd "$here" || exit 1
RUNS=${RUNS:-5}
OUT=${OUT:-/tmp/ubusio-bench-result}
UBUSD=${UBUSD:-/sbin/ubusd}
SCENARIOS=${SCENARIOS:-"idle call_seq call_conc events object lookup_list cold_start cold_exec"}

for f in benchgo benchc peer; do
	[ -x "./$f" ] || { echo "no ./$f here" >&2; exit 1; }
done
[ -x "$UBUSD" ] || { echo "no ubusd at $UBUSD" >&2; exit 1; }
[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
mkdir -p "$OUT" || exit 1
OUT=$(cd "$OUT" && pwd)
raw=$OUT/raw.tsv
report=$OUT/report.md
: >"$raw"
: >"$OUT/errors.log"

dir= ubusd= peer=
stop() {
	[ -n "$peer$ubusd" ] && kill $peer $ubusd 2>/dev/null
	wait 2>/dev/null
	[ -n "$dir" ] && rm -rf "$dir"
	dir= ubusd= peer=
}
trap stop EXIT
trap 'exit 130' INT TERM HUP

run_one() { # lang binary
	dir=$(mktemp -d) || return 1
	sock=$dir/ubus.sock
	"$UBUSD" -s "$sock" 2>>"$OUT/errors.log" &
	ubusd=$!
	i=0
	while [ ! -S "$sock" ] && [ $i -lt 10 ]; do sleep 1; i=$((i + 1)); done
	[ -S "$sock" ] || { echo "ubusd did not start, see $OUT/errors.log" >&2; stop; return 1; }
	./peer "$sock" >/dev/null 2>>"$OUT/errors.log" &
	peer=$!
	sleep 1
	status=0
	for s in $SCENARIOS; do
		if "$2" "$sock" "$s" >"$dir/client.out" 2>>"$OUT/errors.log"; then
			awk -v l="$1" '{ print l "\t" $0 }' "$dir/client.out" >>"$raw"
		else
			echo "FAILED: $1 $s (run $r), see $OUT/errors.log" | tee -a "$OUT/failed" >&2
			status=1
		fi
		# A failed scenario may leave the daemon or the peer unusable.
		kill -0 $ubusd 2>/dev/null && kill -0 $peer 2>/dev/null || { status=1; break; }
	done
	stop
	return $status
}

load() { cut -d' ' -f1-3 /proc/loadavg; }
cpufreq() {
	for f in /sys/devices/system/cpu/cpu0/cpufreq/scaling_governor /sys/devices/system/cpu/cpu0/cpufreq/scaling_cur_freq /sys/devices/system/cpu/cpu0/cpufreq/scaling_max_freq; do
		[ -r "$f" ] && printf '%s=%s ' "${f##*/}" "$(cat "$f")"
	done
}
version_of() { opkg list-installed "$1" 2>/dev/null | grep "^$1 " || echo "$1 (version unknown)"; }

rm -f "$OUT/failed"
started=$(date -u '+%Y-%m-%d %H:%M UTC')
load_before=$(load)
freq_before=$(cpufreq)
fail=0
r=1
while [ "$r" -le "$RUNS" ]; do
	echo "run $r of $RUNS: ubusio" >&2
	run_one ubusio ./benchgo || fail=1
	echo "run $r of $RUNS: libubus" >&2
	run_one libubus ./benchc || fail=1
	r=$((r + 1))
done

{
	echo "# Benchmark report: ubusio vs libubus"
	echo
	echo "## Stand"
	echo
	echo "- Date: $started (the clock of the target)"
	echo "- Model: $(tr -d '\000' 2>/dev/null </proc/device-tree/model || echo unknown)"
	echo "- Kernel: $(uname -srm)"
	if [ -r /etc/openwrt_release ]; then
		echo "- Release: $(. /etc/openwrt_release; echo "$DISTRIB_DESCRIPTION, $DISTRIB_TARGET, $DISTRIB_ARCH")"
	fi
	echo "- CPUs: $(grep -c '^processor' /proc/cpuinfo) $(grep -m1 -E '^(model name|Hardware|system type)' /proc/cpuinfo | cut -d: -f2)"
	freq_after=$(cpufreq)
	echo "- CPU frequency before: ${freq_before:-not exposed}; after: ${freq_after:-not exposed}"
	echo "- Memory: $(grep -E '^(MemTotal|MemAvailable)' /proc/meminfo | tr -s ' ' | tr '\n' ' ')"
	echo "- Load average before: $load_before; after: $(load)"
	for p in ubusd libubus20210630 libubus libubox20210516 libubox; do
		v=$(opkg list-installed "$p" 2>/dev/null | grep "^$p ")
		[ -n "$v" ] && echo "- Package: $v"
	done
	echo "- Client sources: ubusio $(cat COMMIT 2>/dev/null || echo unknown)"
	echo "- Binaries: $(sha256sum benchgo benchc peer "$UBUSD" | awk '{ printf "%s %s; ", $2, $1 }')"
	[ -r BUILD ] && sed 's/^/- /' BUILD
	if [ -r /proc/self/smaps_rollup ]; then
		echo "- Memory figures: RSS and PSS from smaps_rollup"
	else
		echo "- Memory figures: approximate VmRSS only (kernel without CONFIG_PROC_PAGE_MONITOR), no PSS"
	fi
	echo "- Runs per scenario: $RUNS, alternating the two clients; median of runs [lowest - highest]"
	echo "- CPU figures are those of the client processes; ubusd and the peer are not measured"
	if [ -s "$OUT/failed" ]; then
		echo
		echo "## Failed scenarios (their numbers are missing from some runs)"
		echo
		sed 's/^/- /' "$OUT/failed"
	fi
	echo
	echo "## Results"
	echo
	awk -F'\t' -f ./pivot.awk "$raw"
} >"$report"

if [ "${COMPAT:-1}" = 1 ] && [ -x ./run-on-target.sh ]; then
	echo "compatibility tests" >&2
	UNIT=${UNIT:-1} UBUSD=$UBUSD ./run-on-target.sh >"$OUT/tests.log" 2>&1 || fail=1
	cp compat.log "$OUT/compat.log" 2>/dev/null
	{
		echo
		echo "## Tests"
		echo
		grep -E '^(passed:|--- FAIL|FAIL|ok|PASS|==)' "$OUT/tests.log" | sed 's/^/    /'
	} >>"$report"
fi

echo "report: $report (raw values $raw)" >&2
exit $fail
