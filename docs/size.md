# Binary size

Measured on 2026-12-02 after the lifecycle redesign with `scripts/size.sh` (Go 1.27, `CGO_ENABLED=0`, `-trimpath
-buildvcs=false -ldflags='-s -w'`, linux/arm64 and linux/mipsle softfloat).
File sizes are quantised by the linker's segment alignment (64 KiB steps
on arm64), so differences below that are noise; the section sums below
come from the ELF sections. The programs are in `compat/size/`.

| Program | arm64 | mipsle |
|---|---:|---:|
| `hello` (runtime + `os`): the floor | 1,310,880 | 1,507,519 |
| `minicall` (ubusio Dial + Call + fmt) | 2,621,600 | 2,949,311 |
| `base` (stands for an existing daemon: net, encoding/json, fmt, context) | 3,014,816 | 3,539,135 |
| `full` (base + ubusio connection and one call) | 3,342,496 | 3,932,351 |
| `httpbase` (base + net/http) | 6,029,472 | 7,274,687 |
| `httpfull` (httpbase + ubusio) | 6,422,688 | 7,602,367 |
| benchmark client (`compat/benchgo`, everything used) | 2,621,600 | 3,014,847 |
| for comparison: the C benchmark client, stripped (aarch64, measured before the redesign) | 68,072 + libubus 230,720 + libubox 406,856 (shared) | |

## What ubusio adds to a Go program

The number that matters for a Go daemon that already links `net` and
`fmt`: **about 330 KB on arm64 and 390 KB on mipsle** (`full` - `base`;
with `net/http` linked, `httpfull` - `httpbase`: 390 KB and 330 KB; the
64 KiB quantisation dominates the differences). By section on arm64:
code +149 KB, `pclntab` +141 KB, read-only data and other tables +59 KB,
data +7 KB. The linker drops most of what is not called: a client that
never calls `Monitor`, `CallFD` or `AddObject` carries none of them, so
features do not need build tags. Symbol sizes in `full`: the ubusio
package about 99 KB (of which monitor symbols 7 KB), `blobmsg` about
26 KB (struct reflection included).

A standalone client (`minicall`) is 2.6 MB on arm64 because of the Go
runtime (1.3 MB floor), `net` (about +720 KB over the floor for a unix
dial) and `fmt` (+260 KB), more than because of ubusio.

## Levers

| Lever | Saves (arm64 / mipsle) | Risk | Recommendation |
|---|---|---|---|
| `-ldflags='-s -w'` | already applied above (without them `minicall` is 3,883,870 bytes on arm64, +48%) | none | always |
| `-trimpath`, `-buildvcs=false` | 0 within the 64 KiB granularity | none | use for reproducibility, not for size |
| Build tags for monitor, fd, struct reflection | ~0 for programs that do not call them (the linker prunes them); 6 KB + 3 KB + part of 26 KB otherwise | tag matrix to test; API differs by tag | do not |
| Replace `math/rand` (jitter of the reconnect backoff) by `hash/maphash` | 4 KB in a program that links `net` (net already links `math/rand`); 66 KB in a program without `net` | low | not done: nothing to gain next to `net` |
| `sort`, `fmt`, `reflect`, `strconv` in the library | 0 in daemons (linked anyway by `fmt`, `encoding/json`); `fmt` alone is 260 KB in a program that has none | medium (error wrapping with `%w` is used widely) | do not |
| Replace `net` by `syscall` + `os.NewFile` + the runtime poller | standalone client: about 650-700 KB (prototype of dial + deadline + recvmsg: `hello` + 65 KB arm64, +0 mipsle vs `hellonet` +720 KB); **0 for a daemon that already links `net`** | high: connect with EAGAIN on a full backlog, context cancellation while connecting, deadline and Close wake-ups, SCM_RIGHTS via `SyscallConn`, per-platform fallback to keep windows/plan9 compiling, no `net.Conn` to wrap | not recommended; only worthwhile if a standalone tool must be small, as a separate build-tagged transport |
| UPX or similar packing | typically 50-60% of the file (not measured here; UPX is not installed and nothing was run on a router) | the unpacked image lives in anonymous memory (no page-cache sharing, whole binary in RSS, on a 128-256 MB router this costs about as much as the file), start-up decompression (tens to hundreds of ms on MIPS), some UPX versions mishandle Go on arm64/mips, breaks `perf`/debuggers, flash is the only thing saved | not added; decide per target if flash is the constraint and RAM is not |

## Floor

For a standalone ubusio client: runtime 1.31 MB + `net` 0.72 MB + `fmt`
0.26 MB + ubusio about 0.3 MB (arm64; the table above has the measured
files). Without `net` and `fmt` it would be about 1.7 MB, and still 20x a
C client with shared libraries.

## Not verified

Sizes are from one Go version and one host; they were not measured on a
router. The prototype without `net` is a size estimate only: it was not
tested for behaviour.
