# Performance after fixes 1-3

Status (2026-12-04): before and after comparison on the two physical
boards of the [baseline](performance-baseline.md). The lower event receive
median of the MT7981 recheck did not repeat in two further comparisons of
36 rounds each (see below).

## Method

- Before: client built at 5d5d9f4. After: client built at 4c024fa (fixes
  1-3 and the review fixes; the later library change, 76955b3, is in error and close paths).
- Go 1.27.1 with the flags of the baseline; the C programs and the stands
  are those of the baseline.
- Both clients are on the board at once and alternate in one session
  (before/after in the first round, after/before in the next, and so on).
  Each turn is one run of `RUNS=1 COMPAT=0 ./bench-on-target.sh`, which
  also runs the libubus client.
- Full set: 7 rounds of all scenarios. Recheck: 21 rounds with
  `SCENARIOS="call_seq events"`.
- Cells are medians [lowest - highest]. "Ranges: apart" means that every
  value of one client is above every value of the other; only such rows
  are treated as established changes. The libubus column joins its runs of
  both turns (14 or 42), so it also shows the drift of the board.

## MT7981 router, full set (7 rounds)

| Metric | Before | After | Change | Ranges | libubus |
|---|---:|---:|---:|---|---:|
| Small call p50, µs | 359 [336 - 576] | 268 [256 - 292] | -25 % | apart | 87.5 [86.9 - 88.2] |
| Small call p99, µs | 1 128 [704 - 3 081] | 605 [547 - 773] | -46 % | overlap | 223 [184 - 933] |
| 1 KiB call p50, µs | 392 [378 - 613] | 316 [311 - 329] | -19 % | apart | 93.3 [92.7 - 95.3] |
| 1 KiB call p99, µs | 898 [762 - 3 296] | 754 [691 - 1 964] | -16 % | overlap | 240 [201 - 874] |
| 64 KiB call p50, µs | 2 004 [1 934 - 2 103] | 1 741 [1 615 - 2 516] | -13 % | overlap | 1 048 [977 - 1 522] |
| 64 KiB call p99, µs | 5 363 [3 854 - 7 849] | 8 715 [5 049 - 12 776] | +62 % | overlap | 2 637 [1 575 - 5 067] |
| Calls/s, 1 client | 2 648 [2 365 - 2 803] | 2 854 [2 206 - 3 466] | +8 % | overlap | 10 043 [7 470 - 11 008] |
| Calls/s, 8 clients | 6 407 [5 303 - 6 665] | 8 901 [4 428 - 9 432] | +39 % | overlap | 14 988 [7 817 - 16 202] |
| Calls/s, 64 clients | 8 161 [7 730 - 8 457] | 9 607 [8 612 - 10 427] | +18 % | apart | 13 263 [11 270 - 14 092] |
| CPU µs/call, 1 client | 306 [299 - 325] | 241 [223 - 279] | -21 % | apart | 30.1 [29.2 - 34.1] |
| CPU µs/call, 8 clients | 161 [155 - 181] | 104 [101 - 150] | -35 % | apart | 37.4 [36.4 - 50.6] |
| CPU µs/call, 64 clients | 141 [140 - 144] | 99 [96.6 - 104] | -30 % | apart | 47 [46.2 - 48.7] |
| Events sent/s | 3 473 [3 210 - 3 874] | 4 216 [4 040 - 4 688] | +21 % | apart | 14 589 [8 523 - 16 571] |
| Events received/s | 13 186 [9 005 - 20 395] | 12 457 [9 483 - 15 793] | -6 % | overlap | 14 212 [10 480 - 15 867] |
| Incoming invoke p50, µs | 493 [474 - 506] | 383 [380 - 393] | -22 % | apart | 88.6 [87.6 - 115] |
| Incoming invoke p99, µs | 1 259 [886 - 1 634] | 781 [694 - 1 044] | -38 % | overlap | 248 [192 - 889] |
| Object registration, µs | 588 [509 - 645] | 557 [462 - 631] | -5 % | overlap | 218 [152 - 284] |
| List 1000 objects p50, µs | 21 033 [19 044 - 29 431] | 9 454 [8 488 - 10 178] | -55 % | apart | 6 731 [6 361 - 7 612] |
| Connect, lookup, call p50, µs | 1 615 [1 503 - 2 421] | 1 493 [1 454 - 1 827] | -8 % | overlap | 601 [596 - 766] |
| Process start to exit p50, µs | 7 937 [7 540 - 10 679] | 7 889 [7 790 - 7 974] | -1 % | overlap | 2 900 [2 836 - 3 738] |
| Idle VmRSS, KB | 3 880 [3 860 - 3 908] | 3 936 [3 904 - 3 944] | +1 % | overlap | 848 [820 - 856] |
| Idle Go heap in use, KB | 576 [552 - 600] | 624 [584 - 624] | +8 % | overlap | - |
| After sequential calls VmRSS, KB | 8 612 [8 440 - 8 744] | 8 532 [8 476 - 8 672] | -1 % | overlap | 1 052 [1 040 - 1 060] |
| 64 clients VmRSS, KB | 10 340 [10 028 - 10 484] | 10 588 [10 340 - 10 760] | +2 % | overlap | - |
| After events Go heap in use, KB | 3 216 [3 168 - 3 328] | 2 104 [2 032 - 2 168] | -35 % | apart | - |

## Orange Pi Zero, full set (7 rounds)

| Metric | Before | After | Change | Ranges | libubus |
|---|---:|---:|---:|---|---:|
| Small call p50, µs | 444 [425 - 449] | 333 [328 - 406] | -25 % | apart | 177 [171 - 227] |
| Small call p99, µs | 696 [675 - 746] | 477 [436 - 582] | -31 % | apart | 204 [194 - 325] |
| 1 KiB call p50, µs | 534 [518 - 556] | 408 [393 - 425] | -24 % | apart | 191 [183 - 238] |
| 1 KiB call p99, µs | 874 [807 - 1 096] | 708 [589 - 885] | -19 % | overlap | 216 [207 - 267] |
| 64 KiB call p50, µs | 3 609 [3 475 - 3 646] | 3 217 [3 183 - 3 257] | -11 % | apart | 1 257 [1 222 - 1 356] |
| 64 KiB call p99, µs | 7 721 [7 238 - 9 535] | 6 301 [5 823 - 7 296] | -18 % | overlap | 1 487 [1 392 - 2 884] |
| Calls/s, 1 client | 2 148 [2 080 - 2 194] | 2 804 [2 516 - 2 966] | +31 % | apart | 5 713 [5 488 - 5 884] |
| Calls/s, 8 clients | 7 021 [6 184 - 7 250] | 7 680 [6 093 - 8 663] | +9 % | overlap | 13 371 [10 942 - 14 282] |
| Calls/s, 64 clients | 6 781 [6 302 - 7 136] | 9 110 [8 077 - 10 253] | +34 % | apart | 10 782 [8 876 - 11 872] |
| CPU µs/call, 1 client | 589 [550 - 605] | 407 [394 - 442] | -31 % | apart | 56.4 [55.6 - 58.9] |
| CPU µs/call, 8 clients | 336 [328 - 362] | 257 [243 - 293] | -24 % | apart | 56.9 [55.5 - 59.9] |
| CPU µs/call, 64 clients | 368 [359 - 384] | 250 [238 - 271] | -32 % | apart | 73.5 [71.8 - 76.8] |
| Events sent/s | 2 872 [2 649 - 3 148] | 3 396 [3 077 - 4 073] | +18 % | overlap | 9 276 [6 695 - 9 496] |
| Events received/s | 6 268 [5 270 - 7 998] | 5 927 [5 269 - 7 218] | -5 % | overlap | 9 274 [8 973 - 9 697] |
| Incoming invoke p50, µs | 621 [607 - 657] | 463 [456 - 478] | -25 % | apart | 172 [170 - 180] |
| Incoming invoke p99, µs | 983 [951 - 1 121] | 898 [727 - 965] | -9 % | overlap | 197 [195 - 211] |
| Object registration, µs | 1 198 [950 - 1 401] | 875 [820 - 1 134] | -27 % | overlap | 223 [214 - 327] |
| List 1000 objects p50, µs | 48 630 [45 397 - 50 026] | 13 873 [13 521 - 15 437] | -71 % | apart | 9 882 [9 555 - 10 315] |
| Connect, lookup, call p50, µs | 1 729 [1 657 - 1 848] | 1 631 [1 570 - 1 711] | -6 % | overlap | 525 [521 - 539] |
| Process start to exit p50, µs | 12 094 [12 046 - 12 352] | 12 164 [11 969 - 13 406] | +1 % | overlap | 3 688 [3 652 - 3 755] |
| Idle VmRSS, KB | 3 176 [2 484 - 3 308] | 3 372 [2 720 - 3 608] | +6 % | overlap | 532 [468 - 532] |
| Idle Go heap in use, KB | 520 [488 - 560] | 600 [552 - 696] | +15 % | overlap | - |
| After sequential calls VmRSS, KB | 7 760 [7 616 - 7 956] | 7 700 [7 612 - 7 916] | -1 % | overlap | 872 [872 - 872] |
| 64 clients VmRSS, KB | 9 028 [8 784 - 9 452] | 9 168 [8 940 - 9 616] | +2 % | overlap | - |
| After events Go heap in use, KB | 824 [792 - 1 072] | 1 656 [1 616 - 1 720] | +101 % | apart | - |

## Recheck (21 rounds)

### MT7981 router

| Metric | Before | After | Change | Ranges | libubus |
|---|---:|---:|---:|---|---:|
| Small call p50, µs | 347 [311 - 534] | 267 [256 - 448] | -23 % | overlap | 87.2 [86.3 - 148] |
| Small call p99, µs | 747 [640 - 8 582] | 608 [517 - 7 804] | -19 % | overlap | 199 [155 - 1 047] |
| 1 KiB call p50, µs | 391 [374 - 414] | 318 [306 - 347] | -19 % | apart | 93.1 [92 - 161] |
| 1 KiB call p99, µs | 834 [741 - 3 549] | 700 [606 - 1 957] | -16 % | overlap | 221 [174 - 751] |
| 64 KiB call p50, µs | 2 004 [1 902 - 2 750] | 1 697 [1 622 - 1 865] | -15 % | apart | 983 [970 - 1 658] |
| 64 KiB call p99, µs | 3 782 [3 545 - 11 902] | 4 103 [3 205 - 10 177] | +8 % | overlap | 1 708 [1 441 - 12 619] |
| Events sent/s | 3 605 [2 779 - 3 915] | 4 467 [2 495 - 4 710] | +24 % | overlap | 14 752 [9 704 - 17 217] |
| Events received/s | 16 771 [8 655 - 20 380] | 10 149 [6 893 - 17 782] | -39 % | overlap | 14 248 [6 567 - 18 312] |

### Orange Pi Zero

| Metric | Before | After | Change | Ranges | libubus |
|---|---:|---:|---:|---|---:|
| Small call p50, µs | 442 [431 - 468] | 340 [324 - 417] | -23 % | apart | 175 [167 - 226] |
| Small call p99, µs | 715 [595 - 926] | 504 [429 - 782] | -29 % | overlap | 203 [193 - 297] |
| 1 KiB call p50, µs | 534 [516 - 552] | 425 [406 - 449] | -20 % | apart | 187 [180 - 241] |
| 1 KiB call p99, µs | 849 [736 - 1 253] | 650 [562 - 949] | -23 % | overlap | 214 [206 - 320] |
| 64 KiB call p50, µs | 3 594 [3 555 - 3 654] | 3 221 [3 159 - 3 283] | -10 % | apart | 1 269 [1 220 - 1 393] |
| 64 KiB call p99, µs | 6 880 [6 504 - 11 150] | 6 522 [5 934 - 7 246] | -5 % | overlap | 1 503 [1 376 - 2 485] |
| Events sent/s | 2 918 [2 761 - 3 205] | 3 558 [3 115 - 3 696] | +22 % | overlap | 9 316 [6 672 - 9 849] |
| Events received/s | 6 089 [5 211 - 10 721] | 6 472 [5 208 - 9 642] | +6 % | overlap | 9 250 [7 375 - 9 707] |

## Worse or unclear

- **Events received/s, MT7981.** Full set: -6 %, ranges overlap. Recheck:
  median 16.8k before, 10.1k after. The values of all clients form two
  groups, about 7k-12k and 15k-20k, and the share of the groups changes
  from session to session (libubus had 35 of 42 runs above 13k in the full
  set). To tell chance from a loss, three builds (before, after, after
  without the buffered receive) were compared twice, events only, 36 rounds
  each in rotating order:

  | Events received/s | Before | After | After, unbuffered receive |
  |---|---:|---:|---:|
  | run 1: median (rounds above 13k) | 12 299 (16) | 13 130 (18) | 12 237 (17) |
  | run 2: median (rounds above 13k) | 13 895 (22) | 12 123 (17) | 12 628 (18) |
  | 72 rounds: median (rounds above 13k) | 13 776 (38) | 12 823 (35) | 12 237 (35) |

  Round by round, after minus before is -0.3k at the median (95 % bootstrap
  interval -1.5k to +1.0k; after is higher in 32 of 72 rounds), after
  minus unbuffered +0.6k (-1.8k to +1.7k). No loss is established; one
  smaller than about a tenth is not excluded. In the same 72 rounds event
  *send* rose by 0.9k/s at the median (0.7k to 1.0k, higher in 66 rounds).
  An unrelated change of the router's network configuration near the end of
  run 1 may have disturbed its last rounds.
- Events received/s, Orange: -6 % in the full set and +6 % in the
  recheck, ranges overlap in both.
- 64 KiB p99, MT7981: +62 % in the full set, +8 % in the recheck, ranges
  overlap in both; p50 of the recheck improved by 15 % with ranges apart.
- Go heap in use after events, Orange: about twice as much (0.8 -> 1.7 MB;
  ranges apart in the full set, overlapping in the recheck), while on the
  router it fell by about 37 %. VmRSS does not follow. The figure is one
  sample per run and depends on when the collector ran.
- Idle Go heap and VmRSS: medians up by 1-15 %, ranges overlap.

## Targets before the release

Targets proposed by the owner; the "now" column of the proposal equals the
MT7981 baseline. Missing a target does not block v0.2.0 (owner's
decision). Values of the full set unless said otherwise.

| Metric | Target / ambitious | MT7981 | Verdict | Orange | Verdict |
|---|---|---:|---|---:|---|
| p50, µs | <=250 / <=150 | 268 [256 - 292] | not met | 333 [328 - 406] | not met |
| p99, µs | <=500 / <=350 | 605 [547 - 773]; recheck 608 [517 - 7 804] | not met | 477 [436 - 582]; recheck 504 [429 - 782] | borderline: the two medians fall on both sides of 500; ambitious not met |
| Calls/s, 1 client | >=4 000 / >=6 000 | 2 854 [2 206 - 3 466] | not met | 2 804 [2 516 - 2 966] | not met |
| Calls/s, 8 clients | >=8 000 / >=12 000 | 8 901 [4 428 - 9 432] | met (median; not every run), ambitious not met | 7 680 [6 093 - 8 663] | not met |
| Calls/s, 64 clients | >=10 000 / >=12 000 | 9 607 [8 612 - 10 427] | not met | 9 110 [8 077 - 10 253] | not met |
| CPU µs/call, 1 client | <=150 / <=90 | 241 [223 - 279] | not met | 407 [394 - 442] | not met |
| Events received/s | >=13 000 / >=14 500 | 12 457 [9 483 - 15 793]; recheck 10 149 [6 893 - 17 782] | undecidable | 5 927 [5 269 - 7 218]; recheck 6 472 [5 208 - 9 642] | not met |

Why event receive cannot be decided on the router: the target lies 1.5 %
above the figure it was derived from, the coefficient of variation of the
recheck is 0.27-0.29, which would take about 1 300 runs for a 95 %
interval of that width if the runs were independent samples of one
distribution, and they are not: the median of the same old binary was
13.2k in one session and 16.8k in the next. The two 36-round comparisons
put the median of the new client at 13.1k and 12.1k.

## Profiles after the fixes (MT7981)

The harness of the baseline, before and after alternating, 3 plain runs.

| | 1 caller before | after | 8 callers before | after | 64 callers before | after |
|---|---:|---:|---:|---:|---:|---:|
| calls/s | 2 261 - 2 654 | 3 188 - 3 381 | 6 934 - 7 326 | 5 395 - 9 665 | 9 168 - 10 505 | 12 106 - 12 929 |
| client CPU µs/call | 308 - 336 | 230 - 237 | 144 - 152 | 98 - 116 | 104 - 111 | 71 - 74 |
| p50 µs | 341 - 369 | 273 - 276 | 1 008 - 1 070 | 772 - 1 218 | 5 706 - 6 221 | 4 809 - 4 998 |

One caller: allocations per call 39.2 -> 25.7-26.7, bytes 2.6 KB ->
1.6 KB, collections per 1000 calls 0.6 -> 0.4.

| Allocations per call, by area (objects / bytes) | before | after |
|---|---:|---:|
| contexts and timers | 9.0 / 770 | 0 / 2 |
| socket receive | 8.0 / 426 | 5.8 / 281 |
| closures and plumbing | 7.1 / 319 | 5.1 / 187 |
| response delivery | 4.1 / 472 | 4.0 / 473 |
| pending request | 4.0 / 240 | 4.0 / 272 |
| request encoding | 3.9 / 311 | 3.9 / 311 |
| reply decoding | 2.0 / 48 | 2.0 / 48 |
| total | 38.3 / 2 615 | 25.0 / 1 599 |

| CPU samples per call, µs (proportions, rows overlap) | 1 caller before | after | 64 callers before | after |
|---|---:|---:|---:|---:|
| all samples | 205 | 152 | 85 | 50 |
| `findRunnable` | 49 | 34 | 2.5 | 2.5 |
| system calls | 42 | 28 | 19 | 8.4 |
| futex | 22 | 9.4 | 0 | 0 |
| delivery by the reader | 22 | 5.9 | 4.5 | 0.5 |
| `mallocgc` | 20 | 16 | 13 | 5.4 |
| contexts | 14 | 0 | 10 | 0 |
| creating the request (now arms the shared timer) | 4.0 | 7.4 | | 1.5 |
| removing the request | 1.5 | 3.0 | | |

| Waiting, µs per call | 1 caller after | 8 callers before | after | 64 callers before | after |
|---|---:|---:|---:|---:|---:|
| caller waiting for the reply | 175 | 718 | 564 | 3 892 | 3 721 |
| waiting for the write lock | 0 | 49 | 22 | 287 | 345 |
| contention on mutexes | 0.09 | 9.1 | 12 | 47 | 29 |

| `runtime/trace`, per call | 1 caller before | after | 8 callers before | after |
|---|---:|---:|---:|---:|
| the reader is woken | 1.16 | 1.26 | 0.21 | 0.20 |
| a caller is woken | 1.20 | 0.99 | 1.53 | 1.40 |
| system calls of the reader | 5.2 | 2.7 | 4.2 | 0.5 |
| an idle P starts running | 3.8 | 3.4 | 0.50 | 0.44 |
| median / p90 wait of a woken caller, µs | 40 / 66 | 21 / 41 | 138 / 534 | 100 / 398 |

The buffered receive adds one copy of every reply (receive buffer to
header and body, plus moving a partial message to the front); `memmove`
stays negligible for small calls.

Costs that went up: creating and removing a request, the wait for the
write lock at 64 callers, mutex contention at 8 callers.

The profiles asked for before fixes 2 and 3 were taken after these had
been written, with binaries of the earlier code. Nothing in them
contradicts the two fixes.

## Remaining options (not implemented, need the owner's approval)

| Option | Expected gain on the MT7981 | Basis | Risk |
|---|---|---|---|
| Fewer allocations (pooled request and message builder, no double encoding in `Send`, fewer copies of large messages) | small calls: at most about 16 of 152 sampled µs (`mallocgc`) at 1 caller and 5 of 50 at 64, i.e. about a tenth of the CPU; not measured by a prototype | CPU profile after the fixes | medium: lifetime of pooled objects |
| Reading in the calling goroutine, or blocking I/O on a dedicated thread | upper bound about 60 µs of p50 and 75 µs of CPU per sequential call | ladder of raw protocol clients in the baseline, not measured on the library | high: architecture; not recommended now |

Neither would close the distance to libubus on its own. Without a change
of the library, `GOMAXPROCS=1` gave a sequential caller about 80 µs less
p50 on this board before the fixes, at the price of fewer calls/s with 64
callers; not measured after them.

## Not measured

- The cause of the two groups of the event receive rate.
- Profiles on the Orange Pi.
- CPU of ubusd and of the peer.
