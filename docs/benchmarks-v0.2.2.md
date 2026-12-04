# Benchmarks of v0.2.2 on two boards

Status (2026-12-04): measured after the release of v0.2.2 on the two
physical boards of the [baseline](performance-baseline.md). No row differs
from the client of [performance-results.md](performance-results.md) beyond
the spread of the runs.

## Method

- Clients: ubusio at v0.2.2 (b66a9b3) and at 4c024fa (the client measured
  in performance-results.md), `compat/benchgo` built with Go 1.27.1,
  `CGO_ENABLED=0`, `-ldflags='-s -w'`. The 4c024fa binaries are the ones
  measured then.
- libubus client and test peer: `compat/benchc.c` and `compat/peer.c`, the
  binaries of the earlier measurements, against the `ubusd` of the board
  (a private instance for every run).
- Both ubusio clients are on the board at once and alternate in one session
  (old/new in the first round, new/old in the next). Each turn is one run
  of `RUNS=1 COMPAT=0 ./bench-on-target.sh`, which also runs the libubus
  client. 7 rounds of all scenarios.
- Cells are medians [lowest - highest]. "Ranges: apart" would mean that
  every value of one client is above every value of the other; only such
  rows count as established changes. The libubus column joins its runs of
  both turns (14).
- No run failed and no client reported an error.

## MT7981 router

- Date: 2026-12-04 15:14 UTC (the clock of the target)
- Kernel: Linux 6.12.94 aarch64
- Release: OpenWrt 25.12.5 r33051-f5dae5ece4, mediatek/filogic, aarch64_cortex-a53
- CPUs: 2
- CPU frequency before: not exposed; after: not exposed
- Memory: MemTotal: 1002188 kB MemAvailable: 676736 kB
- Binaries: benchgo f30dbe7ac064e84cfc780e1464e82c105e7bc622cf3288cd22c3605e02396cf5; benchc 159ac1578510fdf072b8614ad190f3ed3be600c056e0a09d99beed2611f8ec9a; peer 0a09077746dfdbc673192f5ac836ca340146c7dedd8d77f8ce70275f8ff25a1b; /sbin/ubusd cfb83044bbe82052fe063adaf4580e721dc85a03fb174217b5ea8fb801193a88
- C toolchain: toolchain-aarch64_cortex-a53_gcc-14.3.0_musl; benchc -O2, peer -O1
- Go: go1.27.1, CGO_ENABLED=0, GOARCH=arm64, -ldflags='-s -w'
- Memory figures: approximate VmRSS only (kernel without CONFIG_PROC_PAGE_MONITOR), no PSS

The router stayed in service during the runs; the load average at the
start and end of the turns was up to 3.9.

| Metric | 4c024fa | v0.2.2 | Change | Ranges | libubus |
|---|---:|---:|---:|---|---:|
| Small call p50, µs | 263 [256 - 270] | 271 [266 - 280] | +3 % | overlap | 87 [86.6 - 151] |
| Small call p99, µs | 599 [568 - 659] | 618 [537 - 674] | +3 % | overlap | 203 [184 - 353] |
| 1 KiB call p50, µs | 313 [307 - 350] | 312 [310 - 317] | -0 % | overlap | 93.1 [92.3 - 143] |
| 1 KiB call p99, µs | 764 [604 - 1 296] | 678 [598 - 703] | -11 % | overlap | 217 [199 - 450] |
| 64 KiB call p50, µs | 1 699 [1 662 - 2 496] | 1 704 [1 617 - 2 430] | +0 % | overlap | 983 [975 - 1 011] |
| 64 KiB call p99, µs | 6 391 [3 045 - 10 980] | 4 345 [3 090 - 10 677] | -32 % | overlap | 1 612 [1 473 - 2 362] |
| Calls/s, 1 client | 3 501 [2 844 - 3 589] | 3 455 [1 882 - 3 628] | -1 % | overlap | 10 796 [6 442 - 11 008] |
| Calls/s, 8 clients | 9 310 [8 703 - 10 458] | 8 910 [8 275 - 10 201] | -4 % | overlap | 15 857 [10 784 - 17 004] |
| Calls/s, 64 clients | 10 359 [10 244 - 10 553] | 10 391 [9 533 - 10 895] | +0 % | overlap | 13 481 [12 014 - 14 327] |
| CPU µs/call, 1 client | 224 [221 - 259] | 226 [221 - 348] | +1 % | overlap | 29.8 [29 - 40.4] |
| CPU µs/call, 8 clients | 102 [93.8 - 109] | 109 [95.6 - 111] | +7 % | overlap | 36.9 [35.5 - 43.6] |
| CPU µs/call, 64 clients | 96 [94.6 - 98.5] | 95.6 [92.9 - 98.4] | -0 % | overlap | 47 [46.2 - 47.6] |
| Events sent/s | 4 483 [4 451 - 4 661] | 4 316 [4 204 - 4 683] | -4 % | overlap | 14 771 [10 785 - 16 252] |
| Events received/s | 11 016 [9 573 - 19 195] | 11 260 [8 182 - 18 954] | +2 % | overlap | 14 217 [9 010 - 17 042] |
| Incoming invoke p50, µs | 388 [364 - 690] | 382 [368 - 705] | -1 % | overlap | 88.4 [87.2 - 154] |
| Incoming invoke p99, µs | 847 [762 - 1 909] | 828 [727 - 2 525] | -2 % | overlap | 197 [183 - 551] |
| Object registration, µs | 530 [493 - 1 688] | 618 [466 - 1 460] | +17 % | overlap | 168 [156 - 221] |
| List 1000 objects p50, µs | 9 427 [8 751 - 14 422] | 9 448 [8 732 - 11 811] | +0 % | overlap | 6 697 [6 430 - 16 261] |
| Connect, lookup, call p50, µs | 1 478 [1 448 - 1 482] | 1 474 [1 452 - 1 496] | -0 % | overlap | 606 [602 - 737] |
| Process start to exit p50, µs | 7 824 [7 789 - 7 857] | 7 842 [7 762 - 7 930] | +0 % | overlap | 2 908 [2 871 - 3 812] |
| Idle VmRSS, KB | 3 900 [3 856 - 3 936] | 3 924 [3 872 - 3 956] | +1 % | overlap | 854 [828 - 856] |
| Idle Go heap in use, KB | 616 [536 - 624] | 600 [576 - 624] | -3 % | overlap | - |
| After sequential calls VmRSS, KB | 8 504 [8 404 - 8 672] | 8 556 [8 332 - 8 632] | +1 % | overlap | 1 048 [1 020 - 1 056] |
| 64 clients VmRSS, KB | 10 564 [10 388 - 10 728] | 10 840 [10 512 - 11 148] | +3 % | overlap | - |
| After events Go heap in use, KB | 2 112 [2 056 - 2 192] | 2 072 [2 000 - 2 280] | -2 % | overlap | - |

## Orange Pi Zero

- Model: Xunlong Orange Pi Zero
- Date: 2026-12-04 (the clock of the board is not set)
- Kernel: Linux 5.4.238 armv7l
- Release: OpenWrt 21.02.2 r16495-bf0c965af0, sunxi/cortexa7, arm_cortex-a7_neon-vfpv4
- CPUs: 4  ARMv7 Processor rev 5 (v7l)
- CPU frequency before: scaling_governor=performance scaling_cur_freq=816000 scaling_max_freq=816000 ; after: scaling_governor=performance scaling_cur_freq=816000 scaling_max_freq=816000
- Memory: MemTotal: 507992 kB MemAvailable: 382376 kB
- Package: ubusd - 2021-06-30-4fc532c8-2
- Package: libubus20210630 - 2021-06-30-4fc532c8-2
- Package: libubox20210516 - 2021-05-16-b14c4688-2
- Binaries: benchgo bbabab70ddd24a8c3ddea38e02641a0b3086a03a59424823b0615698eb2bd9bb; benchc 92dbcc7c93884d4d6580422c545013ffca1ce32acb8344291fe5b03c8e73e74e; peer 6e3eeb1e154b60c3adb41b08bff13b73cacb720a420739bf4d0d51a278d993f9; /sbin/ubusd 93ef77fac79c349efc37c2901889145213d30b4539a4e937d028014d10866500
- C toolchain: toolchain-arm_cortex-a7+neon-vfpv4_gcc-8.4.0_musl_eabi; benchc -O2, peer -O1
- Go: go1.27.1, CGO_ENABLED=0, GOARCH=arm GOARM=7, benchgo -ldflags='-s -w'
- Memory figures: approximate VmRSS only (kernel without CONFIG_PROC_PAGE_MONITOR), no PSS

| Metric | 4c024fa | v0.2.2 | Change | Ranges | libubus |
|---|---:|---:|---:|---|---:|
| Small call p50, µs | 357 [320 - 374] | 334 [331 - 379] | -7 % | overlap | 174 [161 - 226] |
| Small call p99, µs | 487 [445 - 726] | 554 [508 - 604] | +14 % | overlap | 206 [195 - 271] |
| 1 KiB call p50, µs | 410 [401 - 494] | 428 [417 - 465] | +4 % | overlap | 182 [174 - 239] |
| 1 KiB call p99, µs | 915 [664 - 1 179] | 703 [647 - 977] | -23 % | overlap | 222 [211 - 289] |
| 64 KiB call p50, µs | 3 222 [3 205 - 3 281] | 3 252 [3 166 - 3 329] | +1 % | overlap | 1 258 [1 239 - 1 450] |
| 64 KiB call p99, µs | 6 437 [5 777 - 6 951] | 6 459 [5 981 - 9 044] | +0 % | overlap | 2 180 [1 466 - 2 358] |
| Calls/s, 1 client | 2 918 [2 725 - 3 039] | 2 822 [2 415 - 2 989] | -3 % | overlap | 5 842 [4 414 - 5 961] |
| Calls/s, 8 clients | 7 259 [6 261 - 8 261] | 8 138 [6 293 - 8 953] | +12 % | overlap | 13 678 [11 612 - 14 054] |
| Calls/s, 64 clients | 8 865 [8 140 - 9 305] | 8 120 [7 038 - 9 883] | -8 % | overlap | 10 456 [9 500 - 12 392] |
| CPU µs/call, 1 client | 397 [389 - 413] | 405 [398 - 457] | +2 % | overlap | 56.6 [53.2 - 76] |
| CPU µs/call, 8 clients | 265 [250 - 289] | 248 [235 - 291] | -6 % | overlap | 55.9 [54.8 - 58.3] |
| CPU µs/call, 64 clients | 254 [250 - 269] | 266 [242 - 285] | +5 % | overlap | 74 [70.9 - 75.6] |
| Events sent/s | 3 654 [3 470 - 4 081] | 3 437 [3 211 - 4 092] | -6 % | overlap | 9 375 [6 696 - 9 628] |
| Events received/s | 5 981 [4 626 - 10 432] | 5 726 [5 048 - 8 019] | -4 % | overlap | 9 320 [7 353 - 9 764] |
| Incoming invoke p50, µs | 461 [433 - 480] | 454 [440 - 476] | -2 % | overlap | 171 [164 - 176] |
| Incoming invoke p99, µs | 890 [781 - 1 326] | 988 [825 - 1 024] | +11 % | overlap | 201 [194 - 223] |
| Object registration, µs | 992 [767 - 1 066] | 1 106 [853 - 1 578] | +12 % | overlap | 221 [214 - 232] |
| List 1000 objects p50, µs | 13 857 [13 528 - 15 470] | 14 109 [13 927 - 14 612] | +2 % | overlap | 9 898 [9 602 - 10 125] |
| Connect, lookup, call p50, µs | 1 592 [1 552 - 1 776] | 1 640 [1 591 - 1 683] | +3 % | overlap | 527 [524 - 533] |
| Process start to exit p50, µs | 12 224 [12 049 - 12 475] | 12 125 [11 956 - 12 560] | -1 % | overlap | 3 695 [3 676 - 3 771] |
| Idle VmRSS, KB | 3 236 [2 704 - 3 596] | 3 144 [2 552 - 3 612] | -3 % | overlap | 532 [468 - 532] |
| Idle Go heap in use, KB | 608 [584 - 656] | 584 [504 - 632] | -4 % | overlap | - |
| After sequential calls VmRSS, KB | 7 788 [7 628 - 7 868] | 7 904 [7 852 - 8 048] | +1 % | overlap | 872 [872 - 872] |
| 64 clients VmRSS, KB | 8 900 [8 660 - 9 408] | 9 124 [8 848 - 9 540] | +3 % | overlap | - |
| After events Go heap in use, KB | 1 712 [1 528 - 1 784] | 1 680 [1 568 - 1 720] | -2 % | overlap | - |

## Limits

- 7 rounds: differences smaller than the spread within the runs of one
  client cannot be seen.
- CPU figures are those of the client processes; ubusd and the peer are
  not measured. Memory figures are approximate VmRSS.
- The virtual machine and emulation were not measured.
