# Raw report: Orange Pi Zero, before the performance changes

Output of `compat/bench-on-target.sh` on physical hardware at commit
5d5d9f4 (only the date line is replaced, a build path is removed from the
C flags and trailing spaces are trimmed). Command:

```sh
RUNS=7 ACL_USER=nobody ./bench-on-target.sh
```

The `client_vmrss_kb_sum` of 52 KiB for one libubus caller is not
plausible against the other rows and is not used anywhere.

## Stand

- Date: 2026-12-03 16:37 UTC (clock of the host; the clock of the board is not set)
- Model: Xunlong Orange Pi Zero
- Kernel: Linux 5.4.238 armv7l
- Release: OpenWrt 21.02.2 r16495-bf0c965af0, sunxi/cortexa7, arm_cortex-a7_neon-vfpv4
- CPUs: 4  ARMv7 Processor rev 5 (v7l)
- CPU frequency before: scaling_governor=performance scaling_cur_freq=816000 scaling_max_freq=816000 ; after: scaling_governor=performance scaling_cur_freq=816000 scaling_max_freq=816000
- Memory: MemTotal: 507992 kB MemAvailable: 375492 kB
- Load average before: 0.00 0.00 0.01; after: 1.55 1.07 0.48
- Package: ubusd - 2021-06-30-4fc532c8-2
- Package: libubus20210630 - 2021-06-30-4fc532c8-2
- Package: libubox20210516 - 2021-05-16-b14c4688-2
- Client sources: ubusio 5d5d9f4b44c77216a804f9d5dbcac55a486a1f4b
- Binaries: benchgo 8594cdb4399c211bfa019048b192f71fdc7a1283fa7d4f835da718ff3711ae9e; benchc 92dbcc7c93884d4d6580422c545013ffca1ce32acb8344291fe5b03c8e73e74e; peer 6e3eeb1e154b60c3adb41b08bff13b73cacb720a420739bf4d0d51a278d993f9; /sbin/ubusd 93ef77fac79c349efc37c2901889145213d30b4539a4e937d028014d10866500;
- C toolchain: toolchain-arm_cortex-a7+neon-vfpv4_gcc-8.4.0_musl_eabi; C flags: -Os -pipe -fno-caller-saves -fno-plt -fhonour-copts -Wno-error=unused-but-set-variable -Wno-error=unused-result -mfloat-abi=hard -Wformat -Werror=format-security -fstack-protector -D_FORTIFY_SOURCE=1 -Wl,-z,now -Wl,-z,relro, benchc -O2, peer -O1
- Go: go1.27.1, CGO_ENABLED=0, GOARCH=arm GOARM=7, benchgo -ldflags='-s -w'
- Memory figures: approximate VmRSS only (kernel without CONFIG_PROC_PAGE_MONITOR), no PSS
- Runs per scenario: 7, alternating the two clients; median of runs [lowest - highest]
- CPU figures are those of the client processes; ubusd and the peer are not measured

## Results

| Scenario | Variant | Metric | ubusio | libubus | ubusio / libubus |
|---|---|---|---:|---:|---:|
| call_conc | - | go_heap_inuse_kb | 2216.00 [1848.00 - 4200.00] |  | - |
| call_conc | - | goroutines | 385.00 [385.00 - 385.00] |  | - |
| call_conc | - | rss_kb | 8924.00 [8748.00 - 9380.00] |  | - |
| call_conc | - | threads | 8.00 [7.00 - 8.00] |  | - |
| call_conc | 1 | calls_per_s | 2164.74 [1944.89 - 2276.34] | 5817.00 [5756.50 - 5880.50] | 0.37 |
| call_conc | 1 | client_cpu_cores | 1.26 [1.20 - 1.29] | 0.33 [0.32 - 0.34] | 3.82 |
| call_conc | 1 | client_cpu_us_per_call | 578.44 [557.43 - 616.19] | 56.28 [55.26 - 58.49] | 10.28 |
| call_conc | 1 | client_vmrss_kb_sum | 7328.00 [7104.00 - 7576.00] | 52.00 [52.00 - 52.00] | 140.92 |
| call_conc | 64 | calls_per_s | 6840.59 [6205.04 - 7302.30] | 10377.50 [9395.50 - 13283.00] | 0.66 |
| call_conc | 64 | client_cpu_cores | 2.47 [2.34 - 2.56] | 0.77 [0.69 - 0.93] | 3.21 |
| call_conc | 64 | client_cpu_us_per_call | 358.50 [347.80 - 376.90] | 73.96 [69.80 - 75.09] | 4.85 |
| call_conc | 64 | client_vmrss_kb_sum | 8924.00 [8748.00 - 9380.00] | 3328.00 [3328.00 - 3328.00] | 2.68 |
| call_conc | 8 | calls_per_s | 6816.73 [6549.41 - 7219.70] | 12618.50 [12106.50 - 14127.50] | 0.54 |
| call_conc | 8 | client_cpu_cores | 2.30 [2.27 - 2.37] | 0.74 [0.71 - 0.81] | 3.11 |
| call_conc | 8 | client_cpu_us_per_call | 336.70 [327.88 - 348.28] | 57.53 [55.75 - 58.77] | 5.85 |
| call_conc | 8 | client_vmrss_kb_sum | 7916.00 [7668.00 - 8280.00] | 416.00 [416.00 - 416.00] | 19.03 |
| call_seq | - | go_heap_inuse_kb | 2256.00 [1176.00 - 3432.00] |  | - |
| call_seq | - | goroutines | 7.00 [7.00 - 7.00] |  | - |
| call_seq | - | rss_kb | 7816.00 [7532.00 - 8016.00] | 872.00 [872.00 - 872.00] | 8.96 |
| call_seq | - | threads | 7.00 [7.00 - 7.00] | 1.00 [1.00 - 1.00] | 7.00 |
| call_seq | 1KiB | mean_us | 578.15 [549.39 - 589.88] | 189.74 [181.68 - 242.98] | 3.05 |
| call_seq | 1KiB | p50_us | 528.42 [518.04 - 558.12] | 189.46 [181.17 - 241.67] | 2.79 |
| call_seq | 1KiB | p99_us | 854.54 [830.00 - 1239.33] | 216.62 [204.04 - 269.88] | 3.94 |
| call_seq | 64KiB | mean_us | 3805.04 [3755.18 - 3851.91] | 1312.77 [1254.80 - 1424.24] | 2.90 |
| call_seq | 64KiB | p50_us | 3566.79 [3552.62 - 3617.50] | 1289.29 [1242.62 - 1425.83] | 2.77 |
| call_seq | 64KiB | p99_us | 6844.04 [6239.12 - 7506.88] | 1481.62 [1357.42 - 1622.58] | 4.62 |
| call_seq | small | mean_us | 476.73 [420.45 - 513.98] | 180.27 [168.44 - 227.92] | 2.64 |
| call_seq | small | p50_us | 445.38 [406.12 - 468.12] | 178.96 [170.08 - 227.71] | 2.49 |
| call_seq | small | p99_us | 747.83 [560.12 - 942.83] | 244.33 [190.96 - 255.62] | 3.06 |
| cold_exec | process | mean_us | 12505.40 [12026.90 - 12944.34] | 3766.14 [3699.41 - 3783.27] | 3.32 |
| cold_exec | process | p50_us | 11977.71 [11816.00 - 12366.71] | 3681.71 [3648.96 - 3721.12] | 3.25 |
| cold_exec | process | p99_us | 16534.58 [15140.38 - 17486.71] | 4400.79 [4153.88 - 6839.54] | 3.76 |
| cold_start | connect+lookup+call | mean_us | 1795.28 [1703.15 - 2004.53] | 538.15 [533.91 - 622.90] | 3.34 |
| cold_start | connect+lookup+call | p50_us | 1724.29 [1628.50 - 1985.00] | 525.12 [521.38 - 539.25] | 3.28 |
| cold_start | connect+lookup+call | p99_us | 2855.04 [2647.92 - 3051.71] | 972.58 [797.46 - 1865.29] | 2.94 |
| events | - | go_heap_inuse_kb | 888.00 [792.00 - 1960.00] |  | - |
| events | - | goroutines | 7.00 [7.00 - 7.00] |  | - |
| events | - | rss_kb | 7356.00 [7224.00 - 8064.00] | 724.00 [724.00 - 724.00] | 10.16 |
| events | - | threads | 7.00 [6.00 - 7.00] | 1.00 [1.00 - 1.00] | 7.00 |
| events | receive | dropped_locally | 0.00 [0.00 - 0.00] |  | - |
| events | receive | events_per_s | 6692.49 [6270.50 - 9598.35] | 9241.15 [9214.17 - 9339.34] | 0.72 |
| events | send | events_per_s | 2998.97 [2509.79 - 3071.49] | 9315.49 [9300.91 - 9521.32] | 0.32 |
| idle | - | client_vmrss_kb_sum | 2544.00 [2352.00 - 2544.00] | 532.00 [532.00 - 532.00] | 4.78 |
| idle | - | go_heap_inuse_kb | 568.00 [536.00 - 592.00] |  | - |
| idle | - | goroutines | 7.00 [7.00 - 7.00] |  | - |
| idle | - | rss_kb | 2764.00 [2544.00 - 2840.00] | 532.00 [532.00 - 532.00] | 5.20 |
| idle | - | threads | 5.00 [5.00 - 6.00] | 1.00 [1.00 - 1.00] | 5.00 |
| lookup_list | - | go_heap_inuse_kb | 3672.00 [3440.00 - 3984.00] |  | - |
| lookup_list | - | goroutines | 13.00 [13.00 - 13.00] |  | - |
| lookup_list | - | rss_kb | 8448.00 [8116.00 - 8784.00] | 532.00 [532.00 - 532.00] | 15.88 |
| lookup_list | - | threads | 7.00 [7.00 - 7.00] | 1.00 [1.00 - 1.00] | 7.00 |
| lookup_list | 1000_objects | mean_us | 49087.78 [47339.97 - 51084.18] | 9927.49 [9557.62 - 10188.13] | 4.94 |
| lookup_list | 1000_objects | p50_us | 47192.50 [44529.62 - 49837.92] | 9783.46 [9559.83 - 10129.42] | 4.82 |
| lookup_list | 1000_objects | p99_us | 67394.25 [60139.96 - 70776.54] | 10133.62 [9587.62 - 19957.21] | 6.65 |
| object | - | go_heap_inuse_kb | 2440.00 [2392.00 - 2496.00] |  | - |
| object | - | goroutines | 13.00 [13.00 - 13.00] |  | - |
| object | - | rss_kb | 7508.00 [7312.00 - 7888.00] | 532.00 [468.00 - 532.00] | 14.11 |
| object | - | threads | 6.00 [6.00 - 7.00] | 1.00 [1.00 - 1.00] | 6.00 |
| object | invoke | mean_us | 662.25 [617.13 - 695.75] | 171.50 [168.35 - 171.85] | 3.86 |
| object | invoke | p50_us | 626.62 [587.67 - 659.92] | 170.92 [168.54 - 173.33] | 3.67 |
| object | invoke | p99_us | 1022.62 [975.79 - 1279.21] | 196.42 [193.12 - 198.00] | 5.21 |
| object | register | us | 1071.42 [998.04 - 1288.75] | 224.38 [218.50 - 231.17] | 4.78 |

## Tests

    == unit-blob.test
    PASS
    == unit-blobmsg.test
    PASS
    == unit-ubusio.test
    PASS
    == compat (5d5d9f4b44c77216a804f9d5dbcac55a486a1f4b)
    PASS
    passed: 21  failed: 0  skipped: 0
