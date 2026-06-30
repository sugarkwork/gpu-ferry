# Benchmark 2026-06-30

Test client: Windows 11 PC in the current workspace.

Receiver: US VPS, Ubuntu, direct TCP/UDP port `4433`.

Receiver: Japan VPS, Ubuntu, direct TCP/UDP port `62321`.

Datasets:

- `mixed100`: 10,000 files, 100 MiB total, roughly two thirds text-like and one third random bytes.
- `random100`: 10,000 files, 100 MiB total, random bytes.

All `gpu-ferry` runs used direct extraction on the receiver and no archive file on either side.

| Method | Dataset | Options | Elapsed | Source throughput | Wire payload |
|---|---:|---|---:|---:|---:|
| `gpu-ferry` TCP | `mixed100` | `--parallel 8 --group-mb 16 --compress auto` | 6.597s | 15.16 MiB/s | 34.43 MiB |
| `gpu-ferry` UDP lab | `mixed100` | `--parallel 8 --group-mb 16 --compress auto --rate-mbps 0` | 6.573s | 15.21 MiB/s | 34.43 MiB |
| `gpu-ferry` UDP fast | `mixed100` | `--parallel 8 --group-mb 16 --compress auto --udp-payload 1372 --rate-mbps 0` | 6.756s | 14.80 MiB/s | 34.43 MiB |
| `gpu-ferry` TCP | `mixed100` | `--parallel 8 --group-mb 16 --compress off` | 12.022s | 8.32 MiB/s | 100.00 MiB |
| `gpu-ferry` TCP | `mixed100` | `--parallel 16 --group-mb 8 --compress auto` | 11.433s | 8.75 MiB/s | 34.46 MiB |
| `gpu-ferry` TCP | `random100` | `--parallel 8 --group-mb 16 --compress auto` | 11.822s | 8.46 MiB/s | 100.00 MiB |
| `gpu-ferry` UDP lab | `random100` | `--parallel 8 --group-mb 16 --compress auto --rate-mbps 0` | 12.207s | 8.19 MiB/s | 100.00 MiB |
| `gpu-ferry` UDP fast | `random100` | `--parallel 8 --group-mb 16 --compress auto --udp-payload 1372 --rate-mbps 0` | 12.103s | 8.26 MiB/s | 100.00 MiB |
| `tar | ssh | tar` | `mixed100` | no compression | 19.299s | 5.18 MiB/s | about 100 MiB |
| `tar | ssh | tar` | `random100` | no compression | 16.517s | 6.05 MiB/s | about 100 MiB |
| `scp -r` | `mixed100` | recursive copy | stopped at 900s | 1,210 files / 12.8 MB copied | incomplete |

## Japan VPS, Port 62321

| Method | Dataset | Options | Elapsed | Source throughput | Wire payload |
|---|---:|---|---:|---:|---:|
| `gpu-ferry` TCP | `mixed100` | `--parallel 8 --group-mb 16 --compress auto` | 5.812s | 17.20 MiB/s | 34.43 MiB |
| `gpu-ferry` UDP lab | `mixed100` | `--parallel 8 --group-mb 16 --compress auto --rate-mbps 0` | 4.171s | 23.98 MiB/s | 34.43 MiB |
| `gpu-ferry` UDP fast | `mixed100` | `--parallel 8 --group-mb 16 --compress auto --udp-payload 1372 --rate-mbps 0` | 4.395s | 22.75 MiB/s | 34.43 MiB |
| `gpu-ferry` UDP fast | `mixed100` | `--parallel 16 --group-mb 8 --compress auto --udp-payload 1372 --rate-mbps 0` | 4.348s | 23.00 MiB/s | 34.46 MiB |
| `gpu-ferry` UDP fast | `mixed100` | `--parallel 16 --group-mb 8 --compress auto --udp-payload 1372 --udp-ports 16 --rate-mbps 0` | 7.408s | 13.50 MiB/s | 34.46 MiB |
| `gpu-ferry` TCP | `random100` | `--parallel 8 --group-mb 16 --compress auto` | 11.215s | 8.92 MiB/s | 100.00 MiB |
| `gpu-ferry` UDP lab | `random100` | `--parallel 8 --group-mb 16 --compress auto --rate-mbps 0` | 10.051s | 9.95 MiB/s | 100.00 MiB |
| `gpu-ferry` UDP fast | `random100` | `--parallel 8 --group-mb 16 --compress auto --udp-payload 1372 --rate-mbps 0` | 10.402s | 9.61 MiB/s | 100.00 MiB |
| `gpu-ferry` UDP fast | `random100` | `--parallel 16 --group-mb 8 --compress auto --udp-payload 1372 --rate-mbps 0` | 9.999s | 10.00 MiB/s | 100.00 MiB |
| `gpu-ferry` UDP fast | `random100` | `--parallel 16 --group-mb 8 --compress auto --udp-payload 1372 --udp-ports 16 --rate-mbps 0` | 14.469s | 6.91 MiB/s | 100.00 MiB |
| `tar | ssh | tar` | `mixed100` | no compression | 12.153s | 8.23 MiB/s | about 100 MiB |
| `tar | ssh | tar` | `random100` | no compression | 11.889s | 8.41 MiB/s | about 100 MiB |
| `scp -r` | `mixed100` | recursive copy | stopped at 307s | 1,590 files / 16.6 MB copied | incomplete |

## Pull Mode, VPS to PC

The PC has no inbound open port. In these tests, the VPS ran `gpu-ferry serve`, and the PC ran `gpu-ferry pull`.

Destination was `C:\Temp\...` unless noted. Pulling into the OneDrive workspace was slower for many small files.

| Direction | Dataset | Options | Elapsed | Source throughput | Wire payload |
|---|---:|---|---:|---:|---:|
| Japan VPS -> PC | `mixed100` | `pull --parallel 8`, destination in OneDrive workspace | 18.522s | 5.40 MiB/s | 34.43 MiB |
| Japan VPS -> PC | `mixed100` | `pull --parallel 8`, destination `C:\Temp` | 13.918s | 7.18 MiB/s | 34.43 MiB |
| Japan VPS -> PC | `mixed100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 0`, destination `C:\Temp` | 9.099s | 10.99 MiB/s | 34.43 MiB |
| Japan VPS -> PC | `mixed100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --udp-ports 8 --rate-mbps 0`, destination `C:\Temp` | 8.444s | 11.84 MiB/s | 34.43 MiB |
| Japan VPS -> PC | `random100` | `pull --parallel 8`, destination `C:\Temp` | 42.960s | 2.33 MiB/s | 100.00 MiB |
| Japan VPS -> PC | `random100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 0`, destination `C:\Temp` | 12.971s | 7.71 MiB/s | 100.00 MiB |
| Japan VPS -> PC | `random100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --udp-ports 8 --rate-mbps 0`, destination `C:\Temp` | 12.825s | 7.80 MiB/s | 100.00 MiB |
| Japan VPS -> PC | `random100` | `pull --mode udp-fast --parallel 16 --group-mb 8 --udp-payload 1372 --udp-ports 16 --rate-mbps 0`, destination `C:\Temp` | 12.197s | 8.20 MiB/s | 100.00 MiB |
| Japan VPS -> PC | `random100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 100`, destination `C:\Temp` | 15.557s | 6.43 MiB/s | 100.00 MiB |
| Japan VPS -> PC | `random100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 200`, destination `C:\Temp` | 13.442s | 7.44 MiB/s | 100.00 MiB |
| US VPS -> PC | `mixed100` | `pull --parallel 8`, destination `C:\Temp` | 26.599s | 3.76 MiB/s | 34.43 MiB |
| US VPS -> PC | `mixed100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 0`, destination `C:\Temp` | 12.124s | 8.25 MiB/s | 34.43 MiB |
| US VPS -> PC | `random100` | `pull --parallel 8`, destination `C:\Temp` | 49.326s | 2.03 MiB/s | 100.00 MiB |
| US VPS -> PC | `random100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 0`, destination `C:\Temp` | 19.706s | 5.07 MiB/s | 100.00 MiB |
| US VPS -> PC | `random100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 100`, destination `C:\Temp` | 18.539s | 5.39 MiB/s | 100.00 MiB |

Pull resume check:

- Re-running a completed local `pull` session reported `done=6` for a 5 MiB / 1,000-file smoke dataset and transferred 0 bytes.

Observations:

- For many small files, `scp -r` is not competitive on the US VPS path. It copied only about 12.8 MB in 15 minutes.
- Dynamic compression matters when the data is compressible: `mixed100` dropped from 100 MiB to 34.43 MiB on the wire and improved from 12.022s to 6.597s.
- Compression auto-skip worked for `random100`: payload stayed at 100 MiB and no zstd-compressed groups were sent.
- UDP lab mode did not beat TCP in these tests. With parallel bundles it matched TCP on compressible data, but it required repair rounds. On random data it was slightly slower.
- Smaller 8 MiB groups with parallel 16 were slower than 16 MiB groups with parallel 8 for this 100 MiB dataset, likely due to more request and extraction overhead.
- The Japan VPS needed a provider security group rule. After opening port `62321`, direct TCP and UDP transfer worked.
- On the Japan VPS path, UDP lab mode was faster than TCP in this run, but it still needed NACK repair rounds. It is promising for experimentation, not production-safe yet.
- Pull mode works through outbound PC connections and does not require a PC-side open port. In this environment, VPS -> PC throughput was noticeably lower than PC -> VPS throughput, especially for incompressible data. This appears to be path/download/local-write dependent rather than a protocol correctness issue.
- UDP fast pull uses TCP/HTTP for control and outbound UDP hello packets from the pull client. It worked without opening a PC-side inbound port. It is not full two-sided NAT traversal.
- UDP fast pull materially improved VPS -> PC transfer in these tests, especially for incompressible data, but it can require many repair packets when the sender is unlimited. Rate limiting reduces loss but was not always faster.
- Multiple UDP receive ports were added and tested on Japan VPS using `62321-62350`. They did not help push transfers in this environment. For pull transfers, `--udp-ports 8` improved `mixed100` from 9.099s to 8.444s and `random100` from 12.971s to 12.825s. A higher-concurrency `random100` pull with 16 ports reached 12.197s, but still required many repair packets.

## Google Colab CPU, Public VPS IP

Control SSH used Tailscale only to run commands on Colab. The actual `gpu-ferry pull` targets were public VPS IPs:

- Japan VPS: `JP_VPS_PUBLIC_IP:62321`
- US VPS: `US_VPS_PUBLIC_IP:4433`

On Colab, route checks to both public VPS IPs used `eth0`, not Tailscale.

| Direction | Dataset | Options | Elapsed | Source throughput | Wire payload |
|---|---:|---|---:|---:|---:|
| Japan VPS -> Colab | `mixed100` | `pull --mode tcp --parallel 8` | 5.980s | 16.72 MiB/s | 34.43 MiB |
| Japan VPS -> Colab | `mixed100` | `pull --mode udp-fast --parallel 8 --udp-ports 8 --udp-payload 1372 --rate-mbps 0` | 25.846s | 3.87 MiB/s | 34.43 MiB |
| Japan VPS -> Colab | `mixed100` | `pull --mode udp-fast --parallel 8 --udp-ports 8 --udp-payload 1372 --rate-mbps 50` | 10.895s | 9.18 MiB/s | 34.43 MiB |
| Japan VPS -> Colab | `random100` | `pull --mode tcp --parallel 8` | 12.366s | 8.09 MiB/s | 100.00 MiB |
| Japan VPS -> Colab | `random100` | `pull --mode udp-fast --parallel 8 --udp-ports 8 --udp-payload 1372 --rate-mbps 100` | 14.800s | 6.76 MiB/s | 100.00 MiB |
| US VPS -> Colab | `mixed100` | `pull --mode tcp --parallel 8` | 4.975s | 20.10 MiB/s | 34.43 MiB |
| US VPS -> Colab | `mixed100` | `pull --mode udp-fast --parallel 8 --udp-payload 1372 --rate-mbps 100` | 6.202s | 16.12 MiB/s | 34.43 MiB |
| US VPS -> Colab | `random100` | `pull --mode tcp --parallel 8` | 9.557s | 10.46 MiB/s | 100.00 MiB |

6.2 GiB estimates from these Colab runs:

- US VPS -> Colab TCP, compressible: about 5m15s.
- US VPS -> Colab TCP, incompressible: about 10m06s.
- Japan VPS -> Colab TCP, compressible: about 6m19s.
- Japan VPS -> Colab TCP, incompressible: about 13m04s.

For this Colab CPU instance, TCP pull over the public VPS IP was faster than UDP fast. UDP needed rate limiting to avoid heavy repair traffic.

## Relay Mode, PC -> US VPS -> Google Colab CPU

Relay mode was added and tested with the US VPS as a public relay:

- US VPS command: `gpu-ferry relay --listen :4433 --spool /tmp/gpu-ferry-relay-tests-20260630232459/spool --token dev-token`
- Colab command: `gpu-ferry pull --from US_VPS_PUBLIC_IP:4433 --mode tcp --dir /tmp/.../out --parallel 8 --token dev-token --session ...`
- PC command: `gpu-ferry send testdata/... --to US_VPS_PUBLIC_IP:4433 --mode tcp --parallel 8 --group-mb 16 --compress auto --token dev-token --session ...`

The Colab pull was started first and waited on the relay. The timer below is wall-clock time from starting the PC send until the Colab pull process completed.

| Dataset | PC -> relay send elapsed | Relay wall-clock to Colab complete | Source throughput by wall-clock | Wire payload | Colab files/bytes |
|---|---:|---:|---:|---:|---:|
| `mixed100` | 5.507s | 8.429s | 11.86 MiB/s | 34.43 MiB | 10,000 / 104,857,601 |
| `random100` | 13.547s | 15.989s | 6.25 MiB/s | 100.00 MiB | 10,000 / 104,857,601 |

6.2 GiB estimates from the relay runs:

- Relay TCP, compressible/mixed-like data: about 8m55s.
- Relay TCP, incompressible/random-like data: about 16m55s.

The relay process was stopped after the test. The VPS spool for these two 100 MiB test datasets used 145 MiB because the mixed dataset compressed to about 34 MiB and the random dataset stayed at about 100 MiB.
