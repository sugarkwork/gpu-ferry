# gpu-ferry

Experimental personal file transfer tool for many-file datasets.

The current MVP focuses on:

- streaming directory transfer without creating a `.7z`/`.tar` archive file
- dynamic per-bundle zstd compression
- direct extraction on the receiver
- chunk/bundle transfer over parallel TCP
- pull mode for NAT-side receivers
- experimental reliable UDP transfer with HTTP control and NACK repair
- optimized UDP fast mode for push and one-sided-NAT pull
- resumable group state on the receiver

## Download

Prebuilt binaries are published on GitHub Releases:

- https://github.com/sugarkwork/gpu-ferry/releases/latest

Linux amd64:

```bash
curl -L -o gpu-ferry https://github.com/sugarkwork/gpu-ferry/releases/latest/download/gpu-ferry-linux-amd64
chmod +x gpu-ferry
sudo install -m 0755 gpu-ferry /usr/local/bin/gpu-ferry
gpu-ferry version
```

Windows amd64:

```powershell
Invoke-WebRequest -Uri https://github.com/sugarkwork/gpu-ferry/releases/latest/download/gpu-ferry-windows-amd64.exe -OutFile gpu-ferry.exe
.\gpu-ferry.exe version
```

## Build

Go is installed locally in `.tools/go`.

```powershell
.\scripts\build.ps1
```

Outputs:

- `bin\gpu-ferry.exe`
- `bin\gpu-ferry-linux-amd64`

## Generate Test Data

```powershell
.\bin\gpu-ferry.exe gen-testdata --dir testdata\mixed100 --size-mb 100 --files 10000 --kind mixed
.\bin\gpu-ferry.exe gen-testdata --dir testdata\random100 --size-mb 100 --files 10000 --kind random
```

## Receive

```bash
gpu-ferry recv --listen :4433 --dir /tmp/gpu-ferry-recv --token dev-token --once
```

`--once` exits after the sender calls finish.

## Send Over TCP

```powershell
.\bin\gpu-ferry.exe send testdata\mixed100 --to HOST:4433 --mode tcp --parallel 8 --group-mb 16 --compress auto --token dev-token
```

## Send Over UDP Lab Mode

```powershell
.\bin\gpu-ferry.exe send testdata\mixed100 --to HOST:4433 --udp-to HOST:4433 --mode udp-lab --parallel 8 --group-mb 16 --compress auto --rate-mbps 0 --token dev-token
```

Use `--udp-to` when TCP control and UDP data use different ports.

## Send Over UDP Fast Mode

`udp-fast` keeps HTTP for control and uses UDP for data packets plus selective repair.

```powershell
.\bin\gpu-ferry.exe send testdata\mixed100 --to HOST:62321 --mode udp-fast --parallel 16 --group-mb 8 --compress auto --udp-payload 1372 --rate-mbps 0 --token dev-token
```

`--rate-mbps 0` means unlimited send. Set a total rate, such as `--rate-mbps 100`, when packet loss is high.

If the receiver has a UDP port range open, spread bundles across sequential ports:

```bash
gpu-ferry recv --listen :62321 --udp-ports 8 --dir /tmp/gpu-ferry-recv --token dev-token
```

```powershell
.\bin\gpu-ferry.exe send testdata\mixed100 --to HOST:62321 --mode udp-fast --parallel 16 --group-mb 8 --udp-payload 1372 --udp-ports 8 --token dev-token
```

## Pull Mode

Use this when the destination PC has no global IP or open inbound port. The VPS or GPU host listens, and the PC makes outbound connections to fetch the data.

On the source host:

```bash
gpu-ferry serve /path/to/dataset --listen :62321 --token dev-token --group-mb 16 --compress auto --once
```

On this PC:

```powershell
.\bin\gpu-ferry.exe pull --from HOST:62321 --dir C:\Temp\dataset --parallel 8 --token dev-token --session dataset-pull-1
```

Re-run the same command with the same `--session` and `--dir` to skip already completed groups.

Pull over UDP fast mode:

```powershell
.\bin\gpu-ferry.exe pull --from HOST:62321 --mode udp-fast --dir C:\Temp\dataset --parallel 8 --udp-payload 1372 --rate-mbps 0 --token dev-token --session dataset-pull-udp-1
```

For UDP pull, the client sends UDP hello packets first. This works when the source `serve` host has a reachable public UDP port and the client can send outbound UDP. It is not full peer-to-peer NAT traversal.

Multiple UDP ports also work for pull:

```bash
gpu-ferry serve /path/to/dataset --listen :62321 --udp-ports 8 --token dev-token --group-mb 16 --compress auto --once
```

```powershell
.\bin\gpu-ferry.exe pull --from HOST:62321 --mode udp-fast --dir C:\Temp\dataset --parallel 8 --udp-payload 1372 --udp-ports 8 --token dev-token --session dataset-pull-udp-ports
```

## Relay Mode

Use relay mode when both the source PC and the destination GPU/Colab instance can make outbound connections, but the GPU/Colab side has no public inbound port.

On the public VPS:

```bash
gpu-ferry relay --listen :4433 --spool /tmp/gpu-ferry-relay --token dev-token
```

On the GPU/Colab side, start the pull first. It waits until the sender starts the same session:

```bash
gpu-ferry pull --from VPS_PUBLIC_IP:4433 --mode tcp --dir /tmp/dataset --parallel 8 --token dev-token --session dataset-relay-1
```

On this PC:

```powershell
.\bin\gpu-ferry.exe send C:\path\to\dataset --to VPS_PUBLIC_IP:4433 --mode tcp --parallel 8 --group-mb 16 --compress auto --token dev-token --session dataset-relay-1
```

The relay does not extract files on the VPS. It stores compressed frame bundles in the spool directory and serves each bundle to pull clients as soon as it arrives. This overlaps PC -> VPS upload with VPS -> GPU/Colab download, without creating one large archive file.

## Upload Linux Binary

```powershell
.\scripts\upload-gpu-ferry.ps1 -HostName VPS_PUBLIC_IP -Port 22
```

## Current Caveats

- `dev-token` is only a sample token. Use a long random token on any public network.
- UDP modes are for measurement, not production. They do not have robust congestion control yet.
- The receiver writes final files directly and tracks completed groups in `.gpu-ferry-state`.
- Per-chunk SHA-256 verification is enabled by default. Use `--verify none` to isolate transfer speed.
- Relay mode currently uses TCP and keeps per-bundle spool files on the VPS until manually cleaned up.
