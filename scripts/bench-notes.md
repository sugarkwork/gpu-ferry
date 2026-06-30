# Benchmark Notes

Create 100 MiB / 10,000-file test data:

```powershell
.\bin\gpu-ferry.exe gen-testdata --dir testdata\mixed100 --size-mb 100 --files 10000 --kind mixed
.\bin\gpu-ferry.exe gen-testdata --dir testdata\random100 --size-mb 100 --files 10000 --kind random
.\bin\gpu-ferry.exe gen-testdata --dir testdata\text100 --size-mb 100 --files 10000 --kind text
```

Start a receiver on a VPS:

```bash
gpu-ferry recv --listen :4433 --dir /tmp/gpu-ferry-recv --token dev-token --once
```

Send over TCP:

```powershell
.\bin\gpu-ferry.exe send testdata\mixed100 --to HOST:4433 --mode tcp --parallel 8 --group-mb 16 --compress auto
```

Send over UDP lab mode:

```powershell
.\bin\gpu-ferry.exe send testdata\mixed100 --to HOST:4433 --udp-to HOST:4433 --mode udp-lab --parallel 8 --group-mb 16 --compress auto --rate-mbps 0
```

Useful baselines:

```powershell
scp -r -i $HOME/.ssh/vps.key testdata\mixed100 root@HOST:/tmp/scp-mixed100
```

```bash
tar -C testdata -cf - mixed100 | zstd -1 -T0 | ssh root@HOST 'mkdir -p /tmp/tar-zstd && zstd -d | tar -C /tmp/tar-zstd -xf -'
```
