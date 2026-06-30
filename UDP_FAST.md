# UDP Fast Design Notes

`udp-fast` is an experimental data plane. It keeps TCP/HTTP for setup and repair control, and sends bundle payload bytes over UDP.

## Push

```text
PC sender -> public receiver
HTTP: /start, /udpfast/start, /udpfast/missing, /udpfast/commit, /finish
UDP:  data packets from sender to receiver
```

The sender builds compressed bundles, registers each bundle over HTTP, blasts UDP packets, asks for missing packet indexes, retransmits only missing packets, then commits the bundle.

## Pull

```text
NAT-side client -> public serve host
HTTP: /manifest, /udpfast/pull/start, /udpfast/pull/repair, /udpfast/pull/commit, /finish
UDP:  client sends hello first; server replies to that observed address
```

This is one-sided NAT traversal:

- The `serve` host must have a reachable public TCP and UDP port.
- The pull client does not need an inbound open port.
- The client sends UDP hello packets to the server.
- The server learns the client's source address from the hello packet.
- The server sends data from the same UDP port back to that address.

This is not full peer-to-peer UDP hole punching between two private hosts. If both sides are behind restrictive NAT and no public endpoint exists, a relay/TURN-like server is still required.

## Packet Format

UDP data uses `FSF1` packets:

```text
magic         4 bytes  "FSF1"
kind          1 byte   data=1, hello=2
flags         1 byte
header_len    2 bytes
session_hash  8 bytes
bundle_id     4 bytes
packet_index  4 bytes
packet_count  4 bytes
data_len      2 bytes
reserved      2 bytes
payload       data_len bytes
```

`packet_count` is 32-bit so larger bundle sizes remain possible.

## Current Tuning Knobs

- `--parallel`: number of concurrent bundles.
- `--group-mb`: uncompressed target size per bundle.
- `--udp-payload`: payload bytes per UDP packet. `1372` worked well in the current tests.
- `--udp-ports`: number of sequential UDP ports. Bundles are mapped by `bundle_id % udp_ports`.
- `--rate-mbps`: total target send rate. `0` means unlimited.

## Multiple UDP Ports

When `--udp-ports N` is set, the public side listens on sequential ports starting from the base port. For example:

```bash
gpu-ferry recv --listen :62321 --udp-ports 8 ...
gpu-ferry serve /data --listen :62321 --udp-ports 8 ...
```

Clients use the same base address and count:

```powershell
gpu-ferry send data --to HOST:62321 --mode udp-fast --udp-ports 8 ...
gpu-ferry pull --from HOST:62321 --mode udp-fast --udp-ports 8 ...
```

The implementation distributes bundles across ports using `bundle_id % udp_ports`.

This can help when a single UDP socket or 5-tuple is a bottleneck, but it can also increase burstiness and repair traffic. In the current Japan VPS tests, multiple ports helped pull mode modestly and hurt push mode.

## Current Limitations

- No production-grade congestion control yet.
- Repair is HTTP-driven and list-based.
- No FEC/parity packets yet.
- No encryption on the custom transport beyond the token. Use only on trusted paths or add TLS/authenticated encryption before production use.
- UDP may be blocked or throttled on some networks.
