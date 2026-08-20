# gossip-mesh

⚡ High-performance, decentralized P2P cluster node discovery and distributed state synchronization engine in Go.

Inspired by the **SWIM** (Structured Weakly-consistent Infection-style Process Group Membership) protocol and epidemic gossip dissemination.

```
  ___  ___  ___ ___ _ _ __  __ _ ___ ___
 / _ \/ _ \(_-</ -_) '_/ _\/ _' (_-</ -_)
 \___/\___/___/\__/_|  \__/\__,_/___/\__/
  P2P Cluster Gossip & Membership Engine

● Node 'node-1' listening on 127.0.0.1:7946

gossip> members
--- Cluster Membership Table ---
  • node-1               127.0.0.1:7946   ALIVE    (last seen: 0s ago)
  • node-2               127.0.0.1:7947   ALIVE    (last seen: 240ms ago)
  • node-3               127.0.0.1:7948   ALIVE    (last seen: 120ms ago)
```

## Features

- 🌐 **Epidemic Gossip Propagation** — Exponential O(log N) infection-style dissemination with configurable fan-out.
- 💓 **SWIM Failure Detection** — Decentralized ping-ack heartbeats detecting unresponsive nodes within milliseconds.
- 🔄 **Anti-Entropy State Sync** — Replicates distributed key-value metadata across all joining and active nodes.
- ⚡ **Zero External Dependencies** — Built purely on Go's standard library (`net`, `sync`, `encoding/json`).
- 💻 **Interactive CLI Shell** — Built-in commands to join clusters, inspect membership, and broadcast state updates.

## Installation

```bash
go install github.com/daavexyz/gossip-mesh@latest
```

Or build from source:

```bash
git clone https://github.com/daavexyz/gossip-mesh.git
cd gossip-mesh
go build -o gossip-mesh main.go
```

## Usage

### Start Node 1 (Bootstrap Node):
```bash
./gossip-mesh --id node-1 --port 7946
```

### Start Node 2 (Join Node 1):
```bash
./gossip-mesh --id node-2 --port 7947 --join 127.0.0.1:7946
```

### Start Node 3 (Join Node 2):
```bash
./gossip-mesh --id node-3 --port 7948 --join 127.0.0.1:7947
```

### Broadcast Replicated State:
```bash
gossip> set region "eu-central-1"
gossip> set status "ready"
```

## License

MIT © [dave](https://github.com/daavexyz)
