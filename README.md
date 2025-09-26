# Go Mesh Network Simulation

A resilient mesh network implementation using distance-vector routing built from scratch in Go.

Just experimenting with network protocols and distributed systems.

## What is this?

an implementation of a resilient mesh network, built step by step to understand how distributed routing actually works under the hood. It implements a distance-vector routing protocol with automatic failure recovery and dynamic topology discovery.

## Features

**Complete mesh network implementation**

- UDP-based peer-to-peer communication
- Distance-vector routing with Bellman-Ford algorithm
- Automatic route discovery and propagation

**Self-healing network topology**

- Automatic failure detection and recovery
- Route expiration and cleanup (15-second timeout)
- Alternative path discovery when nodes fail

**Interactive CLI management**

- Create and manage nodes dynamically
- Real-time routing table visualization
- Network statistics and monitoring
- Message sending and forwarding simulation

**Network discovery features**

- node connections
- Automatic neighbor discovery via routing analysis
- Port scanning for nearby mesh nodes

## What I learned

- **Distance-vector routing algorithms** work by nodes sharing their complete routing knowledge with neighbors comparing the distance and using the neighbor with the shortest path
- **Network resilience** comes from redundant paths and automatic route expiration
- **UDP networking in Go** and handling concurrent message processing
- **Distributed state management** and the challenges of keeping routing tables synchronized

## How it works

### Core Components

**Nodes** communicate over UDP and maintain routing tables that map destinations to next-hop neighbors with distance metrics. Every 3 seconds, nodes broadcast their entire routing table to all direct neighbors (Hello messages).

**Route Discovery** happens when nodes receive Hello messages - they learn about new destinations and update their tables if they find shorter paths or need to refresh existing routes.

**Failure Recovery** occurs automatically - routes expire after 15 seconds without updates, forcing nodes to find alternative paths through the remaining network topology.

**Message Forwarding** uses the routing table to determine the next hop toward any destination, with TTL to prevent infinite loops.

### Network Topology

The simulation creates a resilient mesh where nodes have multiple paths to reach each other:

```
A ←→ B ←→ C
↑           ↑
↓           ↓
D ←→←→←→←→ C
```

When node B fails, A can still reach C through the backup path: A → D → C.

## Usage

```bash
go run main.go
```

**Interactive Commands:**

- `create A 9001` - Create node A on port 9001
- `connect A B` - Connect nodes A and B
- `send A C Hello!` - Send message from A to C
- `routes` - Show all routing tables
- `stats` - Show network statistics
- `demo` - Run resilience demonstration

## TODO

**Enhanced Node Discovery**: Implement intelligent node discovery where nodes periodically broadcast their identity and location information. Each node would:

- Ping their network area with a unique encoded ID containing metadata (node capabilities, location, etc.)
- Listen for similar broadcasts from unknown nodes
- Automatically establish connections with discovered compatible nodes
- Build a more complete network topology without manual intervention

This would enable true mesh network bootstrapping where nodes can join and discover the existing network automatically.
