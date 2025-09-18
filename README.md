# Gossippeer

A distributed peer discovery system implementing the gossip protocol for automatic network formation and message propagation.

## Overview

This project implements a decentralized peer-to-peer network where nodes automatically discover each other through gossip-based communication. The system creates a mesh topology without requiring centralized coordination, making it fault-tolerant and scalable.

## Architecture

### Core Components

- **Transport Layer**: TCP-based communication handling raw byte streams
- **Gossip Protocol**: Epidemic-style message propagation with TTL control
- **Peer Discovery**: Automatic network topology formation through peer list exchange
- **Connection Management**: Heartbeat monitoring and connection lifecycle management

### Message Types

The gossip protocol uses four message types:

- `PEER_LIST_REQUEST`: Request for known peers from a connected node
- `PEER_LIST_RESPONSE`: Response containing a list of known peer addresses  
- `HEARTBEAT`: Keep-alive messages to maintain connection health
- `DATA_GOSSIP`: Application data propagated through the network

### Network Formation

1. **Bootstrap Phase**: New nodes connect to one or more seed peers
2. **Discovery Phase**: Nodes exchange peer lists to learn about the network
3. **Propagation Phase**: Peer information spreads through gossip rounds
4. **Steady State**: Nodes maintain connections and monitor peer health

## How It Works

### Peer Discovery Process

1. **Initial Connection**: A new node connects to a bootstrap peer
2. **Peer List Request**: The new node requests known peers from the bootstrap peer
3. **Peer List Response**: The bootstrap peer shares its known peer addresses
4. **Recursive Discovery**: The new node connects to discovered peers and repeats the process
5. **Network Integration**: The node becomes part of the mesh topology

### Gossip Protocol Implementation

The gossip protocol ensures reliable message delivery across the network:

- **TTL (Time To Live)**: Messages have a hop count to prevent infinite loops
- **Epidemic Spreading**: Messages propagate to multiple peers simultaneously
- **Fault Tolerance**: Network remains connected even if nodes fail
- **Scalability**: Protocol performance scales logarithmically with network size

### Connection Management

- **Heartbeat System**: Periodic ping/pong messages detect failed connections
- **Automatic Cleanup**: Dead peers are removed from peer lists
- **Connection Limits**: Nodes maintain a reasonable number of active connections
- **Reconnection Logic**: Failed connections trigger peer discovery updates

## Usage

### Starting a Seed Node

```bash
go run . -addr=:3000 -id=seed-node
```

### Starting Additional Nodes

```bash
# Connect to the seed node
go run . -addr=:3001 -id=node-1 -seeds=localhost:3000

# Connect to any existing node
go run . -addr=:3002 -id=node-2 -seeds=localhost:3001

# Connect to multiple bootstrap peers for redundancy
go run . -addr=:3003 -id=node-3 -seeds=localhost:3000,localhost:3001
```

### Command Line Options

- `-addr`: Listen address for the node (default: `:3000`)
- `-id`: Unique identifier for the node (auto-generated if not provided)
- `-seeds`: Comma-separated list of bootstrap peer addresses

## Network Behavior

### Automatic Discovery

Once nodes are started with minimal bootstrap information, the network automatically:

- Discovers all existing peers through gossip propagation
- Maintains optimal connection topology
- Adapts to node failures and recoveries
- Integrates new nodes seamlessly

### Message Flow

```
Node A → Bootstrap → Node B (seed)
Node B → Peer List → [Node C, Node D]
Node A → Connect → Node C, Node D
Node A → Gossip → All Connected Peers
```

### Fault Tolerance

The network handles various failure scenarios:

- **Node Failures**: Automatic detection and peer list updates
- **Network Partitions**: Separate components continue operating independently
- **Seed Node Loss**: Network continues functioning with remaining nodes
- **Connection Instability**: Heartbeat system maintains connection health

## Configuration

### Timeouts and Intervals

- **Heartbeat Interval**: 30 seconds between heartbeat messages
- **Connection Timeout**: Standard TCP timeout for connection establishment
- **Message TTL**: Default 5 hops for gossip message propagation

### Network Limits

- **Maximum Message Size**: 1MB for gossip payload
- **Buffer Sizes**: 100 message buffer for incoming messages and peer connections
- **Peer Connections**: No hard limit, naturally bounded by network topology

## Technical Details

### Message Format

Messages use JSON encoding for simplicity and debugging:

```json
{
  "Type": 0,
  "TTL": 3,
  "Timestamp": 1640995200,
  "Data": "base64-encoded-payload"
}
```

### Protocol Flow

1. **Handshake**: Basic connection establishment (currently no-op)
2. **Peer Exchange**: Immediate peer list request upon connection
3. **Heartbeat Loop**: Continuous health monitoring
4. **Message Processing**: JSON unmarshaling and type-based routing

### Error Handling

- **Connection Errors**: Automatic peer removal and cleanup
- **Malformed Messages**: Logged and discarded without network impact
- **Resource Exhaustion**: Graceful degradation with connection limits

## Development

### Project Structure

```
├── main.go           # Application entry point and CLI handling
├── server.go         # Gossip protocol implementation
├── transport.go      # Transport interface definitions
├── tcp_transport.go  # TCP transport implementation
├── encoding.go       # Message encoding/decoding utilities
└── handshake.go      # Connection handshake logic
```

### Building and Running

```bash
# Build the application
go build -o gossip-peer .

# Run with default settings
./gossip-peer

# Run with custom configuration
./gossip-peer -addr=:8080 -id=my-node -seeds=peer1:3000,peer2:3000
```

## Use Cases

### Distributed Systems

- Service discovery in microservice architectures
- Peer-to-peer file sharing networks
- Distributed cache invalidation
- Blockchain and cryptocurrency networks

### Real-time Applications

- Chat and messaging systems
- Multiplayer gaming networks
- Live data streaming
- Collaborative editing platforms

## Future Enhancements

- **Security**: Authentication and encryption for peer communications
- **Persistence**: State persistence for network topology recovery
- **Metrics**: Network statistics and monitoring capabilities
- **Load Balancing**: Intelligent peer selection based on latency and load
- **Protocol Optimization**: Advanced gossip algorithms for specific use cases

## Contributing

This project demonstrates core concepts of distributed systems and peer-to-peer networking. Contributions are welcome for improving protocol efficiency, adding security features, or extending functionality for specific use cases.