# Sharded E-Wallet System

A distributed e-wallet system with gRPC, Raft consensus, and two-phase commit.

## Requirements

- Java 17 or higher
- Maven 3.6 or higher
- Ports 50051-50056 available

## Compilation

```bash
mvn clean compile
mvn package
```

## Execution

### Start Servers (6 terminals required)

**Partition 1 Replicas:**
```bash
java -cp target/ewallet-system-1.0.0-jar-with-dependencies.jar com.ewallet.server.PartitionServer 50051 1 replica1-1
java -cp target/ewallet-system-1.0.0-jar-with-dependencies.jar com.ewallet.server.PartitionServer 50052 1 replica1-2
java -cp target/ewallet-system-1.0.0-jar-with-dependencies.jar com.ewallet.server.PartitionServer 50053 1 replica1-3
```

**Partition 2 Replicas:**
```bash
java -cp target/ewallet-system-1.0.0-jar-with-dependencies.jar com.ewallet.server.PartitionServer 50054 2 replica2-1
java -cp target/ewallet-system-1.0.0-jar-with-dependencies.jar com.ewallet.server.PartitionServer 50055 2 replica2-2
java -cp target/ewallet-system-1.0.0-jar-with-dependencies.jar com.ewallet.server.PartitionServer 50056 2 replica2-3
```

### Start Client

```bash
java -cp target/ewallet-system-1.0.0-jar-with-dependencies.jar com.ewallet.client.EWalletClient
```

### Client Commands

| Command | Description |
|---------|-------------|
| `create <name> <balance> <partition>` | Create account |
| `balance <account_id>` | Check balance |
| `transfer <from> <to> <amount>` | Transfer funds |
| `info <account_id>` | Get account info |
| `quit` | Exit client |

## Known Limitations

1. **Fixed Partition Count** - Number of partitions (2) is set at compile time
2. **No Account Migration** - Accounts cannot move between partitions
3. **Single Machine Deployment** - All replicas run on localhost
4. **In-Memory Storage** - Data lost on restart (no persistence)
5. **Simplified Raft** - No log compaction or snapshot support
6. **2PC Recovery** - Coordinator failure during 2PC requires manual recovery
7. **Network Partitions** - Split-brain scenarios not fully handled
8. **No Authentication** - No user authentication/authorization
