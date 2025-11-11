# Event Bus (NATS)

Central message bus for asynchronous communication between RABBIT game microservices.

## Architecture

Built on **NATS** - the fastest, most lightweight message queue:
- **11M+ messages/second** throughput per node
- **Sub-millisecond** latency for pub/sub
- **Clustering** for high availability
- **JetStream** for persistence and delivery guarantees
- **Topic-based routing** with wildcards
- **Request/Reply** for synchronous RPC-style calls

## Why NATS?

Compared to alternatives:

| Feature | NATS | Kafka | RabbitMQ | Redis Pub/Sub |
|---------|------|-------|----------|---------------|
| Latency | <1ms | 5-10ms | 2-5ms | <1ms |
| Throughput | 11M/s | 1M/s | 50K/s | 1M/s |
| Persistence | Yes (JetStream) | Yes | Yes | No |
| Clustering | Native | Complex | Moderate | Master-Slave |
| Memory | 10MB | 1GB+ | 200MB+ | 100MB+ |
| Language | Go | Java/Scala | Erlang | C |

**NATS wins** on: Speed, simplicity, low resource usage, native clustering.

## Event Topics

### Combat Events
```
combat.damage-dealt           # Entity took damage
combat.damage-blocked         # Damage was blocked
combat.healing-done           # Entity was healed
combat.knockback-applied      # Entity was knocked back
combat.death                  # Entity died
```

### Evolution Events
```
evolution.xp-gained           # Player gained XP
evolution.leveled-up          # Player gained a level
evolution.evolved             # Player evolved to new form
evolution.abilities-granted   # New abilities unlocked
```

### Boss Events
```
boss.spawned                  # Boss instance created
boss.phase-change             # Boss entered new phase
boss.ability-used             # Boss used an ability
boss.defeated                 # Boss was killed
boss.respawn-scheduled        # Boss will respawn at time
```

### Player Events
```
player.joined                 # Player connected
player.disconnected           # Player left game
player.position-update        # Player moved
player.action                 # Player performed action
player.chat                   # Player sent chat message
```

### World Events
```
world.zone-loaded             # Zone became active
world.zone-unloaded           # Zone shut down
world.instance-created        # New dungeon instance
world.weather-change          # Weather system update
```

### Faction Events
```
faction.rep-changed           # Player reputation updated
faction.rank-up               # Player gained faction rank
faction.war-declared          # Faction war started
faction.war-ended             # Faction war concluded
```

### Trading Events
```
trading.offer-created         # New trade offer posted
trading.trade-completed       # Trade executed
trading.auction-bid           # Auction bid placed
trading.auction-ended         # Auction concluded
```

### PvP Events
```
pvp.match-started             # PvP match began
pvp.match-ended               # PvP match concluded
pvp.ranking-updated           # Player ranking changed
pvp.tournament-started        # Tournament began
```

## Event Schema

All events follow this structure:

```json
{
  "event_id": "uuid-v4",
  "event_type": "combat.damage-dealt",
  "timestamp": 1234567890123,
  "source_service": "combat-service",
  "data": {
    // Event-specific payload
  },
  "metadata": {
    "game_version": "0.1.0",
    "region": "us-west-1"
  }
}
```

### Example: Damage Dealt Event

```json
{
  "event_id": "a3f2c8d1-9f3e-4a2b-8c1d-5e9f7a3b2c1d",
  "event_type": "combat.damage-dealt",
  "timestamp": 1234567890123,
  "source_service": "combat-service",
  "data": {
    "attacker_id": "player-123",
    "defender_id": "boss-instance-456",
    "damage_amount": 500,
    "damage_type": "fire",
    "is_critical": true,
    "position": {"x": 100, "y": 50, "z": 200}
  },
  "metadata": {
    "game_version": "0.1.0",
    "region": "us-west-1"
  }
}
```

## NATS Configuration

### Server Config (nats-server.conf)

```conf
# Server settings
port: 4222
http_port: 8222

# Clustering
cluster {
  name: rabbit-cluster
  port: 6222
  routes = [
    nats://nats1:6222
    nats://nats2:6222
    nats://nats3:6222
  ]
}

# JetStream for persistence
jetstream {
  store_dir: /data/jetstream
  max_mem: 1G
  max_file: 10G
}

# Logging
debug: false
trace: false
logtime: true
log_file: "/var/log/nats/nats.log"

# Limits
max_payload: 1MB
max_connections: 100000
```

### JetStream Streams

**Combat Stream** - Persists all combat events for analytics
```bash
nats stream add COMBAT \
  --subjects "combat.*" \
  --retention limits \
  --max-msgs 10000000 \
  --max-age 7d
```

**Boss Stream** - Critical boss events with long retention
```bash
nats stream add BOSS \
  --subjects "boss.*" \
  --retention limits \
  --max-msgs 1000000 \
  --max-age 30d
```

**Player Stream** - Player actions and state changes
```bash
nats stream add PLAYER \
  --subjects "player.*" \
  --retention limits \
  --max-msgs 50000000 \
  --max-age 30d
```

## Client Usage

### Go Example

```go
package main

import (
    "encoding/json"
    "github.com/nats-io/nats.go"
)

type Event struct {
    EventID       string                 `json:"event_id"`
    EventType     string                 `json:"event_type"`
    Timestamp     int64                  `json:"timestamp"`
    SourceService string                 `json:"source_service"`
    Data          map[string]interface{} `json:"data"`
    Metadata      map[string]interface{} `json:"metadata"`
}

func main() {
    // Connect to NATS
    nc, _ := nats.Connect("nats://localhost:4222")
    defer nc.Close()

    // Publish event
    event := Event{
        EventID:       generateUUID(),
        EventType:     "combat.damage-dealt",
        Timestamp:     time.Now().UnixMilli(),
        SourceService: "combat-service",
        Data: map[string]interface{}{
            "attacker_id":   "player-123",
            "defender_id":   "boss-456",
            "damage_amount": 500,
        },
    }

    data, _ := json.Marshal(event)
    nc.Publish("combat.damage-dealt", data)

    // Subscribe to events
    nc.Subscribe("combat.*", func(msg *nats.Msg) {
        var event Event
        json.Unmarshal(msg.Data, &event)
        handleEvent(event)
    })
}
```

### Elixir Example

```elixir
defmodule EventBus.Client do
  use GenServer

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  def publish(topic, event) do
    GenServer.cast(__MODULE__, {:publish, topic, event})
  end

  def subscribe(topic, callback) do
    GenServer.call(__MODULE__, {:subscribe, topic, callback})
  end

  @impl true
  def init(_opts) do
    {:ok, conn} = Gnat.start_link(%{host: "localhost", port: 4222})
    {:ok, %{conn: conn, subscriptions: %{}}}
  end

  @impl true
  def handle_cast({:publish, topic, event}, state) do
    event_json = Jason.encode!(event)
    Gnat.pub(state.conn, topic, event_json)
    {:noreply, state}
  end

  @impl true
  def handle_call({:subscribe, topic, callback}, _from, state) do
    {:ok, subscription} = Gnat.sub(state.conn, self(), topic)
    new_subs = Map.put(state.subscriptions, topic, {subscription, callback})
    {:reply, :ok, %{state | subscriptions: new_subs}}
  end

  @impl true
  def handle_info({:msg, %{topic: topic, body: body}}, state) do
    event = Jason.decode!(body)
    {_sub, callback} = state.subscriptions[topic]
    callback.(event)
    {:noreply, state}
  end
end
```

### Rust Example

```rust
use nats;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Event {
    event_id: String,
    event_type: String,
    timestamp: i64,
    source_service: String,
    data: serde_json::Value,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Connect
    let nc = nats::connect("nats://localhost:4222")?;

    // Publish
    let event = Event {
        event_id: uuid::Uuid::new_v4().to_string(),
        event_type: "combat.damage-dealt".to_string(),
        timestamp: chrono::Utc::now().timestamp_millis(),
        source_service: "combat-service".to_string(),
        data: serde_json::json!({
            "attacker_id": "player-123",
            "damage_amount": 500
        }),
    };

    let payload = serde_json::to_vec(&event)?;
    nc.publish("combat.damage-dealt", &payload)?;

    // Subscribe
    let sub = nc.subscribe("combat.*")?;
    for msg in sub.messages() {
        let event: Event = serde_json::from_slice(&msg.data)?;
        handle_event(event);
    }

    Ok(())
}
```

## Monitoring

### NATS Monitoring Endpoints (Port 8222)

- `GET /varz` - Server information and statistics
- `GET /connz` - Connection information
- `GET /routez` - Route information (clustering)
- `GET /subsz` - Subscription information
- `GET /jsz` - JetStream information

### Prometheus Metrics

NATS exports Prometheus metrics on port 7777:

```yaml
- nats_server_connections - Active connections
- nats_server_in_msgs - Messages received
- nats_server_out_msgs - Messages sent
- nats_server_in_bytes - Bytes received
- nats_server_out_bytes - Bytes sent
- nats_jetstream_messages - JetStream message count
```

## Deployment

### Docker Compose

```yaml
version: '3.8'

services:
  nats1:
    image: nats:2.10-alpine
    ports:
      - "4222:4222"    # Client connections
      - "8222:8222"    # HTTP monitoring
      - "6222:6222"    # Cluster routing
    volumes:
      - ./nats-server.conf:/etc/nats/nats-server.conf
      - nats1-data:/data
    command: ["-c", "/etc/nats/nats-server.conf"]

  nats2:
    image: nats:2.10-alpine
    ports:
      - "4223:4222"
      - "8223:8222"
      - "6223:6222"
    volumes:
      - ./nats-server.conf:/etc/nats/nats-server.conf
      - nats2-data:/data
    command: ["-c", "/etc/nats/nats-server.conf"]

  nats3:
    image: nats:2.10-alpine
    ports:
      - "4224:4222"
      - "8224:8222"
      - "6224:6222"
    volumes:
      - ./nats-server.conf:/etc/nats/nats-server.conf
      - nats3-data:/data
    command: ["-c", "/etc/nats/nats-server.conf"]

volumes:
  nats1-data:
  nats2-data:
  nats3-data:
```

### Kubernetes

```yaml
apiVersion: apps/v1
kind: StatefulSet
metadata:
  name: nats
spec:
  serviceName: nats
  replicas: 3
  selector:
    matchLabels:
      app: nats
  template:
    metadata:
      labels:
        app: nats
    spec:
      containers:
      - name: nats
        image: nats:2.10-alpine
        ports:
        - containerPort: 4222
          name: client
        - containerPort: 6222
          name: cluster
        - containerPort: 8222
          name: monitor
        volumeMounts:
        - name: config
          mountPath: /etc/nats
        - name: data
          mountPath: /data
      volumes:
      - name: config
        configMap:
          name: nats-config
  volumeClaimTemplates:
  - metadata:
      name: data
    spec:
      accessModes: ["ReadWriteOnce"]
      resources:
        requests:
          storage: 10Gi
```

## Performance

- **Throughput**: 11M+ msgs/sec per node
- **Latency**: <1ms for pub/sub (same datacenter)
- **Memory**: ~10MB base, +100 bytes per subscription
- **Connections**: 100K+ concurrent connections per node
- **Clustering**: Linear horizontal scaling

## Event Ordering Guarantees

- **Per-topic**: Messages on same topic are ordered
- **JetStream**: Exactly-once delivery with acknowledgments
- **Wildcards**: `combat.*` receives all combat events in order

## Best Practices

1. **Topic Naming**: Use hierarchical structure (`service.category.action`)
2. **Payload Size**: Keep under 1MB (use references for large data)
3. **Error Handling**: Use reply subjects for synchronous error responses
4. **Monitoring**: Track subscription counts and message rates
5. **Load Balancing**: Use queue groups for work distribution

## License

Proprietary - RABBIT Game
