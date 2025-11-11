# RABBIT Event Bus - Quick Start Guide

Get the NATS-based event bus running in 2 minutes.

## Prerequisites

- Docker and Docker Compose
- NATS CLI (optional, for testing): `brew install nats-io/nats-tools/nats` or `go install github.com/nats-io/natscli/nats@latest`

## Quick Start

### 1. Start the NATS Cluster

```bash
make start
```

This starts:
- 3 NATS servers in cluster mode (ports 4222, 4223, 4224)
- HTTP monitoring on ports 8222, 8223, 8224
- Prometheus on port 9090
- Grafana on port 3000

### 2. Setup JetStream Streams

```bash
make setup-streams
```

This creates 8 persistent streams:
- COMBAT - Combat events (7 days retention)
- EVOLUTION - Player progression (30 days)
- BOSS - Boss events (30 days)
- PLAYER - Player actions (30 days)
- WORLD - World events (7 days)
- FACTION - Faction reputation (90 days)
- TRADING - Trading & economy (90 days)
- PVP - PvP matches (90 days)

### 3. Test the Event Bus

```bash
make test-events
```

This publishes test events and verifies subscriptions work.

## Verify Everything Works

### Check Cluster Health
```bash
make health
```

### View Logs
```bash
make logs
```

### Check Statistics
```bash
make stats
```

### View Monitoring Dashboard
```bash
make monitor
```

## Usage Examples

### Publish an Event (CLI)

```bash
nats pub combat.damage-dealt '{
  "event_type": "combat.damage-dealt",
  "data": {
    "attacker_id": "player-123",
    "damage": 500
  }
}'
```

### Subscribe to Events (CLI)

```bash
# Subscribe to all combat events
nats sub combat.*

# Subscribe to specific event
nats sub boss.defeated
```

### Go Client

```go
import "github.com/nats-io/nats.go"

nc, _ := nats.Connect("nats://localhost:4222")
nc.Publish("combat.damage-dealt", []byte(`{"damage": 500}`))
nc.Subscribe("combat.*", func(msg *nats.Msg) {
    fmt.Println("Received:", string(msg.Data))
})
```

### Elixir Client

```elixir
{:ok, conn} = Gnat.start_link(%{host: "localhost", port: 4222})
Gnat.pub(conn, "combat.damage-dealt", ~s({"damage": 500}))
Gnat.sub(conn, self(), "combat.*")
```

## Event Topics

Available event topics:
- `combat.*` - Damage, healing, death, knockback
- `evolution.*` - XP, level ups, evolutions
- `boss.*` - Spawns, defeats, phase changes
- `player.*` - Join, disconnect, movement, actions
- `world.*` - Zones, instances, weather
- `faction.*` - Reputation, wars, ranks
- `trading.*` - Offers, trades, auctions
- `pvp.*` - Matches, rankings, tournaments

## Monitoring

### NATS Monitoring UI
Open http://localhost:8222 to see:
- Connection count
- Message rates (in/out)
- Subscription count
- Server info

### Prometheus
Open http://localhost:9090 to query metrics:
- `nats_server_in_msgs_total` - Total messages received
- `nats_server_connections` - Active connections
- `nats_jetstream_messages` - JetStream message count

### Grafana
Open http://localhost:3000 (admin/admin) to view dashboards.

## Troubleshooting

### NATS Not Starting
```bash
# Check logs
make logs

# Restart
make restart
```

### Can't Connect
```bash
# Verify cluster is running
make ps

# Check health
make health

# Try connecting to different node
nats -s nats://localhost:4223 pub test "hello"
```

### Streams Not Working
```bash
# Re-setup streams
make setup-streams

# List streams
nats stream list

# Check specific stream
nats stream info COMBAT
```

## Cleanup

```bash
# Stop cluster
make stop

# Stop and remove all data
make clean
```

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    RABBIT Services                      │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐             │
│  │ Combat   │  │Evolution │  │  Boss    │             │
│  │ Service  │  │ Service  │  │ Service  │  ...        │
│  └─────┬────┘  └─────┬────┘  └─────┬────┘             │
│        │             │              │                   │
└────────┼─────────────┼──────────────┼───────────────────┘
         │             │              │
         └─────────────┼──────────────┘
                       │
         ┌─────────────▼─────────────┐
         │      NATS Event Bus       │
         │  ┌────────┬────────┬────┐ │
         │  │ Node 1 │ Node 2 │Node│ │
         │  │  4222  │  4223  │3224│ │
         │  └────────┴────────┴────┘ │
         │     JetStream Streams     │
         │  ┌──────────────────────┐ │
         │  │ COMBAT, BOSS, PLAYER │ │
         │  │ EVOLUTION, PVP, etc  │ │
         │  └──────────────────────┘ │
         └────────────────────────────┘
                       │
         ┌─────────────▼─────────────┐
         │   Monitoring & Metrics    │
         │  ┌──────────┬──────────┐  │
         │  │Prometheus│ Grafana  │  │
         │  │   9090   │   3000   │  │
         │  └──────────┴──────────┘  │
         └────────────────────────────┘
```

## Next Steps

1. **Integrate Services**: Add NATS client to your game services
2. **Custom Streams**: Create additional JetStream streams for your needs
3. **Authentication**: Enable authentication in production (JWT/NKeys)
4. **TLS**: Add TLS certificates for encrypted communication
5. **Monitoring**: Set up Grafana dashboards for production monitoring

## Learn More

- [NATS Documentation](https://docs.nats.io/)
- [JetStream Guide](https://docs.nats.io/nats-concepts/jetstream)
- [NATS Clustering](https://docs.nats.io/running-a-nats-service/configuration/clustering)

## Support

For issues with the event bus:
1. Check logs: `make logs`
2. Verify health: `make health`
3. Run tests: `make test-events`
4. Clean and restart: `make clean && make start`
