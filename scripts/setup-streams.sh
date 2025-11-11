#!/bin/bash
# Setup JetStream streams for RABBIT game events

set -e

echo "Setting up JetStream streams for RABBIT game..."

# Wait for NATS to be ready
echo "Waiting for NATS to be ready..."
until nc -z localhost 4222; do
  sleep 1
done
echo "NATS is ready!"

# Combat Stream - All combat-related events
echo "Creating COMBAT stream..."
nats stream add COMBAT \
  --subjects "combat.*" \
  --retention limits \
  --max-msgs 10000000 \
  --max-age 7d \
  --storage file \
  --replicas 3 \
  --discard old \
  --max-msg-size 1048576 \
  --no-ack \
  --defaults || echo "COMBAT stream already exists"

# Evolution Stream - Player evolution and progression
echo "Creating EVOLUTION stream..."
nats stream add EVOLUTION \
  --subjects "evolution.*" \
  --retention limits \
  --max-msgs 5000000 \
  --max-age 30d \
  --storage file \
  --replicas 3 \
  --discard old \
  --defaults || echo "EVOLUTION stream already exists"

# Boss Stream - Boss spawns, defeats, and critical events
echo "Creating BOSS stream..."
nats stream add BOSS \
  --subjects "boss.*" \
  --retention limits \
  --max-msgs 1000000 \
  --max-age 30d \
  --storage file \
  --replicas 3 \
  --discard old \
  --defaults || echo "BOSS stream already exists"

# Player Stream - Player actions and state
echo "Creating PLAYER stream..."
nats stream add PLAYER \
  --subjects "player.*" \
  --retention limits \
  --max-msgs 50000000 \
  --max-age 30d \
  --storage file \
  --replicas 3 \
  --discard old \
  --max-msg-size 1048576 \
  --defaults || echo "PLAYER stream already exists"

# World Stream - World events and zone management
echo "Creating WORLD stream..."
nats stream add WORLD \
  --subjects "world.*" \
  --retention limits \
  --max-msgs 1000000 \
  --max-age 7d \
  --storage file \
  --replicas 3 \
  --discard old \
  --defaults || echo "WORLD stream already exists"

# Faction Stream - Faction reputation and wars
echo "Creating FACTION stream..."
nats stream add FACTION \
  --subjects "faction.*" \
  --retention limits \
  --max-msgs 5000000 \
  --max-age 90d \
  --storage file \
  --replicas 3 \
  --discard old \
  --defaults || echo "FACTION stream already exists"

# Trading Stream - Trading and economy events
echo "Creating TRADING stream..."
nats stream add TRADING \
  --subjects "trading.*" \
  --retention limits \
  --max-msgs 10000000 \
  --max-age 90d \
  --storage file \
  --replicas 3 \
  --discard old \
  --defaults || echo "TRADING stream already exists"

# PvP Stream - PvP matches and rankings
echo "Creating PVP stream..."
nats stream add PVP \
  --subjects "pvp.*" \
  --retention limits \
  --max-msgs 5000000 \
  --max-age 90d \
  --storage file \
  --replicas 3 \
  --discard old \
  --defaults || echo "PVP stream already exists"

echo ""
echo "JetStream streams created successfully!"
echo ""
echo "Listing all streams:"
nats stream list
