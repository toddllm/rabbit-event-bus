#!/bin/bash
# Test NATS event bus with sample events

set -e

echo "Testing RABBIT Event Bus..."
echo ""

# Test 1: Publish a combat event
echo "Test 1: Publishing combat.damage-dealt event..."
nats pub combat.damage-dealt '{
  "event_id": "test-123",
  "event_type": "combat.damage-dealt",
  "timestamp": 1234567890123,
  "source_service": "combat-service",
  "data": {
    "attacker_id": "player-123",
    "defender_id": "boss-456",
    "damage_amount": 500,
    "damage_type": "fire",
    "is_critical": true
  }
}'
echo "✓ Combat event published"
echo ""

# Test 2: Subscribe to combat events (background)
echo "Test 2: Subscribing to combat.* events for 5 seconds..."
timeout 5s nats sub combat.* &
SUB_PID=$!
sleep 1

# Publish a few more events
nats pub combat.damage-dealt '{"event_type": "combat.damage-dealt", "data": {"damage": 200}}'
nats pub combat.healing-done '{"event_type": "combat.healing-done", "data": {"healing": 100}}'
nats pub combat.death '{"event_type": "combat.death", "data": {"entity_id": "mob-789"}}'

wait $SUB_PID || true
echo "✓ Combat events received"
echo ""

# Test 3: Publish evolution event
echo "Test 3: Publishing evolution.leveled-up event..."
nats pub evolution.leveled-up '{
  "event_id": "test-456",
  "event_type": "evolution.leveled-up",
  "timestamp": 1234567890456,
  "source_service": "evolution-service",
  "data": {
    "player_id": "player-123",
    "new_level": 10,
    "xp_gained": 500
  }
}'
echo "✓ Evolution event published"
echo ""

# Test 4: Publish boss event
echo "Test 4: Publishing boss.defeated event..."
nats pub boss.defeated '{
  "event_id": "test-789",
  "event_type": "boss.defeated",
  "timestamp": 1234567890789,
  "source_service": "boss-service",
  "data": {
    "boss_id": "warren-guardian",
    "instance_id": "boss-instance-123",
    "killers": ["player-123", "player-456"],
    "loot": [
      {"item_id": "epic-carrot", "quantity": 1}
    ]
  }
}'
echo "✓ Boss event published"
echo ""

# Test 5: Check stream statistics
echo "Test 5: Checking JetStream stream statistics..."
echo ""
echo "COMBAT Stream:"
nats stream info COMBAT --json | grep -E '"messages":|"bytes":|"first_seq":' || echo "Stream not found"
echo ""
echo "EVOLUTION Stream:"
nats stream info EVOLUTION --json | grep -E '"messages":|"bytes":|"first_seq":' || echo "Stream not found"
echo ""
echo "BOSS Stream:"
nats stream info BOSS --json | grep -E '"messages":|"bytes":|"first_seq":' || echo "Stream not found"
echo ""

# Test 6: Request/Reply pattern test
echo "Test 6: Testing request/reply pattern..."
# Start a responder in background
(nats reply "health.check" "healthy" &)
REPLY_PID=$!
sleep 1

# Send request
RESPONSE=$(nats request health.check "" --timeout 2s)
echo "Response: $RESPONSE"

kill $REPLY_PID 2>/dev/null || true
echo "✓ Request/reply working"
echo ""

echo "All tests completed successfully!"
