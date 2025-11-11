package main

import (
	"encoding/json"
	"fmt"
	"log"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
)

// Event represents a game event
type Event struct {
	EventID       string                 `json:"event_id"`
	EventType     string                 `json:"event_type"`
	Timestamp     int64                  `json:"timestamp"`
	SourceService string                 `json:"source_service"`
	Data          map[string]interface{} `json:"data"`
	Metadata      map[string]interface{} `json:"metadata"`
}

// EventBus wraps NATS connection
type EventBus struct {
	conn *nats.Conn
}

// NewEventBus creates a new event bus connection
func NewEventBus(url string) (*EventBus, error) {
	nc, err := nats.Connect(url,
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2*time.Second),
		nats.DisconnectErrHandler(func(nc *nats.Conn, err error) {
			if err != nil {
				log.Printf("NATS disconnected: %v", err)
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			log.Printf("NATS reconnected to %s", nc.ConnectedUrl())
		}),
	)
	if err != nil {
		return nil, err
	}

	return &EventBus{conn: nc}, nil
}

// Publish publishes an event to a topic
func (eb *EventBus) Publish(topic string, sourceService string, data map[string]interface{}) error {
	event := Event{
		EventID:       uuid.New().String(),
		EventType:     topic,
		Timestamp:     time.Now().UnixMilli(),
		SourceService: sourceService,
		Data:          data,
		Metadata: map[string]interface{}{
			"game_version": "0.1.0",
			"region":       "us-west-1",
		},
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return fmt.Errorf("failed to marshal event: %w", err)
	}

	if err := eb.conn.Publish(topic, payload); err != nil {
		return fmt.Errorf("failed to publish event: %w", err)
	}

	log.Printf("Published event: %s", topic)
	return nil
}

// Subscribe subscribes to a topic with a handler
func (eb *EventBus) Subscribe(topic string, handler func(*Event)) error {
	_, err := eb.conn.Subscribe(topic, func(msg *nats.Msg) {
		var event Event
		if err := json.Unmarshal(msg.Data, &event); err != nil {
			log.Printf("Failed to unmarshal event: %v", err)
			return
		}

		handler(&event)
	})

	if err != nil {
		return fmt.Errorf("failed to subscribe to %s: %w", topic, err)
	}

	log.Printf("Subscribed to: %s", topic)
	return nil
}

// QueueSubscribe subscribes with a queue group for load balancing
func (eb *EventBus) QueueSubscribe(topic, queueGroup string, handler func(*Event)) error {
	_, err := eb.conn.QueueSubscribe(topic, queueGroup, func(msg *nats.Msg) {
		var event Event
		if err := json.Unmarshal(msg.Data, &event); err != nil {
			log.Printf("Failed to unmarshal event: %v", err)
			return
		}

		handler(&event)
	})

	if err != nil {
		return fmt.Errorf("failed to queue subscribe to %s: %w", topic, err)
	}

	log.Printf("Queue subscribed to: %s (queue: %s)", topic, queueGroup)
	return nil
}

// Request sends a request and waits for a reply
func (eb *EventBus) Request(topic string, data map[string]interface{}, timeout time.Duration) (*Event, error) {
	event := Event{
		EventID:       uuid.New().String(),
		EventType:     topic,
		Timestamp:     time.Now().UnixMilli(),
		SourceService: "request-client",
		Data:          data,
	}

	payload, err := json.Marshal(event)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	msg, err := eb.conn.Request(topic, payload, timeout)
	if err != nil {
		return nil, fmt.Errorf("request failed: %w", err)
	}

	var response Event
	if err := json.Unmarshal(msg.Data, &response); err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %w", err)
	}

	return &response, nil
}

// Close closes the connection
func (eb *EventBus) Close() {
	if eb.conn != nil {
		eb.conn.Close()
	}
}

func main() {
	// Connect to NATS
	eb, err := NewEventBus("nats://localhost:4222")
	if err != nil {
		log.Fatal(err)
	}
	defer eb.Close()

	// Subscribe to combat events
	err = eb.Subscribe("combat.*", func(event *Event) {
		log.Printf("Received combat event: %s - %+v", event.EventType, event.Data)
	})
	if err != nil {
		log.Fatal(err)
	}

	// Subscribe to boss events with queue group (load balanced)
	err = eb.QueueSubscribe("boss.*", "boss-processors", func(event *Event) {
		log.Printf("Processing boss event: %s - %+v", event.EventType, event.Data)
	})
	if err != nil {
		log.Fatal(err)
	}

	// Publish some test events
	err = eb.Publish("combat.damage-dealt", "combat-service", map[string]interface{}{
		"attacker_id":   "player-123",
		"defender_id":   "boss-456",
		"damage_amount": 500,
		"is_critical":   true,
	})
	if err != nil {
		log.Printf("Failed to publish: %v", err)
	}

	err = eb.Publish("boss.defeated", "boss-service", map[string]interface{}{
		"boss_id":     "warren-guardian",
		"instance_id": "boss-123",
		"killers":     []string{"player-123", "player-456"},
	})
	if err != nil {
		log.Printf("Failed to publish: %v", err)
	}

	// Make a request/reply call
	response, err := eb.Request("health.check", map[string]interface{}{
		"service": "combat-service",
	}, 5*time.Second)
	if err != nil {
		log.Printf("Request failed: %v", err)
	} else {
		log.Printf("Health check response: %+v", response.Data)
	}

	// Keep running
	log.Println("Event bus client running. Press Ctrl+C to exit.")
	select {}
}
