package realtime

import "context"

// Event represents a domain event broadcast to connected clients.
type Event struct {
	Type    string
	Payload any
}

// EventBus abstracts pub/sub event fan-out between the game engine and WebSocket gateways.
// MVP implementation: In-Memory WS Hub (M2). Production implementation: Redis Pub/Sub + Streams.
type EventBus interface {
	Broadcast(ctx context.Context, evt Event) error
	SendToUser(ctx context.Context, userID string, evt Event) error
}
