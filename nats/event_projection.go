package nats

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/henomis/phero/v2/agent"
)

// maxProjectedEventsPerEvent bounds amplification by custom projectors.
const maxProjectedEventsPerEvent = 16

// ProjectedEvent is the application-approved wire representation of a
// non-terminal execution event. Constructing an event does not authorize
// the underlying tool invocation or data access.
type ProjectedEvent struct {
	Event             string          `json:"event"`
	Delta             string          `json:"delta,omitempty"`
	ToolCallID        string          `json:"tool_call_id,omitempty"`
	ToolName          string          `json:"tool_name,omitempty"`
	Arguments         string          `json:"arguments,omitempty"`
	Result            string          `json:"result,omitempty"`
	Error             bool            `json:"error,omitempty"`
	Iteration         int             `json:"iteration,omitempty"`
	ApplicationSchema string          `json:"application_schema,omitempty"`
	Payload           json.RawMessage `json:"payload,omitempty"`
}

// EventProjector determines which execution information may cross the
// NAP response boundary. Returning no events suppresses the input event.
//
// Implementations must enforce application-specific disclosure policies.
// They must be safe for concurrent requests and must respect cancellation.
type EventProjector func(
	context.Context,
	agent.Event,
) ([]ProjectedEvent, error)

// DefaultEventProjector preserves Phero's existing text/reasoning
// projection. It never exports tool or application events.
//
// Applications may compose their own projector with this function.
func DefaultEventProjector(
	ctx context.Context,
	event agent.Event,
) ([]ProjectedEvent, error) {
	return defaultEventProjector(ctx, event)
}

func defaultEventProjector(
	_ context.Context,
	event agent.Event,
) ([]ProjectedEvent, error) {
	projected := ProjectedEvent{
		Iteration: event.Iteration,
	}

	switch event.Type {
	case agent.EventTextDelta:
		projected.Event = "text_delta"
		projected.Delta = event.TextDelta
	case agent.EventReasoningDelta:
		projected.Event = "reasoning_delta"
		projected.Delta = event.ReasoningDelta
	default:
		return nil, nil
	}

	if projected.Delta == "" {
		return nil, nil
	}

	return []ProjectedEvent{projected}, nil
}

func encodeProjectedEvent(event ProjectedEvent) ([]byte, error) {
	if event.Iteration < 0 {
		return nil, errors.New("invalid event iteration")
	}

	hasToolFields := event.ToolCallID != "" ||
		event.ToolName != "" ||
		event.Arguments != "" ||
		event.Result != "" ||
		event.Error

	hasApplicationFields := event.ApplicationSchema != "" ||
		len(event.Payload) != 0

	switch event.Event {
	case "text_delta", "reasoning_delta":
		if event.Delta == "" {
			return nil, errors.New("empty delta")
		}
		if hasToolFields || hasApplicationFields {
			return nil, errors.New("unexpected delta event fields")
		}

	case "tool_call", "tool_result":
		if strings.TrimSpace(event.ToolCallID) == "" ||
			strings.TrimSpace(event.ToolName) == "" {
			return nil, errors.New("missing tool identity")
		}
		if event.Delta != "" || hasApplicationFields {
			return nil, errors.New("unexpected tool event fields")
		}
		if event.Event == "tool_call" {
			if event.Result != "" || event.Error {
				return nil, errors.New("unexpected tool call fields")
			}
			if event.Arguments != "" {
				args := bytes.TrimSpace([]byte(event.Arguments))
				if len(args) == 0 || args[0] != '{' ||
					!json.Valid(args) {
					return nil, errors.New("invalid tool arguments")
				}
			}
		}
		if event.Event == "tool_result" &&
			event.Arguments != "" {
			return nil, errors.New("unexpected tool result arguments")
		}

	case "application":
		if event.Delta != "" || hasToolFields {
			return nil, errors.New("unexpected application event fields")
		}
		if strings.TrimSpace(event.ApplicationSchema) == "" {
			return nil, errors.New("missing application schema")
		}
		payload := bytes.TrimSpace(event.Payload)
		if len(payload) == 0 || payload[0] != '{' ||
			!json.Valid(payload) {
			return nil, errors.New("invalid application payload")
		}
	default:
		return nil, errors.New("unsupported projected event")
	}

	data, err := json.Marshal(struct {
		Schema string `json:"schema"`
		ProjectedEvent
	}{
		Schema:         "agent-event.v1",
		ProjectedEvent: event,
	})
	if err != nil {
		return nil, err
	}

	return json.Marshal(struct {
		Type string          `json:"type"`
		Data json.RawMessage `json:"data"`
	}{
		Type: "agent_event",
		Data: data,
	})
}
