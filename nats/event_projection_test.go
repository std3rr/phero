package nats

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/henomis/phero/v2/agent"
	natsio "github.com/nats-io/nats.go/micro"
)

func TestDefaultProjectorExcludesPrivateEvents(t *testing.T) {
	ctx := context.Background()

	for _, event := range []agent.Event{
		{
			Type:     agent.EventToolCall,
			ToolArgs: "SECRET_ARGUMENT",
		},
		{
			Type:       agent.EventToolResult,
			ToolResult: "SECRET_RESULT",
		},
		{
			Type:               agent.EventApplication,
			ApplicationSchema:  "private.v1",
			ApplicationPayload: json.RawMessage(`{"secret":true}`),
		},
		{
			Type: agent.EventDone,
		},
	} {
		got, err := DefaultEventProjector(ctx, event)
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != 0 {
			t.Fatal("private event was projected")
		}
	}
}

func TestProjectedApplicationEventWire(t *testing.T) {
	raw, err := encodeProjectedEvent(ProjectedEvent{
		Event:             "application",
		ApplicationSchema: "example.annotation.v1",
		Payload:           json.RawMessage(`{"value":"example"}`),
	})
	if err != nil {
		t.Fatal(err)
	}

	var got struct {
		Type string `json:"type"`
		Data struct {
			Schema string `json:"schema"`
			ProjectedEvent
		} `json:"data"`
	}

	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatal(err)
	}

	if got.Type != "agent_event" ||
		got.Data.Schema != "agent-event.v1" ||
		got.Data.Event != "application" ||
		got.Data.ApplicationSchema != "example.annotation.v1" ||
		string(got.Data.Payload) != `{"value":"example"}` {
		t.Fatalf("unexpected wire event: %s", raw)
	}
}

func TestProjectedEventValidation(t *testing.T) {
	for _, event := range []ProjectedEvent{
		{Event: "unknown"},
		{Event: "text_delta"},
		{Event: "tool_call", ToolName: "example"},
		{
			Event:   "application",
			Payload: json.RawMessage(`{}`),
		},
		{
			Event:             "application",
			ApplicationSchema: "example.v1",
			Payload:           json.RawMessage(`invalid`),
		},
	} {
		if _, err := encodeProjectedEvent(event); err == nil {
			t.Fatalf("accepted invalid event type %q", event.Event)
		}
	}
}

func TestEventProjectorThroughNAPSerializer(t *testing.T) {
	s, ctx := newTestServer(t, time.Second)
	s.handler = &testStreamingHandler{}

	WithEventStreaming(true)(s.cfg)

	WithEventProjector(func(
		ctx context.Context,
		event agent.Event,
	) ([]ProjectedEvent, error) {
		if event.Type == agent.EventToolResult {
			return []ProjectedEvent{{
				Event:             "application",
				ApplicationSchema: "example.activity.v1",
				Payload:           json.RawMessage(`{"status":"completed"}`),
			}}, nil
		}

		return DefaultEventProjector(ctx, event)
	})(s.cfg)

	req := &fakeRequest{
		data: []byte(`{"prompt":"hello"}`),
		headers: natsio.Headers{
			"Phero-Response-Mode": []string{"events"},
		},
	}

	s.processPrompt(ctx, req)

	if req.errCode != "" {
		t.Fatalf("request failed: %s", req.errCode)
	}

	var applicationCount, responseCount, terminators int

	for _, raw := range req.responses {
		if len(raw) == 0 {
			terminators++
			continue
		}

		if bytes.Contains(raw, []byte("private tool output")) {
			t.Fatal("private tool output leaked")
		}

		var chunk struct {
			Type string          `json:"type"`
			Data json.RawMessage `json:"data"`
		}

		if err := json.Unmarshal(raw, &chunk); err != nil {
			t.Fatal(err)
		}

		switch chunk.Type {
		case "agent_event":
			var event ProjectedEvent
			if err := json.Unmarshal(chunk.Data, &event); err != nil {
				t.Fatal(err)
			}
			if event.Event == "application" {
				applicationCount++
				if event.ApplicationSchema != "example.activity.v1" ||
					string(event.Payload) != `{"status":"completed"}` {
					t.Fatal("unexpected application event")
				}
			}
		case "response":
			responseCount++
			var final string
			if err := json.Unmarshal(chunk.Data, &final); err != nil {
				t.Fatal(err)
			}
			if final != "hello world" {
				t.Fatal("canonical response changed")
			}
		}
	}

	if applicationCount != 1 || responseCount != 1 || terminators != 1 {
		t.Fatalf(
			"application=%d response=%d terminators=%d",
			applicationCount, responseCount, terminators,
		)
	}
}
