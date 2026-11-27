package nats

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/henomis/phero/v2/agent"
	natsio "github.com/nats-io/nats.go/micro"
)

func TestProjectedEventFieldIsolation(t *testing.T) {
	cases := []ProjectedEvent{
		{
			Event:  "text_delta",
			Delta:  "hello",
			Result: "PRIVATE",
		},
		{
			Event:     "reasoning_delta",
			Delta:     "summary",
			Arguments: "PRIVATE",
		},
		{
			Event:      "tool_call",
			ToolCallID: "call-1",
			ToolName:   "example",
			Result:     "PRIVATE",
		},
		{
			Event:      "tool_call",
			ToolCallID: "call-1",
			ToolName:   "example",
			Error:      true,
		},
		{
			Event:      "tool_result",
			ToolCallID: "call-1",
			ToolName:   "example",
			Arguments:  "PRIVATE",
		},
		{
			Event:             "application",
			ApplicationSchema: "example.v1",
			Payload:           json.RawMessage(`{}`),
			Result:            "PRIVATE",
		},
		{
			Event:             "application",
			ApplicationSchema: "example.v1",
			Payload:           json.RawMessage(`null`),
		},
		{
			Event:             "application",
			ApplicationSchema: "example.v1",
			Payload:           json.RawMessage(`[]`),
		},
		{
			Event:      "tool_call",
			ToolCallID: "call-1",
			ToolName:   "example",
			Arguments:  "not JSON",
		},
		{
			Event:     "text_delta",
			Delta:     "hello",
			Iteration: -1,
		},
	}

	for i, event := range cases {
		if _, err := encodeProjectedEvent(event); err == nil {
			t.Fatalf("case %d: accepted invalid fields", i)
		}
	}
}

func TestProjectedEventValidToolLifecycle(t *testing.T) {
	for _, event := range []ProjectedEvent{
		{
			Event:      "tool_call",
			ToolCallID: "call-1",
			ToolName:   "example",
			Arguments:  `{"name":"approved"}`,
			Iteration:  1,
		},
		{
			Event:      "tool_result",
			ToolCallID: "call-1",
			ToolName:   "example",
			Iteration:  1,
			Error:      true,
		},
	} {
		raw, err := encodeProjectedEvent(event)
		if err != nil {
			t.Fatal(err)
		}

		var chunk struct {
			Type string         `json:"type"`
			Data ProjectedEvent `json:"data"`
		}

		if err := json.Unmarshal(raw, &chunk); err != nil {
			t.Fatal(err)
		}

		if chunk.Type != "agent_event" ||
			chunk.Data.Event != event.Event ||
			chunk.Data.ToolCallID != event.ToolCallID ||
			chunk.Data.ToolName != event.ToolName ||
			chunk.Data.Arguments != event.Arguments ||
			chunk.Data.Error != event.Error ||
			chunk.Data.Iteration != event.Iteration {
			t.Fatal("tool lifecycle changed during serialization")
		}
	}
}

func TestCustomProjectorRequiresOptIn(t *testing.T) {
	for _, tc := range []struct {
		name           string
		serverEnabled  bool
		requestEnabled bool
	}{
		{"server disabled", false, true},
		{"request disabled", true, false},
		{"both disabled", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestServer(t, time.Second)
			s.handler = &testStreamingHandler{}

			called := false

			WithEventStreaming(tc.serverEnabled)(s.cfg)
			WithEventProjector(func(
				context.Context,
				agent.Event,
			) ([]ProjectedEvent, error) {
				called = true
				return nil, nil
			})(s.cfg)

			req := &fakeRequest{
				data: []byte(`{"prompt":"hello"}`),
			}

			if tc.requestEnabled {
				req.headers = natsio.Headers{
					"Phero-Response-Mode": []string{"events"},
				}
			}

			s.processPrompt(ctx, req)

			if called {
				t.Fatal("projector called without both opt-ins")
			}
			if req.errCode != "" {
				t.Fatal("legacy request failed")
			}
		})
	}
}

func TestCustomProjectorFailureDoesNotSucceed(t *testing.T) {
	cases := []struct {
		name      string
		projector EventProjector
	}{
		{
			name: "projector error",
			projector: func(
				context.Context,
				agent.Event,
			) ([]ProjectedEvent, error) {
				return nil, errors.New("PRIVATE_ERROR_DETAIL")
			},
		},
		{
			name: "excessive fanout",
			projector: func(
				context.Context,
				agent.Event,
			) ([]ProjectedEvent, error) {
				return make([]ProjectedEvent,
					maxProjectedEventsPerEvent+1), nil
			},
		},
		{
			name: "invalid fields",
			projector: func(
				context.Context,
				agent.Event,
			) ([]ProjectedEvent, error) {
				return []ProjectedEvent{{
					Event:  "text_delta",
					Delta:  "hello",
					Result: "PRIVATE_RESULT",
				}}, nil
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, ctx := newTestServer(t, time.Second)
			s.handler = &testStreamingHandler{}

			WithEventStreaming(true)(s.cfg)
			WithEventProjector(tc.projector)(s.cfg)

			req := &fakeRequest{
				data: []byte(`{"prompt":"hello"}`),
				headers: natsio.Headers{
					"Phero-Response-Mode": []string{"events"},
				},
			}

			s.processPrompt(ctx, req)

			if req.errCode == "" {
				t.Fatal("expected service error")
			}

			terminators := 0

			for _, raw := range req.responses {
				if len(raw) == 0 {
					terminators++
					continue
				}

				if bytes.Contains(raw, []byte("PRIVATE_")) {
					t.Fatal("private information leaked")
				}

				var chunk struct {
					Type string `json:"type"`
				}

				if json.Unmarshal(raw, &chunk) == nil &&
					chunk.Type == "response" {
					t.Fatal("failed projection reported success")
				}
			}

			if terminators != 1 {
				t.Fatalf("terminators=%d", terminators)
			}
		})
	}
}

func TestCustomProjectorCancellationStopsDelivery(t *testing.T) {
	s, baseCtx := newTestServer(t, time.Second)
	ctx, cancel := context.WithCancel(baseCtx)
	defer cancel()

	s.handler = &testStreamingHandler{}

	WithEventStreaming(true)(s.cfg)

	WithEventProjector(func(
		context.Context,
		agent.Event,
	) ([]ProjectedEvent, error) {
		cancel()

		return []ProjectedEvent{{
			Event: "text_delta",
			Delta: "MUST_NOT_BE_DELIVERED",
		}}, nil
	})(s.cfg)

	req := &fakeRequest{
		data: []byte(`{"prompt":"hello"}`),
		headers: natsio.Headers{
			"Phero-Response-Mode": []string{"events"},
		},
	}

	s.processPrompt(ctx, req)

	if req.errCode == "" {
		t.Fatal("expected cancellation error")
	}

	terminators := 0

	for _, raw := range req.responses {
		if len(raw) == 0 {
			terminators++
			continue
		}

		if bytes.Contains(raw, []byte("MUST_NOT_BE_DELIVERED")) {
			t.Fatal("projected event delivered after cancellation")
		}

		var chunk struct {
			Type string `json:"type"`
		}

		if json.Unmarshal(raw, &chunk) == nil &&
			chunk.Type == "response" {
			t.Fatal("cancelled run reported success")
		}
	}

	if terminators != 1 {
		t.Fatalf("terminators=%d", terminators)
	}
}
