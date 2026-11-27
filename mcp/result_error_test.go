package mcp

import (
	"strings"
	"testing"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestInterpretCallToolResult(t *testing.T) {
	cases := []struct {
		name      string
		result    *sdk.CallToolResult
		want      string
		wantError string
	}{
		{
			name: "successful result",
			result: &sdk.CallToolResult{
				Content: []sdk.Content{
					&sdk.TextContent{Text: "successful response"},
				},
			},
			want: "successful response",
		},
		{
			name:   "successful empty result",
			result: &sdk.CallToolResult{},
		},
		{
			name: "authorization denied",
			result: &sdk.CallToolResult{
				IsError: true,
				Content: []sdk.Content{
					&sdk.TextContent{
						Text: "{\"error\":{\"code\":\"authorization_denied\"}}",
					},
				},
			},
			wantError: "authorization_denied",
		},
		{
			name: "authorization contract missing",
			result: &sdk.CallToolResult{
				IsError: true,
				Content: []sdk.Content{
					&sdk.TextContent{
						Text: "authorization_contract_missing",
					},
				},
			},
			wantError: "authorization_contract_missing",
		},
		{
			name: "empty tool failure",
			result: &sdk.CallToolResult{
				IsError: true,
			},
			wantError: "MCP tool reported an execution failure",
		},
		{
			name:      "nil result",
			wantError: "MCP tool returned no result",
		},
		{
			name: "ordinary text is not interpreted as failure",
			result: &sdk.CallToolResult{
				Content: []sdk.Content{
					&sdk.TextContent{Text: "authorization_denied"},
				},
			},
			want: "authorization_denied",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := interpretCallToolResult(tc.result)

			if tc.wantError != "" {
				if err == nil ||
					!strings.Contains(err.Error(), tc.wantError) {
					t.Fatalf("expected error containing %q, got %v",
						tc.wantError, err)
				}
				if got != "" {
					t.Fatal("failed MCP result returned successful content")
				}
				return
			}

			if err != nil {
				t.Fatal(err)
			}

			if got != tc.want {
				t.Fatalf("result=%q want=%q", got, tc.want)
			}
		})
	}
}
