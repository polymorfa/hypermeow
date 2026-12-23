// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package binary

import (
	"encoding/hex"
	"strings"
	"testing"
)

func TestNodeStringRedactsUsernameKey(t *testing.T) {
	const pin = "9Z8Y7X"
	for name, content := range map[string]any{
		"query":           []byte(`{"variables":{"pin":"9Z8Y7X"}}`),
		"response":        []byte(`{"data":{"xwa2_username_get":{"username_info":{"username":"someone","pin": "9Z8Y7X","state":"ACTIVE"}}}}`),
		"multiline":       []byte("{\n  \"pin\" : \"9Z8Y7X\"\n}"),
		"truncated":       []byte(`{"pin":"9Z8Y7X`),
		"not a string":    []byte(`{"pin":9Z8Y7X}`),
		"unprintable":     []byte("{\"pin\":\"9Z8Y7X\",\"name\":\"\x00\xff\"}"),
		"string content":  `{"pin":"9Z8Y7X"}`,
		"twice":           []byte(`[{"pin":"9Z8Y7X"},{"pin":"9Z8Y7X"}]`),
		"escaped content": []byte(`{"pin":"\"9Z8Y7X"}`),
	} {
		t.Run(name, func(t *testing.T) {
			logged := (Node{Tag: "iq", Content: []Node{{Tag: "result", Content: content}}}).String()
			if strings.Contains(logged, pin) || strings.Contains(logged, hex.EncodeToString([]byte(pin))) {
				t.Fatalf("username key was not redacted: %s", logged)
			}
		})
	}
	content := []byte(`{"username":"someone","pin":null,"state":"ACTIVE"}`)
	logged := (Node{Tag: "update", Content: content}).String()
	if !strings.Contains(logged, "someone") || !strings.Contains(logged, "ACTIVE") {
		t.Fatalf("other fields were redacted: %s", logged)
	}
	if string(content) != `{"username":"someone","pin":null,"state":"ACTIVE"}` {
		t.Fatalf("logging changed the content: %s", content)
	}
}
