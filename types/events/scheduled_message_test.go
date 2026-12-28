// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package events

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"testing"
)

func TestScheduledMessagePostUnmarshal(t *testing.T) {
	var okEvt ScheduledMessagePost
	if err := json.Unmarshal([]byte(`{"rkid":"rk-1","status":"SUCCESS"}`), &okEvt); err != nil {
		t.Fatalf("unmarshal success post failed: %v", err)
	}
	if okEvt.RevealKeyID != "rk-1" || !okEvt.IsSuccess() {
		t.Fatalf("unexpected post event: %+v", okEvt)
	}

	var failEvt ScheduledMessagePost
	if err := json.Unmarshal([]byte(`{"rkid":"rk-2","status":"EXPIRED"}`), &failEvt); err != nil {
		t.Fatalf("unmarshal failure post failed: %v", err)
	}
	if failEvt.RevealKeyID != "rk-2" || failEvt.IsSuccess() || failEvt.Status != "EXPIRED" {
		t.Fatalf("unexpected failure post event: %+v", failEvt)
	}

	for _, bad := range []string{
		`{}`,
		`{"rkid":"","status":"SUCCESS"}`,
		`{"rkid":"rk-1","status":""}`,
		`{"rkid":"rk-1"}`,
		`{"status":"SUCCESS"}`,
	} {
		var evt ScheduledMessagePost
		if err := json.Unmarshal([]byte(bad), &evt); err == nil {
			t.Fatalf("expected error for malformed post %s", bad)
		}
	}
}

func TestScheduledMessageRevealUnmarshal(t *testing.T) {
	rawKey := make([]byte, 32)
	for i := range rawKey {
		rawKey[i] = byte(0xf0 ^ i) // produces + and / in standard base64, - and _ in URL-safe base64
	}
	urlSafeNoPad := base64.RawURLEncoding.EncodeToString(rawKey)
	urlSafePad := base64.URLEncoding.EncodeToString(rawKey)
	stdPad := base64.StdEncoding.EncodeToString(rawKey)

	for _, tc := range []struct {
		name string
		body string
		want int64
	}{
		{"url-safe unpadded quoted st", `{"chat_jid":"100000000000002@lid","rk":"` + urlSafeNoPad + `","rkid":"rk-1","st":"1900000000"}`, 1900000000},
		{"url-safe padded numeric st", `{"chat_jid":"120363000000000001@g.us","rk":"` + urlSafePad + `","rkid":"rk-2","st":1900000001}`, 1900000001},
		{"standard padded missing st and chat", `{"rk":"` + stdPad + `","rkid":"rk-3"}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var evt ScheduledMessageReveal
			if err := json.Unmarshal([]byte(tc.body), &evt); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			if !bytes.Equal(evt.RevealKey, rawKey) {
				t.Fatalf("reveal key mismatch: got %x, want %x", evt.RevealKey, rawKey)
			}
			if tc.want == 0 {
				if !evt.ScheduledAt.IsZero() {
					t.Fatalf("expected zero ScheduledAt, got %v", evt.ScheduledAt)
				}
			} else if evt.ScheduledAt.Unix() != tc.want {
				t.Fatalf("ScheduledAt = %d, want %d", evt.ScheduledAt.Unix(), tc.want)
			}
		})
	}

	shortKey := base64.RawURLEncoding.EncodeToString(make([]byte, 16))
	for _, bad := range []string{
		`{"rk":"` + urlSafeNoPad + `"}`,
		`{"rkid":"rk-1"}`,
		`{"rkid":"rk-1","rk":"` + shortKey + `"}`,
		`{"rkid":"rk-1","rk":"!!!not-base64!!!"}`,
		`{"rkid":"rk-1","rk":"` + urlSafeNoPad + `","chat_jid":"not-a-jid"}`,
		`{"rkid":"rk-1","rk":"` + urlSafeNoPad + `","st":-1}`,
		`{"rkid":"rk-1","rk":"` + urlSafeNoPad + `","st":"abc"}`,
	} {
		var evt ScheduledMessageReveal
		if err := json.Unmarshal([]byte(bad), &evt); err == nil {
			t.Fatalf("expected error for malformed reveal %s", bad)
		}
	}
}
