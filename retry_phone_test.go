// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"testing"

	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type phoneRequestLog struct {
	waLog.Logger
	warnings int
}

func (log *phoneRequestLog) Warnf(string, ...any) { log.warnings++ }

func TestImmediatePhoneRequestSettings(t *testing.T) {
	for _, tc := range []struct {
		name      string
		enabled   bool
		messenger *MessengerConfig
		want      int
	}{
		{"disabled", false, nil, 0}, {"messenger", true, &MessengerConfig{}, 0}, {"enabled", true, nil, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// An unpaired client reports a warning on each attempted peer send.
			log := &phoneRequestLog{Logger: waLog.Noop}
			cli := &Client{Log: log, AutomaticMessageRerequestFromPhone: tc.enabled, MessengerConfig: tc.messenger}
			cli.immediateRequestMessageFromPhone(t.Context(), &types.MessageInfo{ID: "missing"})
			if log.warnings != tc.want {
				t.Errorf("got %d attempts, want %d", log.warnings, tc.want)
			}
		})
	}
}
