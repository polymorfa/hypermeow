// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"strings"
	"testing"
)

func TestValidatePollCreation(t *testing.T) {
	name := strings.Repeat("x", 255)
	options := []string{strings.Repeat("🐈", 50), "A", "a", "4", "5", "6", "7", "8", "9", "10", "11", "12"}
	for _, count := range []int{0, 1} {
		if err := ValidatePollCreation(name, options, count); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		name    string
		options []string
		count   int
	}{
		{" ", options, 0}, {name + "x", options, 0}, {"\xff", options, 0}, {name, options[:1], 0},
		{name, append(options, "13"), 0}, {name, []string{"x", " \u200b"}, 0},
		{name, []string{"x", "\x00x "}, 0}, {name, []string{"x", options[0] + "a"}, 0},
		{name, options, -1}, {name, options, 2},
	} {
		if ValidatePollCreation(tc.name, tc.options, tc.count) == nil {
			t.Errorf("invalid poll accepted: %v", tc)
		}
	}
}
