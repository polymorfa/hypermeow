// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"
)

// ValidatePollCreation checks the arguments to Client.BuildPollCreation
// against the Web text poll composer. Zero allows multiple selections and
// one allows a single selection.
func ValidatePollCreation(name string, optionNames []string, selectableOptionCount int) error {
	if len(optionNames) < 2 || len(optionNames) > 12 {
		return errors.New("a poll requires 2 to 12 options")
	}
	if selectableOptionCount != 0 && selectableOptionCount != 1 {
		return errors.New("poll selection count must be zero or one")
	}
	if _, ok := pollText(name, 255); !ok {
		return errors.New("invalid poll name")
	}
	seen := make(map[string]struct{}, len(optionNames))
	for i, option := range optionNames {
		text, ok := pollText(option, 100)
		if !ok {
			return fmt.Errorf("invalid poll option %d", i+1)
		}
		if _, exists := seen[text]; exists {
			return fmt.Errorf("duplicate poll option %d", i+1)
		}
		seen[text] = struct{}{}
	}
	return nil
}

func pollText(s string, maxUnits int) (string, bool) {
	if len(s) > maxUnits*3 || !utf8.ValidString(s) {
		return "", false
	}
	for _, r := range s {
		maxUnits -= utf16.RuneLen(r)
		if maxUnits < 0 {
			return "", false
		}
	}
	s = strings.TrimFunc(s, func(r rune) bool { return r == 0 || r == '\u200b' || unicode.IsSpace(r) })
	return s, s != ""
}
