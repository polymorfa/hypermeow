// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package types

// DeviceAgent is a WhatsApp Business agent. DeviceID is -1 when unknown.
type DeviceAgent struct {
	ID       string
	Name     string
	DeviceID int32
	Deleted  bool
	IsMe     bool
}
