// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package store

import (
	"context"

	"github.com/polymorfa/hypermeow/types"
)

// AssignmentStore is an optional extension of AppStateStore. Assignments can
// reference agents that haven't been synced yet.
type AssignmentStore interface {
	LoadAssignments(context.Context) (map[string]types.DeviceAgent, map[types.JID]Assignment, error)
	SaveAgent(context.Context, types.DeviceAgent, bool) error
	SaveAssignment(ctx context.Context, chat, alternate types.JID, assignment Assignment) error
	ResetAssignments(context.Context) error
}

// Assignment retains the relative order of changes until PN and LID are linked.
// An empty AgentID is a clear, which supersedes any older assignment.
type Assignment struct {
	AgentID string
	Order   int64
}
