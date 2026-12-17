//go:build cgo

// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore_test

import (
	"context"
	"testing"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func TestAssignmentPersistence(t *testing.T) {
	_, device := newKyberTestDevice(t)
	db := device.AppState.(store.AssignmentStore)
	ctx := context.Background()
	chat := types.NewJID("peer", types.DefaultUserServer)
	alt := types.NewJID("alias", types.HiddenUserServer)
	agent := types.DeviceAgent{ID: "agent", DeviceID: -1}
	if err := db.SaveAssignment(ctx, chat, alt, store.Assignment{AgentID: agent.ID, Order: 1}); err != nil {
		t.Fatal(err)
	}
	if err := db.SaveAgent(ctx, agent, false); err != nil {
		t.Fatal(err)
	}
	agents, chats, err := db.LoadAssignments(ctx)
	if err != nil || agents[agent.ID] != agent || chats[chat].AgentID != agent.ID || chats[chat].Order != 1 {
		t.Fatal(agents, chats, err)
	}
	if err = db.SaveAssignment(ctx, alt, chat, store.Assignment{Order: 2}); err != nil {
		t.Fatal(err)
	}
	if err = db.SaveAgent(ctx, agent, true); err != nil {
		t.Fatal(err)
	}
	agents, chats, err = db.LoadAssignments(ctx)
	if err != nil || len(chats)+len(agents) != 0 {
		t.Fatal(agents, chats, err)
	}
}
