// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/keys"
)

func newLoginTestClient(t *testing.T) *Client {
	t.Helper()
	lid := types.NewJID("123456789", types.HiddenUserServer)
	device := &store.Device{
		NoiseKey:       keys.NewKeyPair(),
		IdentityKey:    keys.NewKeyPair(),
		RegistrationID: 1,
		ID:             &lid,
		LID:            lid,
	}
	device.SignedPreKey = device.IdentityKey.CreateSignedPreKey(1)
	noop := &store.NoopStore{}
	device.SetAllStores(noop)
	device.LIDs = noop
	device.Container = noop
	device.Initialized = true

	cli := NewClient(device, nil)
	cli.DisablePostConnectPassiveIQ = true
	return cli
}

func TestConnectSuccessPopulatesEventFields(t *testing.T) {
	cli := newLoginTestClient(t)
	gotCh := make(chan *events.Connected, 1)
	cli.AddEventHandler(func(evt any) {
		if c, ok := evt.(*events.Connected); ok {
			gotCh <- c
		}
	})

	cli.handleConnectSuccess(context.Background(), &waBinary.Node{
		Tag: "success",
		Attrs: waBinary.Attrs{
			"t":             "1700000000",
			"lid":           cli.Store.LID,
			"location":      "eag",
			"display_name":  "Test User",
			"props":         "2",
			"abprops":       "123",
			"group_abprops": "456",
			"shard_count":   "8",
			"creation":      "1600000000",
			"iso":           "US",
			"cc":            "1",
			"mc_ep_version": "7",
		},
	})

	select {
	case got := <-gotCh:
		if got.Timestamp.Unix() != 1700000000 {
			t.Fatalf("unexpected Timestamp: %v", got.Timestamp)
		}
		if got.Location != "eag" || got.DisplayName != "Test User" {
			t.Fatalf("unexpected location/display_name: %+v", got)
		}
		if got.Props != 2 || got.ABProps != 123 || got.GroupABProps != 456 || got.ShardCount != 8 {
			t.Fatalf("unexpected prop/shard fields: %+v", got)
		}
		if got.Creation.Unix() != 1600000000 {
			t.Fatalf("unexpected Creation: %v", got.Creation)
		}
		if got.ISO != "US" || got.CC != "1" || got.MCEPVersion != 7 {
			t.Fatalf("unexpected iso/cc/mc_ep_version: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Connected event was not dispatched")
	}
}

func TestConnectSuccessIgnoresMalformedOptionalAttrs(t *testing.T) {
	cli := newLoginTestClient(t)
	gotCh := make(chan *events.Connected, 1)
	cli.AddEventHandler(func(evt any) {
		if c, ok := evt.(*events.Connected); ok {
			gotCh <- c
		}
	})

	cli.handleConnectSuccess(context.Background(), &waBinary.Node{
		Tag: "success",
		Attrs: waBinary.Attrs{
			"t":             "-5",
			"props":         "not-an-int",
			"abprops":       "-1",
			"group_abprops": "-2",
			"shard_count":   "70000",
			"creation":      "bad",
			"mc_ep_version": "-9",
		},
	})

	select {
	case got := <-gotCh:
		if !got.Timestamp.IsZero() || !got.Creation.IsZero() {
			t.Fatalf("malformed timestamps produced non-zero times: %+v", got)
		}
		if got.Props != 0 || got.ABProps != 0 || got.GroupABProps != 0 || got.ShardCount != 0 || got.MCEPVersion != 0 {
			t.Fatalf("malformed ints produced non-zero values: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Connected event was not dispatched")
	}
}

func TestConnectFailureLoggedOutPopulatesFields(t *testing.T) {
	cli := newLoginTestClient(t)
	gotCh := make(chan *events.LoggedOut, 1)
	cli.AddEventHandler(func(evt any) {
		if lo, ok := evt.(*events.LoggedOut); ok {
			gotCh <- lo
		}
	})

	cli.handleConnectFailure(context.Background(), &waBinary.Node{
		Tag: "failure",
		Attrs: waBinary.Attrs{
			"reason":                                   "403",
			"location":                                 "atn",
			"logout_message_header":                    "Account locked",
			"logout_message_subtext":                   "Verify your SIM",
			"logout_message_locale":                    "en_US",
			"logout_icon":                              "sim_binding",
			"logout_main_button_text":                  "Learn more",
			"logout_main_button_url":                   "https://example.test/main",
			"logout_secondary_button_text":             "Help",
			"logout_secondary_button_url":              "https://example.test/help",
			"logout_secondary_button_ch_entrypoint_id": "ep-42",
			"violation_reason":                         "spam",
			"appeal_token":                             "tok-123",
			"age_collection":                           "retry_allowed",
			"reg_info":                                 "should_keep_reg_info",
			"scope":                                    "youth",
			"is_eu":                                    "true",
		},
	})

	select {
	case got := <-gotCh:
		if !got.OnConnect || got.Reason != events.ConnectFailureMainDeviceGone {
			t.Fatalf("unexpected LoggedOut reason: %+v", got)
		}
		if got.Location != "atn" || got.LogoutMessageHeader != "Account locked" || got.LogoutMessageSubtext != "Verify your SIM" || got.LogoutMessageLocale != "en_US" {
			t.Fatalf("unexpected logout message fields: %+v", got)
		}
		if got.LogoutIcon != "sim_binding" || got.LogoutMainButtonText != "Learn more" || got.LogoutMainButtonURL != "https://example.test/main" {
			t.Fatalf("unexpected logout icon/main button fields: %+v", got)
		}
		if got.LogoutSecondaryButtonText != "Help" || got.LogoutSecondaryButtonURL != "https://example.test/help" || got.LogoutSecondaryButtonCHEntrypointID != "ep-42" {
			t.Fatalf("unexpected secondary button fields: %+v", got)
		}
		if got.ViolationReason != "spam" || got.AppealToken != "tok-123" || got.AgeCollection != "retry_allowed" || got.RegInfo != "should_keep_reg_info" || got.Scope != "youth" || !got.IsEU {
			t.Fatalf("unexpected compliance/appeal fields: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("LoggedOut event was not dispatched")
	}
}

func TestConnectFailureTempBanPopulatesFields(t *testing.T) {
	cli := newLoginTestClient(t)
	gotCh := make(chan *events.TemporaryBan, 1)
	cli.AddEventHandler(func(evt any) {
		if tb, ok := evt.(*events.TemporaryBan); ok {
			gotCh <- tb
		}
	})

	cli.handleConnectFailure(context.Background(), &waBinary.Node{
		Tag: "failure",
		Attrs: waBinary.Attrs{
			"reason":   "402",
			"location": "eag",
			"code":     "101",
			"expire":   "3600",
			"message":  "Temporarily banned",
			"url":      "https://example.test/ban",
		},
	})

	select {
	case got := <-gotCh:
		if got.Code != events.TempBanSentToTooManyPeople || got.Expire != time.Hour {
			t.Fatalf("unexpected temp ban code/expire: %+v", got)
		}
		if got.Message != "Temporarily banned" || got.URL != "https://example.test/ban" || got.Location != "eag" {
			t.Fatalf("unexpected temp ban metadata: %+v", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("TemporaryBan event was not dispatched")
	}
}

func TestConnectFailureGenericPopulatesFieldsAndIgnoresMalformed(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		cli := newLoginTestClient(t)
		gotCh := make(chan *events.ConnectFailure, 1)
		cli.AddEventHandler(func(evt any) {
			if cf, ok := evt.(*events.ConnectFailure); ok {
				gotCh <- cf
			}
		})

		cli.handleConnectFailure(context.Background(), &waBinary.Node{
			Tag: "failure",
			Attrs: waBinary.Attrs{
				"reason":           "418",
				"location":         "lla",
				"code":             "99",
				"message":          "try later",
				"url":              "https://example.test/retry",
				"expire":           "120",
				"retry":            "30",
				"t":                "1700000123",
				"has_offline":      "true",
				"logout_icon":      "sim_binding",
				"violation_reason": "age",
				"appeal_token":     "appeal-1",
				"age_collection":   "retry_allowed",
				"reg_info":         "should_keep_reg_info",
				"scope":            "parental",
				"is_eu":            "true",
			},
		})

		select {
		case got := <-gotCh:
			if got.Reason != events.ConnectFailureClientUnknown || got.Message != "try later" || got.Location != "lla" || got.Code != "99" || got.URL != "https://example.test/retry" {
				t.Fatalf("unexpected core failure fields: %+v", got)
			}
			if got.Expire != 2*time.Minute || got.Retry != 30*time.Second || got.Timestamp.Unix() != 1700000123 {
				t.Fatalf("unexpected timing fields: %+v", got)
			}
			if !got.HasOffline || got.LogoutIcon != "sim_binding" || got.ViolationReason != "age" || got.AppealToken != "appeal-1" || got.AgeCollection != "retry_allowed" || got.RegInfo != "should_keep_reg_info" || got.Scope != "parental" || !got.IsEU {
				t.Fatalf("unexpected extended failure fields: %+v", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("ConnectFailure event was not dispatched")
		}
	})

	t.Run("malformed", func(t *testing.T) {
		cli := newLoginTestClient(t)
		gotCh := make(chan *events.ConnectFailure, 1)
		cli.AddEventHandler(func(evt any) {
			if cf, ok := evt.(*events.ConnectFailure); ok {
				gotCh <- cf
			}
		})

		cli.handleConnectFailure(context.Background(), &waBinary.Node{
			Tag: "failure",
			Attrs: waBinary.Attrs{
				"reason":      "400",
				"expire":      "-10",
				"retry":       "9999999999999999999",
				"t":           "-1",
				"has_offline": "1",
				"is_eu":       "yes",
			},
		})

		select {
		case got := <-gotCh:
			if got.Expire != 0 || got.Retry != 0 || !got.Timestamp.IsZero() || got.HasOffline || got.IsEU {
				t.Fatalf("malformed optional failure attrs were not ignored: %+v", got)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("ConnectFailure event was not dispatched")
		}
	})
}
