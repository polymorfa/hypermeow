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
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestGroupAdminReportsStanzas(t *testing.T) {
	groupJID := types.NewJID("120363000000001", types.GroupServer)
	reporterLID := types.NewJID("100000000000001", types.HiddenUserServer)
	reporterPN := types.NewJID("15551234567", types.DefaultUserServer)

	t.Run("SetGroupAllowAdminReports", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			allow   bool
			wantTag string
		}{
			{name: "enable", allow: true, wantTag: "allow_admin_reports"},
			{name: "disable", allow: false, wantTag: "not_allow_admin_reports"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				cli := NewClient(&store.Device{}, waLog.Noop)
				sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
					return iqResult(node)
				})
				if err := cli.SetGroupAllowAdminReports(context.Background(), groupJID, tc.allow); err != nil {
					t.Fatal(err)
				}
				iqs := sent.iqs()
				if len(iqs) != 1 {
					t.Fatalf("expected 1 IQ, got %d", len(iqs))
				}
				ag := iqs[0].AttrGetter()
				if ag.String("type") != "set" || ag.String("xmlns") != "w:g2" || ag.JID("to") != groupJID {
					t.Fatalf("unexpected IQ attrs: %#v", iqs[0].Attrs)
				}
				children := iqs[0].GetChildren()
				if len(children) != 1 || children[0].Tag != tc.wantTag || len(children[0].Attrs) != 0 || children[0].Content != nil {
					t.Fatalf("unexpected IQ children: %#v", children)
				}
			})
		}
	})

	t.Run("ReportGroupMessageToAdmins", func(t *testing.T) {
		cli := NewClient(&store.Device{}, waLog.Noop)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node)
		})
		if err := cli.ReportGroupMessageToAdmins(context.Background(), groupJID, ""); err == nil {
			t.Fatal("expected error for empty message ID")
		}
		if len(sent.iqs()) != 0 {
			t.Fatalf("expected no IQ sent on empty message ID, got %d", len(sent.iqs()))
		}
		if err := cli.ReportGroupMessageToAdmins(context.Background(), groupJID, "MSG123"); err != nil {
			t.Fatal(err)
		}
		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("expected 1 IQ, got %d", len(iqs))
		}
		ag := iqs[0].AttrGetter()
		if ag.String("type") != "set" || ag.String("xmlns") != "w:g2" || ag.JID("to") != groupJID {
			t.Fatalf("unexpected IQ attrs: %#v", iqs[0].Attrs)
		}
		reportsNode, ok := iqs[0].GetOptionalChildByTag("reports")
		if !ok {
			t.Fatalf("missing <reports> child: %s", iqs[0])
		}
		reportNodes := reportsNode.GetChildren()
		if len(reportNodes) != 1 || reportNodes[0].Tag != "report" || reportNodes[0].AttrGetter().String("message_id") != "MSG123" {
			t.Fatalf("unexpected <reports> children: %#v", reportNodes)
		}
	})

	t.Run("GetGroupAdminReports", func(t *testing.T) {
		cli := NewClient(&store.Device{}, waLog.Noop)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag: "reports",
				Content: []waBinary.Node{{
					Tag:   "report",
					Attrs: waBinary.Attrs{"message_id": "MSG999"},
					Content: []waBinary.Node{{
						Tag: "reporter",
						Attrs: waBinary.Attrs{
							"jid":          reporterLID,
							"timestamp":    "1700000123",
							"phone_number": reporterPN,
							"username":     "alice",
						},
					}},
				}},
			})
		})
		reports, err := cli.GetGroupAdminReports(context.Background(), groupJID)
		if err != nil {
			t.Fatal(err)
		}
		iqs := sent.iqs()
		if len(iqs) != 1 {
			t.Fatalf("expected 1 IQ, got %d", len(iqs))
		}
		ag := iqs[0].AttrGetter()
		if ag.String("type") != "get" || ag.String("xmlns") != "w:g2" || ag.JID("to") != groupJID {
			t.Fatalf("unexpected IQ attrs: %#v", iqs[0].Attrs)
		}
		children := iqs[0].GetChildren()
		if len(children) != 1 || children[0].Tag != "reports" || len(children[0].Attrs) != 0 || children[0].Content != nil {
			t.Fatalf("unexpected IQ children: %#v", children)
		}
		if len(reports) != 1 || reports[0].MessageID != "MSG999" || len(reports[0].Reporters) != 1 {
			t.Fatalf("unexpected reports: %#v", reports)
		}
		got := reports[0].Reporters[0]
		if got.JID != reporterLID || got.PhoneNumber != reporterPN || got.Username != "alice" || !got.Timestamp.Equal(time.Unix(1700000123, 0)) {
			t.Fatalf("unexpected reporter: %#v", got)
		}
	})
}

func TestParseGroupAdminReports(t *testing.T) {
	reporterLID := types.NewJID("100000000000001", types.HiddenUserServer)
	reporterPN := types.NewJID("15551234567", types.DefaultUserServer)

	t.Run("empty reports list", func(t *testing.T) {
		reports, lids, usernames, err := parseGroupAdminReports(&waBinary.Node{
			Tag:     "iq",
			Content: []waBinary.Node{{Tag: "reports"}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(reports) != 0 || len(lids) != 0 || len(usernames) != 0 {
			t.Fatalf("expected empty result, got reports=%#v lids=%#v usernames=%#v", reports, lids, usernames)
		}
	})

	t.Run("extracts lid mappings and usernames", func(t *testing.T) {
		reports, lids, usernames, err := parseGroupAdminReports(&waBinary.Node{
			Tag: "iq",
			Content: []waBinary.Node{{
				Tag: "reports",
				Content: []waBinary.Node{{
					Tag:   "report",
					Attrs: waBinary.Attrs{"message_id": "M1"},
					Content: []waBinary.Node{{
						Tag: "reporter",
						Attrs: waBinary.Attrs{
							"jid":          reporterLID,
							"timestamp":    "0",
							"phone_number": reporterPN,
							"username":     "reporter1",
						},
					}},
				}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(reports) != 1 || len(lids) != 1 || lids[0].LID != reporterLID || lids[0].PN != reporterPN {
			t.Fatalf("unexpected lids: %#v", lids)
		}
		if len(usernames) != 1 || usernames[0].JID != reporterLID || usernames[0].Username != "reporter1" {
			t.Fatalf("unexpected usernames: %#v", usernames)
		}
	})

	malformed := []struct {
		name string
		node waBinary.Node
	}{
		{
			name: "missing reports child",
			node: waBinary.Node{Tag: "iq"},
		},
		{
			name: "missing message_id",
			node: waBinary.Node{Tag: "iq", Content: []waBinary.Node{{
				Tag: "reports",
				Content: []waBinary.Node{{
					Tag:     "report",
					Content: []waBinary.Node{{Tag: "reporter", Attrs: waBinary.Attrs{"jid": reporterLID, "timestamp": "1"}}},
				}},
			}}},
		},
		{
			name: "empty message_id",
			node: waBinary.Node{Tag: "iq", Content: []waBinary.Node{{
				Tag: "reports",
				Content: []waBinary.Node{{
					Tag:     "report",
					Attrs:   waBinary.Attrs{"message_id": ""},
					Content: []waBinary.Node{{Tag: "reporter", Attrs: waBinary.Attrs{"jid": reporterLID, "timestamp": "1"}}},
				}},
			}}},
		},
		{
			name: "report with no reporters",
			node: waBinary.Node{Tag: "iq", Content: []waBinary.Node{{
				Tag:     "reports",
				Content: []waBinary.Node{{Tag: "report", Attrs: waBinary.Attrs{"message_id": "M1"}}},
			}}},
		},
		{
			name: "reporter missing jid",
			node: waBinary.Node{Tag: "iq", Content: []waBinary.Node{{
				Tag: "reports",
				Content: []waBinary.Node{{
					Tag:     "report",
					Attrs:   waBinary.Attrs{"message_id": "M1"},
					Content: []waBinary.Node{{Tag: "reporter", Attrs: waBinary.Attrs{"timestamp": "1"}}},
				}},
			}}},
		},
		{
			name: "reporter negative timestamp",
			node: waBinary.Node{Tag: "iq", Content: []waBinary.Node{{
				Tag: "reports",
				Content: []waBinary.Node{{
					Tag:     "report",
					Attrs:   waBinary.Attrs{"message_id": "M1"},
					Content: []waBinary.Node{{Tag: "reporter", Attrs: waBinary.Attrs{"jid": reporterLID, "timestamp": "-5"}}},
				}},
			}}},
		},
		{
			name: "reporter non-numeric timestamp",
			node: waBinary.Node{Tag: "iq", Content: []waBinary.Node{{
				Tag: "reports",
				Content: []waBinary.Node{{
					Tag:     "report",
					Attrs:   waBinary.Attrs{"message_id": "M1"},
					Content: []waBinary.Node{{Tag: "reporter", Attrs: waBinary.Attrs{"jid": reporterLID, "timestamp": "abc"}}},
				}},
			}}},
		},
	}
	for _, tc := range malformed {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, _, err := parseGroupAdminReports(&tc.node); err == nil {
				t.Fatalf("expected parse error for %s", tc.name)
			}
		})
	}
}

func TestGroupAdminReportsMetadataAndNotifications(t *testing.T) {
	cli := &Client{Log: waLog.Noop}
	groupJID := types.NewJID("120363000000001", types.GroupServer)
	adminJID := types.NewJID("100000000000001", types.HiddenUserServer)

	info, err := cli.parseGroupNode(&waBinary.Node{
		Tag:     "group",
		Attrs:   waBinary.Attrs{"id": groupJID.User, "subject": "Test"},
		Content: []waBinary.Node{{Tag: "allow_admin_reports"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !info.AllowAdminReports {
		t.Fatal("expected AllowAdminReports=true when <allow_admin_reports/> is present")
	}

	infoOff, err := cli.parseGroupNode(&waBinary.Node{
		Tag:   "group",
		Attrs: waBinary.Attrs{"id": groupJID.User, "subject": "Test"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if infoOff.AllowAdminReports {
		t.Fatal("expected AllowAdminReports=false when <allow_admin_reports/> is absent")
	}

	for _, tc := range []struct {
		name         string
		childTag     string
		wantAllow    *bool
		wantReceived bool
	}{
		{name: "allow_admin_reports", childTag: "allow_admin_reports", wantAllow: new(true)},
		{name: "not_allow_admin_reports", childTag: "not_allow_admin_reports", wantAllow: new(false)},
		{name: "reports", childTag: "reports", wantReceived: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			notif := &waBinary.Node{
				Tag: "notification",
				Attrs: waBinary.Attrs{
					"from":        groupJID,
					"participant": adminJID,
					"t":           "1700000500",
				},
				Content: []waBinary.Node{{Tag: tc.childTag}},
			}
			rawEvt, _, _, _, err := cli.parseGroupNotificationWithUsernames(notif)
			if err != nil {
				t.Fatal(err)
			}
			evt, ok := rawEvt.(*events.GroupInfo)
			if !ok {
				t.Fatalf("expected *events.GroupInfo, got %T", rawEvt)
			}
			if len(evt.UnknownChanges) != 0 {
				t.Fatalf("unexpected UnknownChanges: %#v", evt.UnknownChanges)
			}
			if tc.wantAllow == nil {
				if evt.AllowAdminReports != nil {
					t.Fatalf("expected nil AllowAdminReports, got %#v", evt.AllowAdminReports)
				}
			} else if evt.AllowAdminReports == nil || evt.AllowAdminReports.AllowAdminReports != *tc.wantAllow {
				t.Fatalf("unexpected AllowAdminReports: %#v", evt.AllowAdminReports)
			}
			if evt.AdminReportReceived != tc.wantReceived {
				t.Fatalf("AdminReportReceived = %v, want %v", evt.AdminReportReceived, tc.wantReceived)
			}
		})
	}
}
