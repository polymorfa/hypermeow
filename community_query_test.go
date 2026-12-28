// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/types"
)

func communityQueryClient(t *testing.T, id, variables, group string) *Client {
	t.Helper()
	return groupTestClient(t, func(n *waBinary.Node) *waBinary.Node {
		query, ok := n.GetOptionalChildByTag("query")
		if !ok || len(n.GetChildren()) != 1 || n.Attrs["type"] != "get" || n.Attrs["to"] != types.ServerJID || n.Attrs["xmlns"] != "w:mex" || query.Attrs["query_id"] != id {
			t.Fatalf("unexpected query %s", n)
		}
		var got, want any
		if json.Unmarshal(query.Content.([]byte), &got) != nil || json.Unmarshal([]byte(`{"variables":`+variables+`}`), &want) != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("variables %#v, want %#v", got, want)
		}
		return iqResult(n, waBinary.Node{Tag: "result", Content: []byte(`{"data":{"xwa2_group_query_by_id":` + group + `}}`)})
	})
}

func TestCommunityQueries(t *testing.T) {
	parent, sub := types.NewJID("111", types.GroupServer), types.NewJID("222", types.GroupServer)
	const vars = `{"group_id":"111@g.us","query_context":"INTERACTIVE","sub_group_hint_id":"222@g.us"}`
	cli := communityQueryClient(t, "9935467776504344", vars, `{"id":"111@g.us","default_sub_group":{"id":"222@g.us","subject":{"value":"News","creation_time":"123"}},"sub_groups":{"edges":[{"node":{"id":"333@g.us","subject":{"value":"Chat","creation_time":234},"properties":{"general_chat":true,"hidden_group":true,"membership_approval_mode_enabled":true},"membership_approval_requests":{"total_count":1}}}]}}`)
	groups, err := cli.GetCommunitySubGroups(t.Context(), parent, sub)
	if err != nil || len(groups) != 2 || groups[0].JID != sub || !groups[0].IsDefaultSubGroup || groups[0].NameSetAt.Unix() != 123 || groups[1].Name != "Chat" || !groups[1].HiddenGroup || !groups[1].GeneralChat || !groups[1].IsJoinApprovalRequired || !groups[1].MembershipApprovalRequest {
		t.Fatal(groups, err)
	}
	cli = communityQueryClient(t, "24079399904996141", `{"input":{"group_jid":"111@g.us","query_context":"INTERACTIVE","sub_group_jid_hint":"222@g.us"}}`, `{"sub_groups":{"edges":[{"node":{"id":"222@g.us","total_participants_count":42}}]}}`)
	counts, err := cli.GetSubGroupParticipantCounts(t.Context(), parent, sub)
	if err != nil || len(counts) != 1 || counts[sub] != 42 {
		t.Fatal(counts, err)
	}
	cli = communityQueryClient(t, "23972005349071865", vars, `{"sub_group_suggestions":{"edges":[{"node":{"id":"444@g.us","creator":{"id":"2@lid"},"subject":{"value":"Hiking"},"description":{"value":"Trails"},"creation_time":"345","hidden_group":true,"is_existing_group":false}},{"node":{"is_existing_group":true}}]}}`)
	suggestions, err := cli.GetSubGroupSuggestions(t.Context(), parent, sub)
	if err != nil || len(suggestions) != 1 || suggestions[0].Creator.User != "2" || suggestions[0].Subject != "Hiking" || suggestions[0].Description != "Trails" || !suggestions[0].HiddenGroup || suggestions[0].CreatedAt.Unix() != 345 {
		t.Fatal(suggestions, err)
	}
}

func TestCommunityQueryMalformed(t *testing.T) {
	parent := types.NewJID("111", types.GroupServer)
	for _, group := range []string{`null`, `{}`, `{"sub_groups":{"edges":[null]}}`, `{"id":"other@g.us","sub_groups":{"edges":[]}}`, `{"sub_groups":{"edges":[{"node":{"id":"222@g.us"}}]}}`, `{"sub_groups":{"edges":[{"node":{"id":"222@g.us@invalid","total_participants_count":1}}]}}`, `{"sub_groups":{"edges":[{"node":{"id":"222@g.us","total_participants_count":-1}}]}}`} {
		cli := communityQueryClient(t, "24079399904996141", `{"input":{"group_jid":"111@g.us","query_context":"INTERACTIVE"}}`, group)
		if _, err := cli.GetSubGroupParticipantCounts(t.Context(), parent, types.EmptyJID); err == nil {
			t.Errorf("accepted %s", group)
		}
	}
	data := `{"xwa2_group_query_by_id":{"sub_groups":{"edges":[` + strings.Repeat(`{"node":{}},`, 1000) + `{"node":{}}]}}}`
	if _, err := decodeCommunity([]byte(data), mex.QuerySubgroupParticipantCount, parent); err == nil {
		t.Fatal("oversized list accepted")
	}
	if _, err := decodeCommunity([]byte(`{"xwa2_group_query_by_id":{"sub_groups":{"edges":[]}}}`), mex.FetchAllSubgroups, parent); err == nil {
		t.Fatal("missing announcement group accepted")
	}
}
