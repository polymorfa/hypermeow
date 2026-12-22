package events

import (
	"encoding/json"
	"strconv"
	"testing"
)

func TestNewsletterMilestoneAcceptsQuotedAndNumericPositions(t *testing.T) {
	for _, position := range []string{`"123"`, `123`} {
		t.Run(position, func(t *testing.T) {
			var event NewsletterMilestone
			err := json.Unmarshal([]byte(`{"newsletter_id":"123@newsletter","message_server_id":`+position+`,"type":"MESSAGE_FORWARDS","value":0,"reaction_code":""}`), &event)
			if err != nil {
				t.Fatal(err)
			}
			if event.MessageServerID != 123 || event.ID.String() != "123@newsletter" || event.Type != "MESSAGE_FORWARDS" || event.Value != 0 {
				t.Fatalf("milestone lost its identity or fields: %+v", event)
			}
		})
	}
}

func TestNewsletterMilestoneRejectsInvalidPositions(t *testing.T) {
	for _, position := range []string{`true`, `{}`, `[]`, `""`, `-1`, `"-1"`, `1.5`, `"1.5"`, `"+123"`, `" 123"`, `9223372036854775808`} {
		t.Run(position, func(t *testing.T) {
			var event NewsletterMilestone
			if err := json.Unmarshal([]byte(`{"message_server_id":`+position+`}`), &event); err == nil {
				t.Fatal("invalid server position was accepted")
			}
		})
	}
}

func TestNewsletterMilestoneKeepsIntegerPrecisionAndUnknownType(t *testing.T) {
	if strconv.IntSize != 64 {
		t.Skip("position exceeds 32-bit native representation")
	}
	var event NewsletterMilestone
	if err := json.Unmarshal([]byte(`{"message_server_id":9007199254740993,"type":"FUTURE_MILESTONE","value":17}`), &event); err != nil {
		t.Fatal(err)
	}
	if int64(event.MessageServerID) != 9007199254740993 || event.Type != "FUTURE_MILESTONE" || event.Value != 17 {
		t.Fatalf("integer position or unknown type was changed: %+v", event)
	}
	data, err := json.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]json.RawMessage
	if err := json.Unmarshal(data, &wire); err != nil {
		t.Fatal(err)
	}
	if string(wire["message_server_id"]) != `"9007199254740993"` {
		t.Fatal("canonical quoted ID serialization changed")
	}
}

func TestNewsletterMilestoneWithoutMessageHasNoPosition(t *testing.T) {
	for _, body := range []string{
		`{"newsletter_id":"123@newsletter","type":"FOLLOWS","value":1000}`,
		`{"newsletter_id":"123@newsletter","message_server_id":null,"type":"FOLLOWS","value":1000}`,
		`{"newsletter_id":"123@newsletter","message_server_id":0,"type":"FOLLOWS","value":1000}`,
		`{"newsletter_id":"123@newsletter","message_server_id":"0","type":"FOLLOWS","value":1000}`,
	} {
		var event NewsletterMilestone
		if err := json.Unmarshal([]byte(body), &event); err != nil {
			t.Fatalf("%s: channel-level milestone was rejected: %v", body, err)
		}
		if event.MessageServerID != 0 || event.Type != "FOLLOWS" || event.Value != 1000 {
			t.Fatalf("%s: decoded %+v", body, event)
		}
	}
}

func TestNewsletterAdminMetadataUpdateUnmarshalJSON(t *testing.T) {
	var evt NewsletterAdminMetadataUpdate
	raw := `{"id":"123@newsletter","thread_metadata":{"geo_states":[{"country_code":"US","state":{"type":"ACTIVE"}}]},"messages":{"edges":[{"node":{"server_id":7,"message_delivery_update":{"issue":{"code":"NONE"}}}}]},"admin_profile":{"id":"p1","name":"Desk"}}`
	if err := json.Unmarshal([]byte(raw), &evt); err != nil {
		t.Fatal(err)
	}
	if !evt.AdminProfilePresent || evt.AdminProfile == nil || evt.AdminProfile.Name != "Desk" {
		t.Fatalf("unexpected admin profile: %+v", evt)
	}
	if len(evt.MessageUpdates) != 1 || evt.MessageUpdates[0].ServerID != 7 || evt.MessageUpdates[0].Issue.Code != "NONE" {
		t.Fatalf("unexpected message updates: %+v", evt.MessageUpdates)
	}
	if len(evt.GeoStates) != 1 || evt.GeoStates[0].CountryCode != "US" {
		t.Fatalf("unexpected geo states: %+v", evt.GeoStates)
	}

	var bad NewsletterAdminMetadataUpdate
	if err := json.Unmarshal([]byte(`{"id":"123@newsletter","messages":{"edges":[{"node":{"server_id":"1"}}]}}`), &bad); err == nil {
		t.Fatal("expected error for incomplete message delivery update")
	}
}

func TestNewsletterBlockUserUnmarshalJSON(t *testing.T) {
	var evt NewsletterBlockUser
	if err := json.Unmarshal([]byte(`{"newsletter_id":"123@newsletter","server_id":"10","response_server_id":20}`), &evt); err != nil {
		t.Fatal(err)
	}
	if evt.ID.String() != "123@newsletter" || evt.ServerID != 10 || evt.ResponseServerID != 20 {
		t.Fatalf("unexpected event: %+v", evt)
	}
	for _, bad := range []string{
		`{"newsletter_id":"123@newsletter","server_id":"0","response_server_id":"20"}`,
		`{"newsletter_id":"123@newsletter","server_id":"10","response_server_id":""}`,
		`{"newsletter_id":"123@newsletter","server_id":"10"}`,
	} {
		var b NewsletterBlockUser
		if err := json.Unmarshal([]byte(bad), &b); err == nil {
			t.Fatalf("expected error for %s", bad)
		}
	}
}

func TestNewsletterLabelAndResponseStateEventsValidateServerID(t *testing.T) {
	for _, pos := range []string{`"401"`, `401`} {
		var ai NewsletterAIContentUpdate
		if err := json.Unmarshal([]byte(`{"newsletter_id":"123@newsletter","server_id":`+pos+`,"message_type":"MESSAGE"}`), &ai); err != nil {
			t.Fatalf("ai %s: %v", pos, err)
		}
		if ai.MessageServerID != 401 {
			t.Fatalf("ai server_id = %d, want 401", ai.MessageServerID)
		}
		var pp NewsletterPaidPartnershipUpdate
		if err := json.Unmarshal([]byte(`{"newsletter_id":"123@newsletter","server_id":`+pos+`,"message_type":"STATUS"}`), &pp); err != nil {
			t.Fatalf("pp %s: %v", pos, err)
		}
		if pp.MessageServerID != 401 {
			t.Fatalf("pp server_id = %d, want 401", pp.MessageServerID)
		}
		var st NewsletterQuestionResponseStateChange
		if err := json.Unmarshal([]byte(`{"server_id":`+pos+`,"response_server_id":"9001","response_state":"STAR"}`), &st); err != nil {
			t.Fatalf("state %s: %v", pos, err)
		}
		if st.QuestionServerID != 401 || st.ResponseServerID != "9001" {
			t.Fatalf("state = %+v", st)
		}
	}
	for _, bad := range []string{`null`, `0`, `"0"`, `"-1"`, `"abc"`, `""`} {
		var ai NewsletterAIContentUpdate
		if err := json.Unmarshal([]byte(`{"newsletter_id":"123@newsletter","server_id":`+bad+`}`), &ai); err == nil {
			t.Fatalf("expected error for ai server_id=%s", bad)
		}
		var pp NewsletterPaidPartnershipUpdate
		if err := json.Unmarshal([]byte(`{"newsletter_id":"123@newsletter","server_id":`+bad+`}`), &pp); err == nil {
			t.Fatalf("expected error for pp server_id=%s", bad)
		}
		var st NewsletterQuestionResponseStateChange
		if err := json.Unmarshal([]byte(`{"server_id":`+bad+`,"response_server_id":"9001","response_state":"HIDE"}`), &st); err == nil {
			t.Fatalf("expected error for state server_id=%s", bad)
		}
	}
}
