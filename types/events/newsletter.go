package events

import (
	"encoding/json"
	"fmt"
	"strconv"
)

func parseFlexibleServerID(raw json.RawMessage, allowMissingOrZero bool, label string) (int, error) {
	if len(raw) == 0 || string(raw) == "null" {
		if allowMissingOrZero {
			return 0, nil
		}
		return 0, fmt.Errorf("%s is missing server_id", label)
	}
	position := string(raw)
	if len(position) > 0 && position[0] == '"' {
		if err := json.Unmarshal(raw, &position); err != nil {
			return 0, err
		}
	}
	if len(position) == 0 {
		return 0, fmt.Errorf("%s has an empty message position", label)
	}
	for _, digit := range position {
		if digit < '0' || digit > '9' {
			return 0, fmt.Errorf("%s has an invalid message position", label)
		}
	}
	id, err := strconv.ParseInt(position, 10, strconv.IntSize)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("%s message position is out of range", label)
	}
	if !allowMissingOrZero && id == 0 {
		return 0, fmt.Errorf("%s message position must be positive", label)
	}
	return int(id), nil
}

// UnmarshalJSON accepts either quoted or numeric decimal server positions.
// Parse the original bytes so large IDs never pass through a float64.
//
// Channel-level milestones (for example follower counts) may arrive without a
// message: WhatsApp Web handles a null message and keys the notification with
// position 0 (WAWebNotificationsNewsletterMilestoneNotification.js). A missing,
// null or zero position therefore decodes to MessageServerID 0, meaning "no
// message". Malformed positions are still rejected.
func (evt *NewsletterMilestone) UnmarshalJSON(data []byte) error {
	type plain NewsletterMilestone
	var decoded plain
	wire := struct {
		*plain
		Position json.RawMessage `json:"message_server_id"`
	}{plain: &decoded}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	id, err := parseFlexibleServerID(wire.Position, true, "newsletter milestone")
	if err != nil {
		return err
	}
	decoded.MessageServerID = id
	*evt = NewsletterMilestone(decoded)
	return nil
}

func (evt *NewsletterAIContentUpdate) UnmarshalJSON(data []byte) error {
	type plain NewsletterAIContentUpdate
	var decoded plain
	wire := struct {
		*plain
		Position json.RawMessage `json:"server_id"`
	}{plain: &decoded}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	id, err := parseFlexibleServerID(wire.Position, false, "newsletter AI content update")
	if err != nil {
		return err
	}
	decoded.MessageServerID = id
	*evt = NewsletterAIContentUpdate(decoded)
	return nil
}

func (evt *NewsletterPaidPartnershipUpdate) UnmarshalJSON(data []byte) error {
	type plain NewsletterPaidPartnershipUpdate
	var decoded plain
	wire := struct {
		*plain
		Position json.RawMessage `json:"server_id"`
	}{plain: &decoded}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	id, err := parseFlexibleServerID(wire.Position, false, "newsletter paid partnership update")
	if err != nil {
		return err
	}
	decoded.MessageServerID = id
	*evt = NewsletterPaidPartnershipUpdate(decoded)
	return nil
}

func (evt *NewsletterQuestionResponseStateChange) UnmarshalJSON(data []byte) error {
	type plain NewsletterQuestionResponseStateChange
	var decoded plain
	wire := struct {
		*plain
		Position json.RawMessage `json:"server_id"`
	}{plain: &decoded}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	id, err := parseFlexibleServerID(wire.Position, false, "newsletter question response state change")
	if err != nil {
		return err
	}
	decoded.QuestionServerID = id
	*evt = NewsletterQuestionResponseStateChange(decoded)
	return nil
}
