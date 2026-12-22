package events

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"github.com/polymorfa/hypermeow/types"
)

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
	position := string(wire.Position)
	if position == "null" {
		position = ""
	}
	if len(position) > 0 && position[0] == '"' {
		if err := json.Unmarshal(wire.Position, &position); err != nil {
			return err
		}
	}
	if len(wire.Position) == 0 || string(wire.Position) == "null" {
		decoded.MessageServerID = 0
		*evt = NewsletterMilestone(decoded)
		return nil
	}
	if len(position) == 0 {
		return fmt.Errorf("newsletter milestone has an empty message position")
	}
	for _, digit := range position {
		if digit < '0' || digit > '9' {
			return fmt.Errorf("newsletter milestone has an invalid message position")
		}
	}
	id, err := strconv.ParseInt(position, 10, strconv.IntSize)
	if err != nil || id < 0 {
		return fmt.Errorf("newsletter milestone message position is out of range")
	}
	decoded.MessageServerID = int(id)
	*evt = NewsletterMilestone(decoded)
	return nil
}

func parsePositiveNewsletterServerID(raw json.RawMessage, field string) (types.MessageServerID, error) {
	s := strings.TrimSpace(string(raw))
	if s == "" || s == "null" {
		return 0, fmt.Errorf("missing %s", field)
	}
	if s[0] == '"' {
		if err := json.Unmarshal(raw, &s); err != nil {
			return 0, fmt.Errorf("invalid %s: %w", field, err)
		}
	}
	if s == "" {
		return 0, fmt.Errorf("empty %s", field)
	}
	for _, digit := range s {
		if digit < '0' || digit > '9' {
			return 0, fmt.Errorf("invalid %s %q", field, s)
		}
	}
	id, err := strconv.ParseInt(s, 10, strconv.IntSize)
	if err != nil || id <= 0 {
		return 0, fmt.Errorf("%s out of range", field)
	}
	return int(id), nil
}

func (evt *NewsletterAdminMetadataUpdate) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	var wire struct {
		ID         types.JID `json:"id"`
		ThreadMeta *struct {
			GeoStates []NewsletterGeoState `json:"geo_states"`
		} `json:"thread_metadata"`
		Messages *struct {
			Edges []struct {
				Node *struct {
					ServerID              json.RawMessage `json:"server_id"`
					MessageDeliveryUpdate *struct {
						Issue *NewsletterMessageDeliveryIssue `json:"issue"`
					} `json:"message_delivery_update"`
				} `json:"node"`
			} `json:"edges"`
		} `json:"messages"`
		AdminSettings *types.NewsletterAdminSettings `json:"admin_settings"`
		AdminProfile  *types.NewsletterAdminProfile  `json:"admin_profile"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	out := NewsletterAdminMetadataUpdate{
		ID:            wire.ID,
		AdminSettings: wire.AdminSettings,
	}
	if _, hasProfile := raw["admin_profile"]; hasProfile {
		out.AdminProfilePresent = true
		if wire.AdminProfile != nil && wire.AdminProfile.Name != "" {
			out.AdminProfile = wire.AdminProfile
		}
	}
	if wire.ThreadMeta != nil && len(wire.ThreadMeta.GeoStates) > 0 {
		out.GeoStates = wire.ThreadMeta.GeoStates
	}
	if wire.Messages != nil && len(wire.Messages.Edges) > 0 {
		out.MessageUpdates = make([]NewsletterMessageDeliveryUpdate, 0, len(wire.Messages.Edges))
		for _, edge := range wire.Messages.Edges {
			if edge.Node == nil || edge.Node.MessageDeliveryUpdate == nil || edge.Node.MessageDeliveryUpdate.Issue == nil {
				return fmt.Errorf("newsletter admin metadata update has incomplete message delivery update")
			}
			serverID, err := parsePositiveNewsletterServerID(edge.Node.ServerID, "server_id")
			if err != nil {
				return err
			}
			out.MessageUpdates = append(out.MessageUpdates, NewsletterMessageDeliveryUpdate{
				ServerID: serverID,
				Issue:    *edge.Node.MessageDeliveryUpdate.Issue,
			})
		}
	}
	*evt = out
	return nil
}

func (evt *NewsletterBlockUser) UnmarshalJSON(data []byte) error {
	var wire struct {
		ID               types.JID       `json:"newsletter_id"`
		ServerID         json.RawMessage `json:"server_id"`
		ResponseServerID json.RawMessage `json:"response_server_id"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return err
	}
	serverID, err := parsePositiveNewsletterServerID(wire.ServerID, "server_id")
	if err != nil {
		return err
	}
	responseServerID, err := parsePositiveNewsletterServerID(wire.ResponseServerID, "response_server_id")
	if err != nil {
		return err
	}
	*evt = NewsletterBlockUser{
		ID:               wire.ID,
		ServerID:         serverID,
		ResponseServerID: responseServerID,
	}
	return nil
}
