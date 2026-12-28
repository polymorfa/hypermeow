// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

const (
	defaultNewsletterStatusCount       = 100
	defaultNewsletterStatusUpdateAfter = 99
	maxNewsletterStatusViewItems       = 255
)

// SendNewsletterStatusExtra contains optional parameters for SendNewsletterStatus.
type SendNewsletterStatusExtra struct {
	ID          types.MessageID
	MediaHandle string
	Timeout     time.Duration
	AIContent   bool
}

// SendNewsletterStatus publishes a text or media status to a WhatsApp channel
// using the <status> stanza (WASmaxStatusPublishPostNewsletterStatusRPC).
// Passing a ProtocolMessage_REVOKE revokes the referenced channel status.
func (cli *Client) SendNewsletterStatus(ctx context.Context, jid types.JID, message *waE2E.Message, extra ...SendNewsletterStatusExtra) (SendResponse, error) {
	if cli == nil {
		return SendResponse{}, ErrClientIsNil
	}
	if jid.Server != types.NewsletterServer {
		return SendResponse{}, fmt.Errorf("channel status destination must be a newsletter JID, got %s", jid)
	}
	if message == nil {
		return SendResponse{}, errors.New("channel status message must not be nil")
	}
	var req SendNewsletterStatusExtra
	if len(extra) > 1 {
		return SendResponse{}, errors.New("only one extra parameter may be provided to SendNewsletterStatus")
	} else if len(extra) == 1 {
		req = extra[0]
	}

	if message.ProtocolMessage != nil && message.ProtocolMessage.GetType() == waE2E.ProtocolMessage_REVOKE {
		revokeID := req.ID
		if keyID := types.MessageID(message.GetProtocolMessage().GetKey().GetID()); keyID != "" {
			revokeID = keyID
		}
		return cli.revokeNewsletterStatus(ctx, jid, revokeID, req.Timeout)
	}

	if req.ID == "" {
		req.ID = cli.GenerateMessageID()
	}
	if req.Timeout == 0 {
		req.Timeout = defaultRequestTimeout
	}

	plaintext, err := proto.Marshal(message)
	if err != nil {
		return SendResponse{}, fmt.Errorf("failed to marshal channel status: %w", err)
	}

	attrs := waBinary.Attrs{
		"id": req.ID,
		"to": jid,
	}
	plaintextNode := waBinary.Node{
		Tag:     "plaintext",
		Content: plaintext,
	}
	if mediaType := getMediaTypeFromMessage(message); mediaType != "" {
		attrs["type"] = "media"
		if req.MediaHandle != "" {
			attrs["media_id"] = req.MediaHandle
		}
		plaintextNode.Attrs = waBinary.Attrs{"mediatype": mediaType}
	} else {
		attrs["type"] = "text"
	}

	children := []waBinary.Node{plaintextNode}
	if req.AIContent {
		children = append(children, waBinary.Node{
			Tag:     "meta",
			Content: []waBinary.Node{{Tag: "ai_content"}},
		})
	}

	return cli.sendNewsletterStatusStanza(ctx, jid, req.ID, waBinary.Node{
		Tag:     "status",
		Attrs:   attrs,
		Content: children,
	}, req.Timeout)
}

// RevokeNewsletterStatus revokes a published channel status by its client message ID.
func (cli *Client) RevokeNewsletterStatus(ctx context.Context, jid types.JID, id types.MessageID) (SendResponse, error) {
	return cli.revokeNewsletterStatus(ctx, jid, id, defaultRequestTimeout)
}

func (cli *Client) revokeNewsletterStatus(ctx context.Context, jid types.JID, id types.MessageID, timeout time.Duration) (SendResponse, error) {
	if cli == nil {
		return SendResponse{}, ErrClientIsNil
	}
	if jid.Server != types.NewsletterServer {
		return SendResponse{}, fmt.Errorf("channel status destination must be a newsletter JID, got %s", jid)
	}
	if id == "" {
		return SendResponse{}, errors.New("channel status ID is required for revoke")
	}
	if timeout == 0 {
		timeout = defaultRequestTimeout
	}
	return cli.sendNewsletterStatusStanza(ctx, jid, id, waBinary.Node{
		Tag: "status",
		Attrs: waBinary.Attrs{
			"id":   id,
			"to":   jid,
			"type": "text",
			"edit": string(types.EditAttributeAdminRevoke),
		},
		Content: []waBinary.Node{{Tag: "plaintext"}},
	}, timeout)
}

// NewsletterSendStatusReaction sends or revokes a reaction to a channel status.
// Pass an empty reaction string to revoke an existing reaction.
func (cli *Client) NewsletterSendStatusReaction(ctx context.Context, jid types.JID, serverID types.MessageServerID, reaction string, messageID types.MessageID) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if jid.Server != types.NewsletterServer {
		return fmt.Errorf("channel status destination must be a newsletter JID, got %s", jid)
	}
	if serverID <= 0 {
		return fmt.Errorf("invalid channel status server ID %d", serverID)
	}
	if messageID == "" {
		messageID = cli.GenerateMessageID()
	}
	attrs := waBinary.Attrs{
		"id":        messageID,
		"to":        jid,
		"server_id": serverID,
		"type":      "reaction",
	}
	reactionNode := waBinary.Node{Tag: "reaction"}
	if reaction != "" {
		reactionNode.Attrs = waBinary.Attrs{"code": reaction}
	} else {
		attrs["edit"] = string(types.EditAttributeSenderRevoke)
	}
	_, err := cli.sendNewsletterStatusStanza(ctx, jid, messageID, waBinary.Node{
		Tag:     "status",
		Attrs:   attrs,
		Content: []waBinary.Node{reactionNode},
	}, defaultRequestTimeout)
	return err
}

func (cli *Client) sendNewsletterStatusStanza(ctx context.Context, to types.JID, id types.MessageID, node waBinary.Node, timeout time.Duration) (SendResponse, error) {
	resp := SendResponse{
		ID:   id,
		Chat: to,
	}
	respChan := cli.waitResponse(id)
	err := cli.sendNode(ctx, node)
	if err != nil {
		cli.cancelResponse(id, respChan)
		return resp, fmt.Errorf("failed to send channel status node: %w", err)
	}
	var respNode *waBinary.Node
	var timeoutChan <-chan time.Time
	if timeout > 0 {
		timeoutChan = time.After(timeout)
	}
	select {
	case respNode = <-respChan:
	case <-timeoutChan:
		cli.cancelResponse(id, respChan)
		return resp, ErrMessageTimedOut
	case <-ctx.Done():
		cli.cancelResponse(id, respChan)
		return resp, ctx.Err()
	}
	if isDisconnectNode(respNode) {
		return resp, &DisconnectedError{Action: "channel status send"}
	}
	ag := respNode.AttrGetter()
	resp.ServerID = types.MessageServerID(ag.OptionalInt("server_id"))
	resp.Timestamp = ag.OptionalUnixTime("t")
	if errAttr := ag.OptionalString("error"); errAttr != "" {
		if code, parseErr := strconv.Atoi(errAttr); parseErr == nil && code != 0 {
			return resp, fmt.Errorf("%w %d", ErrServerReturnedError, code)
		}
		return resp, fmt.Errorf("%w %s", ErrServerReturnedError, errAttr)
	}
	return resp, nil
}

// GetNewsletterStatusesParams configures GetNewsletterStatuses.
// Before and After are mutually exclusive.
type GetNewsletterStatusesParams struct {
	Count    int
	Before   types.MessageServerID
	After    types.MessageServerID
	ViewRole types.NewsletterRole
}

// GetNewsletterStatuses fetches channel statuses (WASmaxNewslettersGetNewsletterStatusesRPC).
func (cli *Client) GetNewsletterStatuses(ctx context.Context, jid types.JID, params *GetNewsletterStatusesParams) ([]*types.NewsletterStatus, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if jid.Server != types.NewsletterServer {
		return nil, fmt.Errorf("channel status query target must be a newsletter JID, got %s", jid)
	}
	count := defaultNewsletterStatusCount
	attrs := waBinary.Attrs{
		"type": "jid",
		"jid":  jid,
	}
	if params != nil {
		if params.Before != 0 && params.After != 0 {
			return nil, errors.New("cannot specify both Before and After in GetNewsletterStatuses")
		}
		if params.Count > 0 {
			count = min(params.Count, defaultNewsletterStatusCount)
		}
		if params.Before != 0 {
			attrs["before"] = params.Before
		} else if params.After != 0 {
			attrs["after"] = params.After
		}
		if params.ViewRole != "" {
			attrs["view_role"] = string(params.ViewRole)
		}
	}
	attrs["count"] = count

	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag:   "statuses",
			Attrs: attrs,
		}},
	})
	if err != nil {
		return nil, err
	}
	statusesNode, ok := resp.GetOptionalChildByTag("statuses")
	if !ok {
		return nil, &ElementMissingError{Tag: "statuses", In: "newsletter statuses response"}
	}
	return cli.parseNewsletterStatuses(&statusesNode)
}

// GetNewsletterStatusUpdatesParams configures GetNewsletterStatusUpdates.
// Before and After are mutually exclusive; when neither is set, After defaults to 99.
type GetNewsletterStatusUpdatesParams struct {
	Count  int
	Since  time.Time
	Before types.MessageServerID
	After  types.MessageServerID
}

// GetNewsletterStatusUpdates fetches view and reaction count updates for channel statuses
// (WASmaxNewslettersGetNewsletterStatusUpdatesRPC).
func (cli *Client) GetNewsletterStatusUpdates(ctx context.Context, jid types.JID, params *GetNewsletterStatusUpdatesParams) ([]*types.NewsletterStatus, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if jid.Server != types.NewsletterServer {
		return nil, fmt.Errorf("channel status updates target must be a newsletter JID, got %s", jid)
	}
	count := defaultNewsletterStatusCount
	attrs := waBinary.Attrs{}
	hasDirection := false
	if params != nil {
		if params.Before != 0 && params.After != 0 {
			return nil, errors.New("cannot specify both Before and After in GetNewsletterStatusUpdates")
		}
		if params.Count > 0 {
			count = params.Count
		}
		if !params.Since.IsZero() {
			attrs["since"] = params.Since.Unix()
		}
		if params.Before != 0 {
			attrs["before"] = params.Before
			hasDirection = true
		} else if params.After != 0 {
			attrs["after"] = params.After
			hasDirection = true
		}
	}
	attrs["count"] = count
	if !hasDirection {
		attrs["after"] = defaultNewsletterStatusUpdateAfter
	}

	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqGet,
		To:        jid,
		Content: []waBinary.Node{{
			Tag:   "status_updates",
			Attrs: attrs,
		}},
	})
	if err != nil {
		return nil, err
	}
	statusesNode, ok := resp.GetOptionalChildByTag("status_updates", "statuses")
	if !ok {
		return nil, &ElementMissingError{Tag: "statuses", In: "newsletter status updates response"}
	}
	return cli.parseNewsletterStatuses(&statusesNode)
}

func (cli *Client) parseNewsletterStatuses(node *waBinary.Node) ([]*types.NewsletterStatus, error) {
	children := node.GetChildren()
	output := make([]*types.NewsletterStatus, 0, len(children))
	for _, child := range children {
		if child.Tag != "status" {
			continue
		}
		ag := child.AttrGetter()
		serverID, ok := ag.GetInt64("server_id", true)
		if !ok || !ag.OK() || serverID <= 0 {
			return nil, fmt.Errorf("invalid or missing server_id on newsletter status node: %v", ag.Error())
		}
		status := types.NewsletterStatus{
			MessageServerID: types.MessageServerID(serverID),
			MessageID:       types.MessageID(ag.OptionalString("id")),
			Type:            ag.OptionalString("type"),
			Edit:            types.EditAttribute(ag.OptionalString("edit")),
			IsSender:        ag.OptionalString("is_sender") == "true",
			Timestamp:       ag.OptionalUnixTime("t"),
		}
		if !ag.OK() {
			return nil, ag.Error()
		}
		subchildren := child.GetChildren()
		var obs types.NewsletterMessage
		if !parseNewsletterObservations(&obs, subchildren) {
			cli.Log.Warnf("Ignoring malformed newsletter status observation counters for server_id %d", serverID)
		}
		status.ViewsCount = obs.ViewsCount
		status.ViewsCountPresent = obs.ViewsCountPresent
		status.ViewCounts = obs.ViewCounts
		status.ReactionCounts = obs.ReactionCounts

		for _, sub := range subchildren {
			if sub.Tag != "plaintext" {
				continue
			}
			status.MediaType = sub.AttrGetter().OptionalString("mediatype")
			if byteContent, ok := sub.Content.([]byte); ok && len(byteContent) > 0 {
				var msg waE2E.Message
				if err := proto.Unmarshal(byteContent, &msg); err != nil {
					cli.Log.Warnf("Failed to unmarshal newsletter status %d: %v", serverID, err)
				} else {
					status.Message = &msg
				}
			}
		}
		output = append(output, &status)
	}
	return output, nil
}

// NewsletterMarkStatusViewed marks channel statuses as viewed using a class="status"
// view receipt (WAWebNewsletterStatusViewReceiptUtils / WASmaxReceiptPublishViewRPC).
func (cli *Client) NewsletterMarkStatusViewed(ctx context.Context, jid types.JID, serverIDs []types.MessageServerID) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if jid.Server != types.NewsletterServer {
		return fmt.Errorf("channel status view receipt target must be a newsletter JID, got %s", jid)
	}
	if len(serverIDs) > maxNewsletterStatusViewItems {
		return fmt.Errorf("too many channel status server IDs (%d > %d)", len(serverIDs), maxNewsletterStatusViewItems)
	}
	items := make([]waBinary.Node, len(serverIDs))
	for i, id := range serverIDs {
		items[i] = waBinary.Node{
			Tag: "item",
			Attrs: waBinary.Attrs{
				"server_id": id,
			},
		}
	}
	reqID := cli.generateRequestID()
	respChan := cli.waitResponse(reqID)
	err := cli.sendNode(ctx, waBinary.Node{
		Tag: "receipt",
		Attrs: waBinary.Attrs{
			"to":    jid,
			"type":  "view",
			"class": "status",
			"id":    reqID,
		},
		Content: []waBinary.Node{{
			Tag:     "list",
			Content: items,
		}},
	})
	if err != nil {
		cli.cancelResponse(reqID, respChan)
		return err
	}
	select {
	case respNode := <-respChan:
		if isDisconnectNode(respNode) {
			return &DisconnectedError{Action: "channel status view receipt"}
		}
		if errAttr := respNode.AttrGetter().OptionalString("error"); errAttr != "" {
			if code, parseErr := strconv.Atoi(errAttr); parseErr == nil && code != 0 {
				return fmt.Errorf("%w %d", ErrServerReturnedError, code)
			}
			return fmt.Errorf("%w %s", ErrServerReturnedError, errAttr)
		}
		return nil
	case <-time.After(defaultRequestTimeout):
		cli.cancelResponse(reqID, respChan)
		return ErrMessageTimedOut
	case <-ctx.Done():
		cli.cancelResponse(reqID, respChan)
		return ctx.Err()
	}
}

// GetNewsletterStatusMyReactions fetches the current user's reactions on channel statuses
// (WASmaxNewslettersStatusMyAddOnsRPC). Pass an empty JID to query across all channels.
func (cli *Client) GetNewsletterStatusMyReactions(ctx context.Context, jid types.JID, limit int) ([]types.NewsletterStatusMyReactions, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if !jid.IsEmpty() && jid.Server != types.NewsletterServer {
		return nil, fmt.Errorf("channel status my-reactions target must be a newsletter JID, got %s", jid)
	}
	if limit <= 0 {
		limit = defaultNewsletterStatusCount
	}
	attrs := waBinary.Attrs{
		"type":  "status",
		"limit": limit,
	}
	if !jid.IsEmpty() {
		attrs["jid"] = jid
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqGet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag:   "my_addons",
			Attrs: attrs,
		}},
	})
	if err != nil {
		return nil, err
	}
	myAddons, ok := resp.GetOptionalChildByTag("my_addons")
	if !ok {
		return nil, &ElementMissingError{Tag: "my_addons", In: "newsletter status my_addons response"}
	}
	if gotType := myAddons.AttrGetter().OptionalString("type"); gotType != "status" {
		return nil, fmt.Errorf("unexpected my_addons type %q, want %q", gotType, "status")
	}

	var results []types.NewsletterStatusMyReactions
	for _, group := range myAddons.GetChildren() {
		if group.Tag != "statuses" {
			continue
		}
		gag := group.AttrGetter()
		channelJID := gag.JID("jid")
		if !gag.OK() || channelJID.Server != types.NewsletterServer {
			return nil, fmt.Errorf("invalid newsletter jid on my_addons statuses: %v", gag.Error())
		}
		entry := types.NewsletterStatusMyReactions{JID: channelJID}
		for _, st := range group.GetChildren() {
			if st.Tag != "status" {
				continue
			}
			sag := st.AttrGetter()
			serverID, ok := sag.GetInt64("server_id", true)
			if !ok || !sag.OK() || serverID <= 0 {
				return nil, fmt.Errorf("invalid server_id in my_addons status: %v", sag.Error())
			}
			reactionNode, hasReaction := st.GetOptionalChildByTag("reaction")
			if !hasReaction {
				continue
			}
			rag := reactionNode.AttrGetter()
			code := rag.String("code")
			ts := rag.UnixTime("t")
			if !rag.OK() {
				return nil, rag.Error()
			}
			entry.Reactions = append(entry.Reactions, types.NewsletterStatusMyReaction{
				MessageServerID: types.MessageServerID(serverID),
				Code:            code,
				Timestamp:       ts,
			})
		}
		results = append(results, entry)
	}
	return results, nil
}
