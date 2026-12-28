// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/mex"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

// GetNewsletterPollVotersParams configures a channel poll voters query.
type GetNewsletterPollVotersParams struct {
	// Limit bounds the voters returned. Zero defaults to 50.
	Limit int
	// VoteHash optionally restricts the query to a single poll option's raw SHA-256 hash bytes.
	VoteHash []byte
}

type newsletterPollVotersVariables struct {
	Input newsletterPollVotersInput `json:"input"`
}

type newsletterPollVotersInput struct {
	Limit        int     `json:"limit"`
	ServerID     string  `json:"server_id"`
	NewsletterID string  `json:"newsletter_id"`
	VoteHash     *string `json:"vote_hash"`
}

// GetNewsletterPollVoters fetches the voters for a poll in a WhatsApp channel.
func (cli *Client) GetNewsletterPollVoters(
	ctx context.Context,
	jid types.JID,
	serverID types.MessageServerID,
	params *GetNewsletterPollVotersParams,
) ([]*types.NewsletterPollOptionVoters, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if serverID <= 0 {
		return nil, fmt.Errorf("newsletter message server ID must be positive")
	}
	var p GetNewsletterPollVotersParams
	if params != nil {
		p = *params
	}
	if p.Limit < 0 {
		return nil, fmt.Errorf("newsletter poll voters limit must be non-negative")
	}
	limit := p.Limit
	if limit == 0 {
		limit = 50
	}
	var voteHash *string
	if len(p.VoteHash) > 0 {
		encoded := base64.StdEncoding.EncodeToString(p.VoteHash)
		voteHash = &encoded
	}
	binding, ok := mex.Lookup(mex.NewsletterPollVoters)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterPollVoters MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterPollVotersVariables{
		Input: newsletterPollVotersInput{
			Limit:        limit,
			ServerID:     strconv.Itoa(serverID),
			NewsletterID: jid.String(),
			VoteHash:     voteHash,
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get newsletter poll voters: %w", err)
	}
	var resp struct {
		VoterList *struct {
			Votes []struct {
				VoteHash  string `json:"vote_hash"`
				VoterList *struct {
					Edges []struct {
						ActionTime string `json:"action_time"`
						Node       *struct {
							ID string `json:"id"`
						} `json:"node"`
					} `json:"edges"`
				} `json:"voter_list"`
			} `json:"votes"`
		} `json:"voter_list"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter poll voters response: %w", err)
	}
	if resp.VoterList == nil {
		return nil, fmt.Errorf("newsletter poll voters response is missing voter_list")
	}
	out := make([]*types.NewsletterPollOptionVoters, 0, len(resp.VoterList.Votes))
	for _, vote := range resp.VoterList.Votes {
		if vote.VoteHash == "" {
			continue
		}
		hashBytes, err := base64.StdEncoding.DecodeString(vote.VoteHash)
		if err != nil {
			return nil, fmt.Errorf("decode poll option vote_hash %q: %w", vote.VoteHash, err)
		}
		option := &types.NewsletterPollOptionVoters{
			VoteHash: hashBytes,
			Voters:   []types.NewsletterPollVoter{},
		}
		if vote.VoterList != nil {
			for _, edge := range vote.VoterList.Edges {
				if edge.Node == nil || edge.Node.ID == "" || edge.ActionTime == "" {
					return nil, fmt.Errorf("newsletter poll voter edge is missing node id or action_time")
				}
				voterJID, err := types.ParseJID(edge.Node.ID)
				if err != nil {
					return nil, fmt.Errorf("parse poll voter JID %q: %w", edge.Node.ID, err)
				}
				if voterJID.Server != types.HiddenUserServer || voterJID.Device != 0 {
					return nil, fmt.Errorf("poll voter JID %q is not a user LID", edge.Node.ID)
				}
				actionMicros, err := strconv.ParseInt(edge.ActionTime, 10, 64)
				if err != nil || actionMicros < 0 {
					return nil, fmt.Errorf("invalid poll voter action_time %q", edge.ActionTime)
				}
				option.Voters = append(option.Voters, types.NewsletterPollVoter{
					JID:       voterJID,
					Timestamp: time.UnixMicro(actionMicros).UTC(),
				})
			}
		}
		out = append(out, option)
	}
	return out, nil
}

type newsletterReactionSendersVariables struct {
	Input newsletterReactionSendersInput `json:"input"`
}

type newsletterReactionSendersInput struct {
	ID       string `json:"id"`
	ServerID string `json:"server_id"`
}

// GetNewsletterReactionSenders fetches the list of senders for each reaction on a channel message.
func (cli *Client) GetNewsletterReactionSenders(
	ctx context.Context,
	jid types.JID,
	serverID types.MessageServerID,
) ([]*types.NewsletterReactionSenders, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if serverID <= 0 {
		return nil, fmt.Errorf("newsletter message server ID must be positive")
	}
	binding, ok := mex.Lookup(mex.NewsletterReactionSenders)
	if !ok {
		return nil, fmt.Errorf("missing NewsletterReactionSenders MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterReactionSendersVariables{
		Input: newsletterReactionSendersInput{
			ID:       jid.String(),
			ServerID: strconv.Itoa(serverID),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get newsletter reaction senders: %w", err)
	}
	var resp struct {
		List *struct {
			Reactions []struct {
				ReactionCode string `json:"reaction_code"`
				SenderList   *struct {
					Edges []struct {
						Node *struct {
							ID                   string `json:"id"`
							ProfilePicDirectPath string `json:"profile_pic_direct_path"`
						} `json:"node"`
					} `json:"edges"`
				} `json:"sender_list"`
			} `json:"reactions"`
		} `json:"xwa2_newsletters_reaction_sender_list"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return nil, fmt.Errorf("decode newsletter reaction senders response: %w", err)
	}
	if resp.List == nil {
		return nil, fmt.Errorf("newsletter reaction senders response is missing xwa2_newsletters_reaction_sender_list")
	}
	out := make([]*types.NewsletterReactionSenders, 0, len(resp.List.Reactions))
	for _, item := range resp.List.Reactions {
		group := &types.NewsletterReactionSenders{
			ReactionCode: item.ReactionCode,
			Senders:      []types.NewsletterReactionSender{},
		}
		if item.SenderList != nil {
			for _, edge := range item.SenderList.Edges {
				if edge.Node == nil || edge.Node.ID == "" {
					return nil, fmt.Errorf("newsletter reaction sender edge is missing node id")
				}
				senderJID, err := types.ParseJID(edge.Node.ID)
				if err != nil {
					return nil, fmt.Errorf("parse reaction sender JID %q: %w", edge.Node.ID, err)
				}
				group.Senders = append(group.Senders, types.NewsletterReactionSender{
					JID:                  senderJID,
					ProfilePicDirectPath: edge.Node.ProfilePicDirectPath,
				})
			}
		}
		out = append(out, group)
	}
	return out, nil
}

// GetNewsletterQuestionResponsesParams configures a channel question responses query.
type GetNewsletterQuestionResponsesParams struct {
	// Count bounds the responses returned. Zero defaults to 50.
	Count int
	// Before is the pagination cursor from an earlier page.
	Before string
	// Filter optionally restricts responses to contacts, replied, or starred.
	Filter types.NewsletterQuestionResponseFilter
	// SearchQuery optionally filters responses by text (at least 3 characters when set).
	SearchQuery string
}

// GetNewsletterQuestionResponses fetches follower responses to a channel question message.
func (cli *Client) GetNewsletterQuestionResponses(
	ctx context.Context,
	jid types.JID,
	questionServerID types.MessageServerID,
	params *GetNewsletterQuestionResponsesParams,
) ([]*types.NewsletterQuestionResponse, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if questionServerID <= 0 {
		return nil, fmt.Errorf("newsletter question server ID must be positive")
	}
	var p GetNewsletterQuestionResponsesParams
	if params != nil {
		p = *params
	}
	if p.Count < 0 {
		return nil, fmt.Errorf("newsletter question responses count must be non-negative")
	}
	count := p.Count
	if count == 0 {
		count = 50
	}
	attrs := waBinary.Attrs{
		"server_id": questionServerID,
		"count":     count,
	}
	if p.Before != "" {
		attrs["before"] = p.Before
	}
	var children []waBinary.Node
	switch p.Filter {
	case types.NewsletterQuestionResponseFilterAll:
	case types.NewsletterQuestionResponseFilterContacts,
		types.NewsletterQuestionResponseFilterReplied,
		types.NewsletterQuestionResponseFilterStarred:
		children = append(children, waBinary.Node{
			Tag:     "filters",
			Content: []waBinary.Node{{Tag: string(p.Filter)}},
		})
	default:
		return nil, fmt.Errorf("unsupported newsletter question response filter %q", p.Filter)
	}
	if p.SearchQuery != "" {
		if len(p.SearchQuery) < 3 {
			return nil, fmt.Errorf("newsletter question response search query must be at least 3 characters")
		}
		children = append(children, waBinary.Node{
			Tag:   "search",
			Attrs: waBinary.Attrs{"text": p.SearchQuery},
		})
	}
	reqNode := waBinary.Node{
		Tag:   "question_responses",
		Attrs: attrs,
	}
	if len(children) > 0 {
		reqNode.Content = children
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqGet,
		To:        jid,
		Content:   []waBinary.Node{reqNode},
	})
	if err != nil {
		return nil, err
	}
	listNode, ok := resp.GetOptionalChildByTag("question_responses")
	if !ok {
		return nil, &ElementMissingError{Tag: "question_responses", In: "newsletter question responses response"}
	}
	return parseNewsletterQuestionResponses(&listNode, questionServerID, true)
}

// GetMyNewsletterQuestionResponses fetches the current user's own responses to a channel question.
func (cli *Client) GetMyNewsletterQuestionResponses(
	ctx context.Context,
	jid types.JID,
	questionServerID types.MessageServerID,
) ([]*types.NewsletterQuestionResponse, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if questionServerID <= 0 {
		return nil, fmt.Errorf("newsletter question server ID must be positive")
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "newsletter",
		Type:      iqGet,
		To:        jid,
		Content: []waBinary.Node{{
			Tag:   "my_question_responses",
			Attrs: waBinary.Attrs{"server_id": questionServerID},
		}},
	})
	if err != nil {
		return nil, err
	}
	listNode, ok := resp.GetOptionalChildByTag("my_question_responses")
	if !ok {
		return nil, &ElementMissingError{Tag: "my_question_responses", In: "my newsletter question responses response"}
	}
	return parseNewsletterQuestionResponses(&listNode, questionServerID, false)
}

func parseNewsletterQuestionResponses(
	listNode *waBinary.Node,
	expectedQuestionServerID types.MessageServerID,
	requireSender bool,
) ([]*types.NewsletterQuestionResponse, error) {
	lag := listNode.AttrGetter()
	respServerID := types.MessageServerID(lag.Int("server_id"))
	if !lag.OK() || respServerID <= 0 {
		return nil, fmt.Errorf("question responses node has invalid server_id")
	}
	if respServerID != expectedQuestionServerID {
		return nil, fmt.Errorf("question responses server_id %d does not match requested %d", respServerID, expectedQuestionServerID)
	}
	children := listNode.GetChildren()
	out := make([]*types.NewsletterQuestionResponse, 0, len(children))
	for _, child := range children {
		if child.Tag != "question_response" {
			continue
		}
		item, err := parseNewsletterQuestionResponseNode(&child, respServerID, requireSender)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	return out, nil
}

func parseNewsletterQuestionResponseNode(
	node *waBinary.Node,
	questionServerID types.MessageServerID,
	requireSender bool,
) (*types.NewsletterQuestionResponse, error) {
	msgNode, ok := node.GetOptionalChildByTag("message")
	if !ok {
		return nil, &ElementMissingError{Tag: "message", In: "question_response"}
	}
	mag := msgNode.AttrGetter()
	msgID := types.MessageID(mag.String("id"))
	ts := mag.UnixTime("t")
	isSender := mag.OptionalString("is_sender") == "true"
	if !mag.OK() || msgID == "" {
		return nil, fmt.Errorf("question_response message has invalid attributes")
	}
	metaNode, ok := msgNode.GetOptionalChildByTag("meta")
	if !ok {
		return nil, &ElementMissingError{Tag: "meta", In: "question_response message"}
	}
	metaAG := metaNode.AttrGetter()
	respServerID := metaAG.String("response_server_id")
	if !metaAG.OK() || respServerID == "" {
		return nil, fmt.Errorf("question_response meta is missing response_server_id")
	}
	plaintextNode, ok := msgNode.GetOptionalChildByTag("plaintext")
	if !ok {
		return nil, &ElementMissingError{Tag: "plaintext", In: "question_response message"}
	}
	rawPlaintext, ok := plaintextNode.Content.([]byte)
	if !ok {
		return nil, fmt.Errorf("question_response plaintext has unexpected content type %T", plaintextNode.Content)
	}
	decoded := new(waE2E.Message)
	if err := proto.Unmarshal(rawPlaintext, decoded); err != nil {
		return nil, fmt.Errorf("unmarshal question_response plaintext: %w", err)
	}
	text := decoded.GetQuestionResponseMessage().GetText()
	if text == "" {
		return nil, fmt.Errorf("question_response message is missing questionResponseMessage.text")
	}
	item := &types.NewsletterQuestionResponse{
		MessageID:        msgID,
		QuestionServerID: questionServerID,
		ResponseServerID: respServerID,
		Timestamp:        ts,
		IsSender:         isSender,
		Text:             text,
		Message:          decoded,
	}
	if senderNode, ok := node.GetOptionalChildByTag("sender"); ok {
		sag := senderNode.AttrGetter()
		item.SenderLID = sag.OptionalJIDOrEmpty("lid")
		item.SenderNotifyName = sag.OptionalString("notify_name")
		if picNode, ok := senderNode.GetOptionalChildByTag("picture"); ok {
			item.SenderPictureDirectPath = picNode.AttrGetter().OptionalString("direct_path")
		} else if requireSender {
			return nil, &ElementMissingError{Tag: "picture", In: "question_response sender"}
		}
		if !sag.OK() {
			return nil, fmt.Errorf("question_response sender has invalid attributes: %w", sag.Error())
		}
	} else if requireSender {
		return nil, &ElementMissingError{Tag: "sender", In: "question_response"}
	}
	if flagsNode, ok := node.GetOptionalChildByTag("flags"); ok {
		_, item.Replied = flagsNode.GetOptionalChildByTag("replied")
		_, item.Starred = flagsNode.GetOptionalChildByTag("starred")
	}
	if reactionsNode, ok := node.GetOptionalChildByTag("reactions"); ok {
		if reactionNode, ok := reactionsNode.GetOptionalChildByTag("reaction"); ok {
			item.ReactionCode = reactionNode.AttrGetter().OptionalString("code")
		}
	}
	return item, nil
}

func (cli *Client) sendNewsletterMessageAndWaitAck(ctx context.Context, msgID types.MessageID, node waBinary.Node) (*waBinary.Node, error) {
	respChan := cli.waitResponse(msgID)
	data, err := cli.sendNodeAndGetData(ctx, node)
	if err != nil {
		cli.cancelResponse(msgID, respChan)
		return nil, fmt.Errorf("failed to send message node: %w", err)
	}
	var respNode *waBinary.Node
	select {
	case respNode = <-respChan:
	case <-time.After(defaultRequestTimeout):
		cli.cancelResponse(msgID, respChan)
		return nil, ErrMessageTimedOut
	case <-ctx.Done():
		cli.cancelResponse(msgID, respChan)
		return nil, ctx.Err()
	}
	if isDisconnectNode(respNode) {
		respNode, err = cli.retryFrame(ctx, "message send", msgID, data, respNode, 0)
		if err != nil {
			return nil, err
		}
	}
	if errorCode := respNode.AttrGetter().OptionalInt("error"); errorCode != 0 {
		return respNode, fmt.Errorf("%w %d", ErrServerReturnedError, errorCode)
	}
	return respNode, nil
}

// SendNewsletterQuestionResponse publishes a follower's text response to a channel question.
func (cli *Client) SendNewsletterQuestionResponse(
	ctx context.Context,
	jid types.JID,
	questionServerID types.MessageServerID,
	text string,
	messageID types.MessageID,
) (*types.NewsletterQuestionResponseSendResult, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return nil, err
	}
	if questionServerID <= 0 {
		return nil, fmt.Errorf("newsletter question server ID must be positive")
	}
	if strings.TrimSpace(text) == "" {
		return nil, fmt.Errorf("newsletter question response text must not be empty")
	}
	if messageID == "" {
		messageID = cli.GenerateMessageID()
	}
	plaintext, err := proto.Marshal(&waE2E.Message{
		QuestionResponseMessage: &waE2E.QuestionResponseMessage{
			Key: &waCommon.MessageKey{
				RemoteJID: proto.String(jid.String()),
				FromMe:    proto.Bool(true),
				ID:        proto.String(messageID),
			},
			Text: proto.String(text),
		},
	})
	if err != nil {
		return nil, fmt.Errorf("marshal question response message: %w", err)
	}
	ack, err := cli.sendNewsletterMessageAndWaitAck(ctx, messageID, waBinary.Node{
		Tag: "message",
		Attrs: waBinary.Attrs{
			"to":        jid,
			"id":        messageID,
			"server_id": questionServerID,
			"type":      "text",
		},
		Content: []waBinary.Node{
			{
				Tag:   "meta",
				Attrs: waBinary.Attrs{"questiontype": string(types.NewsletterQuestionTypeResponse)},
			},
			{
				Tag:     "plaintext",
				Content: plaintext,
			},
		},
	})
	if err != nil {
		return nil, err
	}
	ag := ack.AttrGetter()
	respServerID := ag.String("response_server_id")
	ts := ag.OptionalUnixTime("t")
	if !ag.OK() || respServerID == "" {
		return nil, fmt.Errorf("question response ack is missing response_server_id")
	}
	return &types.NewsletterQuestionResponseSendResult{
		ID:               messageID,
		ResponseServerID: respServerID,
		Timestamp:        ts,
	}, nil
}

// DeleteMyNewsletterQuestionResponse revokes a follower's own response to a channel question.
func (cli *Client) DeleteMyNewsletterQuestionResponse(
	ctx context.Context,
	jid types.JID,
	questionServerID types.MessageServerID,
	responseServerID string,
	messageID types.MessageID,
) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	if questionServerID <= 0 {
		return fmt.Errorf("newsletter question server ID must be positive")
	}
	if strings.TrimSpace(responseServerID) == "" {
		return fmt.Errorf("newsletter question response_server_id must not be empty")
	}
	if messageID == "" {
		messageID = cli.GenerateMessageID()
	}
	_, err := cli.sendNewsletterMessageAndWaitAck(ctx, messageID, waBinary.Node{
		Tag: "message",
		Attrs: waBinary.Attrs{
			"to":        jid,
			"id":        messageID,
			"server_id": questionServerID,
			"type":      "text",
			"edit":      string(types.EditAttributeSenderRevoke),
		},
		Content: []waBinary.Node{
			{
				Tag: "meta",
				Attrs: waBinary.Attrs{
					"questiontype":       string(types.NewsletterQuestionTypeResponse),
					"response_server_id": responseServerID,
				},
			},
			{Tag: "plaintext"},
		},
	})
	return err
}

// NewsletterSendQuestionResponseReaction reacts to or removes a reaction from a channel question response.
// Pass an empty reaction to revoke an earlier reaction, or types.NewsletterQuestionResponseLikeReaction ("like") to like it.
func (cli *Client) NewsletterSendQuestionResponseReaction(
	ctx context.Context,
	jid types.JID,
	questionServerID types.MessageServerID,
	responseServerID string,
	reaction string,
	messageID types.MessageID,
) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	if questionServerID <= 0 {
		return fmt.Errorf("newsletter question server ID must be positive")
	}
	if strings.TrimSpace(responseServerID) == "" {
		return fmt.Errorf("newsletter question response_server_id must not be empty")
	}
	if messageID == "" {
		messageID = cli.GenerateMessageID()
	}
	msgAttrs := waBinary.Attrs{
		"to":        jid,
		"id":        messageID,
		"server_id": questionServerID,
		"type":      "reaction",
	}
	reactionAttrs := waBinary.Attrs{}
	if reaction != "" {
		reactionAttrs["code"] = reaction
	} else {
		msgAttrs["edit"] = string(types.EditAttributeSenderRevoke)
	}
	_, err := cli.sendNewsletterMessageAndWaitAck(ctx, messageID, waBinary.Node{
		Tag:   "message",
		Attrs: msgAttrs,
		Content: []waBinary.Node{
			{
				Tag: "meta",
				Attrs: waBinary.Attrs{
					"questiontype":       string(types.NewsletterQuestionTypeResponse),
					"response_server_id": responseServerID,
				},
			},
			{
				Tag:   "reaction",
				Attrs: reactionAttrs,
			},
		},
	})
	return err
}

type newsletterQuestionResponseStateUpdateVariables struct {
	NewsletterID     string                                `json:"newsletter_id"`
	ServerID         string                                `json:"server_id"`
	ResponseServerID string                                `json:"response_server_id"`
	State            types.NewsletterQuestionResponseState `json:"state"`
}

// UpdateNewsletterQuestionResponseState updates a question response's moderation/star state (HIDE, UNHIDE, STAR, UNSTAR).
func (cli *Client) UpdateNewsletterQuestionResponseState(
	ctx context.Context,
	jid types.JID,
	questionServerID types.MessageServerID,
	responseServerID string,
	state types.NewsletterQuestionResponseState,
) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	if questionServerID <= 0 {
		return fmt.Errorf("newsletter question server ID must be positive")
	}
	if strings.TrimSpace(responseServerID) == "" {
		return fmt.Errorf("newsletter question response_server_id must not be empty")
	}
	switch state {
	case types.NewsletterQuestionResponseStateHide,
		types.NewsletterQuestionResponseStateUnhide,
		types.NewsletterQuestionResponseStateStar,
		types.NewsletterQuestionResponseStateUnstar:
	default:
		return fmt.Errorf("unsupported newsletter question response state %q", state)
	}
	binding, ok := mex.Lookup(mex.NewsletterQuestionResponseStateUpdate)
	if !ok {
		return fmt.Errorf("missing NewsletterQuestionResponseStateUpdate MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterQuestionResponseStateUpdateVariables{
		NewsletterID:     jid.String(),
		ServerID:         strconv.Itoa(questionServerID),
		ResponseServerID: responseServerID,
		State:            state,
	})
	if err != nil {
		return fmt.Errorf("update newsletter question response state: %w", err)
	}
	var resp struct {
		Result *struct {
			ID string `json:"id"`
		} `json:"xwa2_newsletter_question_response_state_update"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter question response state update response: %w", err)
	}
	if resp.Result == nil || resp.Result.ID == "" {
		return fmt.Errorf("newsletter question response state update response is missing id")
	}
	return nil
}

type newsletterLabelVariables struct {
	NewsletterID string                           `json:"newsletter_id"`
	ServerID     string                           `json:"server_id"`
	MessageType  types.NewsletterLabelMessageType `json:"message_type"`
}

func normalizeNewsletterLabelMessageType(mt types.NewsletterLabelMessageType) (types.NewsletterLabelMessageType, error) {
	if mt == "" {
		return types.NewsletterLabelMessageTypeMessage, nil
	}
	switch mt {
	case types.NewsletterLabelMessageTypeMessage, types.NewsletterLabelMessageTypeStatus:
		return mt, nil
	default:
		return "", fmt.Errorf("unsupported newsletter label message type %q", mt)
	}
}

// LabelNewsletterAIContent adds the self-disclosed AI-content label to a published channel message or status.
func (cli *Client) LabelNewsletterAIContent(
	ctx context.Context,
	jid types.JID,
	serverID types.MessageServerID,
	messageType types.NewsletterLabelMessageType,
) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	if serverID <= 0 {
		return fmt.Errorf("newsletter message server ID must be positive")
	}
	mt, err := normalizeNewsletterLabelMessageType(messageType)
	if err != nil {
		return err
	}
	binding, ok := mex.Lookup(mex.NewsletterLabelAIContent)
	if !ok {
		return fmt.Errorf("missing NewsletterLabelAIContent MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterLabelVariables{
		NewsletterID: jid.String(),
		ServerID:     strconv.Itoa(serverID),
		MessageType:  mt,
	})
	if err != nil {
		return fmt.Errorf("label newsletter AI content: %w", err)
	}
	var resp struct {
		Result *struct {
			ID string `json:"id"`
		} `json:"xwa2_newsletter_label_ai_content"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter AI content label response: %w", err)
	}
	if resp.Result == nil || resp.Result.ID == "" {
		return fmt.Errorf("newsletter AI content label response is missing id")
	}
	return nil
}

// AddNewsletterPaidPartnershipLabel adds the paid-partnership disclosure label to a published channel message or status.
func (cli *Client) AddNewsletterPaidPartnershipLabel(
	ctx context.Context,
	jid types.JID,
	serverID types.MessageServerID,
	messageType types.NewsletterLabelMessageType,
) error {
	if cli == nil {
		return ErrClientIsNil
	}
	if err := validateNewsletterJID(jid); err != nil {
		return err
	}
	if serverID <= 0 {
		return fmt.Errorf("newsletter message server ID must be positive")
	}
	mt, err := normalizeNewsletterLabelMessageType(messageType)
	if err != nil {
		return err
	}
	binding, ok := mex.Lookup(mex.NewsletterAddPaidPartnershipLabel)
	if !ok {
		return fmt.Errorf("missing NewsletterAddPaidPartnershipLabel MEX binding")
	}
	data, err := cli.sendMexIQ(ctx, binding.DocumentID, newsletterLabelVariables{
		NewsletterID: jid.String(),
		ServerID:     strconv.Itoa(serverID),
		MessageType:  mt,
	})
	if err != nil {
		return fmt.Errorf("add newsletter paid partnership label: %w", err)
	}
	var resp struct {
		Result *struct {
			ID string `json:"id"`
		} `json:"xwa2_newsletter_label_paid_partnership"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return fmt.Errorf("decode newsletter paid partnership label response: %w", err)
	}
	if resp.Result == nil || resp.Result.ID == "" {
		return fmt.Errorf("newsletter paid partnership label response is missing id")
	}
	return nil
}
