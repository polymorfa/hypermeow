// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.mau.fi/util/random"

	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

// SendComment sends an encrypted text comment on a community announcement.
// The parent message secret and the author's LID must be available locally.
func (cli *Client) SendComment(ctx context.Context, parent *types.MessageInfo, text string) (SendResponse, error) {
	if cli == nil {
		return SendResponse{}, ErrClientIsNil
	}
	if cli.getOwnLID().IsEmpty() {
		return SendResponse{}, ErrNotLoggedIn
	}
	if parent == nil || parent.Chat.Server != types.GroupServer || !validMessageJID(parent.Chat) || !validStanzaID(parent.ID) || !validMessageUser(parent.Sender) || parent.MsgMetaInfo.ThreadMessageID != "" || strings.TrimSpace(text) == "" {
		return SendResponse{}, errors.New("invalid announcement or comment")
	}
	if cli.Store.MsgSecrets == nil {
		return SendResponse{}, ErrOriginalMessageSecretNotFound
	}
	group, err := cli.getCachedGroupData(ctx, parent.Chat)
	if err != nil {
		return SendResponse{}, err
	}
	if group == nil || !group.CommunityAnnouncementGroup {
		return SendResponse{}, errors.New("comments require a community announcement group")
	}
	root := *parent
	root.Sender = root.Sender.ToNonAD()
	msg, err := cli.EncryptComment(ctx, &root, &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: new(text)}})
	if err != nil {
		return SendResponse{}, err
	}
	lid, err := commentAuthorLID(ctx, cli, root.Chat, msg.EncCommentMessage.TargetMessageKey)
	if err != nil {
		return SendResponse{}, err
	}
	msg.MessageContextInfo = &waE2E.MessageContextInfo{MessageSecret: random.Bytes(32)}
	return cli.SendMessage(ctx, root.Chat, msg, SendRequestExtra{Meta: &types.MsgMetaInfo{ThreadMessageID: root.ID, ThreadMessageSenderJID: lid}})
}

// The target key retains the author's original address, but the thread
// attribute always uses a LID, including when replaying a cached protobuf.
func commentAuthorLID(ctx context.Context, cli *Client, chat types.JID, key *waCommon.MessageKey) (types.JID, error) {
	if chat.Server != types.GroupServer || !validStanzaID(key.GetID()) || key.GetRemoteJID() != chat.String() {
		return types.EmptyJID, errors.New("invalid comment target")
	}
	sender, err := types.ParseJID(key.GetParticipant())
	if err != nil || !validMessageJID(sender) || sender.ToNonAD().String() != key.GetParticipant() {
		return types.EmptyJID, errors.New("invalid comment author")
	}
	if sender.Server == types.DefaultUserServer {
		if sender == cli.getOwnID().ToNonAD() {
			sender = cli.getOwnLID()
		} else if cli.Store.LIDs != nil {
			sender, err = cli.Store.LIDs.GetLIDForPN(ctx, sender)
			if err != nil {
				return types.EmptyJID, fmt.Errorf("get comment author LID: %w", err)
			}
		}
	}
	if sender.Server != types.HiddenUserServer || !validMessageJID(sender) {
		return types.EmptyJID, errors.New("missing comment author LID")
	}
	return sender.ToNonAD(), nil
}
