// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"bytes"
	"compress/zlib"
	"context"
	"fmt"
	"io"
	"slices"
	"time"

	"go.mau.fi/util/random"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/proto/waGroupHistory"
	"github.com/polymorfa/hypermeow/proto/waWeb"
	"github.com/polymorfa/hypermeow/types"
)

const (
	maxGroupHistoryAge         = 30 * 24 * time.Hour
	maxGroupHistoryMessages    = 100
	maxGroupHistoryDecodedSize = 32 << 20
)

// SendGroupHistory sends selected group history to new members, then posts a
// group notice. Pass the messages in newest-first order, with their original
// group keys, participants and timestamps. The caller selects shareable
// messages and verifies when each recipient joined.
//
// If sending the notice fails after the bundle is acknowledged, both the bundle
// response and the notice error are returned. The bundle may already be visible.
func (cli *Client) SendGroupHistory(ctx context.Context, group types.JID, receivers []types.JID, messages []*waWeb.WebMessageInfo) (SendResponse, error) {
	if cli == nil {
		return SendResponse{}, ErrClientIsNil
	}
	if cli.isShadow() {
		return SendResponse{}, ErrShadowGroupUnsupported
	}
	if cli.isRemoteSignal() {
		return SendResponse{}, ErrRemoteSignalUnsupported
	}
	if cli.getOwnID().IsEmpty() {
		return SendResponse{}, ErrNotLoggedIn
	}
	if group.Server != types.GroupServer || group.User == "" || group != group.ToNonAD() || len(receivers) == 0 {
		return SendResponse{}, fmt.Errorf("group history requires a group and at least one recipient")
	}
	now := time.Now()
	history, oldest, err := prepareGroupHistory(group, messages, now)
	if err != nil {
		return SendResponse{}, err
	}
	info, err := cli.GetGroupInfo(ctx, group)
	if err != nil {
		return SendResponse{}, fmt.Errorf("get group history participants: %w", err)
	}
	recipientJIDs, err := groupHistoryRecipients(info, cli.getOwnID().ToNonAD(), cli.getOwnLID().ToNonAD(), receivers)
	if err != nil {
		return SendResponse{}, err
	}
	plaintext, err := encodeGroupHistory(history)
	if err != nil {
		return SendResponse{}, err
	}
	upload, err := cli.Upload(ctx, plaintext, MediaGroupHistory)
	if err != nil {
		return SendResponse{}, fmt.Errorf("upload group history: %w", err)
	}
	bundle, notice := buildGroupHistoryMessages(upload, now.Unix(), recipientJIDs, len(messages), oldest)
	resp, err := cli.SendMessage(ctx, group, bundle)
	if err != nil {
		return resp, fmt.Errorf("send group history bundle: %w", err)
	}
	if _, err = cli.SendMessage(ctx, group, notice); err != nil {
		return resp, fmt.Errorf("send group history notice after bundle %s: %w", resp.ID, err)
	}
	return resp, nil
}

func prepareGroupHistory(group types.JID, messages []*waWeb.WebMessageInfo, now time.Time) (*waGroupHistory.GroupHistory, int64, error) {
	if len(messages) < 1 || len(messages) > maxGroupHistoryMessages {
		return nil, 0, fmt.Errorf("group history requires 1 to %d messages", maxGroupHistoryMessages)
	}
	groupJID := group.String()
	oldest := now.Unix()
	oldestAllowed := uint64(now.Add(-maxGroupHistoryAge).Unix())
	seen := make(map[string]struct{}, len(messages))
	for i, message := range messages {
		key, body, timestamp := message.GetKey(), message.GetMessage(), message.GetMessageTimestamp()
		if key.GetRemoteJID() != groupJID || key.GetID() == "" || body == nil {
			return nil, 0, fmt.Errorf("group history message %d must have a message and an original key for %s", i, group)
		}
		if timestamp > uint64(oldest) || timestamp < oldestAllowed {
			return nil, 0, fmt.Errorf("group history message %d is outside the last 30 days or out of order", i)
		}
		if _, exists := seen[key.GetID()]; exists {
			return nil, 0, fmt.Errorf("duplicate group history message at index %d", i)
		}
		if body.DeviceSentMessage != nil || body.ViewOnceMessage != nil || body.ViewOnceMessageV2 != nil || body.ViewOnceMessageV2Extension != nil ||
			body.EphemeralMessage != nil || message.GetEphemeralDuration() != 0 ||
			body.MessageHistoryBundle != nil || body.MessageHistoryNotice != nil ||
			body.ConditionalRevealMessage != nil {
			return nil, 0, fmt.Errorf("group history message %d has an unsupported message type", i)
		}
		seen[key.GetID()] = struct{}{}
		oldest = int64(timestamp)
	}
	return &waGroupHistory.GroupHistory{Messages: messages}, oldest, nil
}

func groupHistoryRecipients(info *types.GroupInfo, ownPN, ownLID types.JID, requested []types.JID) ([]string, error) {
	if info.IsParent || info.Suspended {
		return nil, fmt.Errorf("group history is unavailable in this group")
	}
	addresses := make(map[types.JID]types.JID, len(info.Participants))
	var canShare bool
	for _, member := range info.Participants {
		primary := member.JID.ToNonAD()
		if !isGroupHistoryUser(primary) {
			continue
		}
		if primary == ownPN || primary == ownLID {
			canShare = member.IsAdmin || member.IsSuperAdmin ||
				(!info.IsAnnounce && info.MemberShareGroupHistoryMode == types.GroupMemberShareGroupHistoryModeAllMember)
			continue
		}
		for _, jid := range []types.JID{primary, member.PhoneNumber.ToNonAD(), member.LID.ToNonAD()} {
			if isGroupHistoryUser(jid) {
				addresses[jid] = primary
			}
		}
	}
	if !canShare {
		return nil, ErrNoPermissionInGroup
	}

	seen := make(map[types.JID]struct{}, len(requested))
	result := make([]string, 0, len(requested))
	for _, jid := range requested {
		primary, ok := addresses[jid]
		if !ok {
			return nil, fmt.Errorf("group history recipient %s is not an eligible group member", jid)
		}
		if _, duplicate := seen[primary]; !duplicate {
			seen[primary] = struct{}{}
			result = append(result, primary.String())
		}
	}
	return result, nil
}

func isGroupHistoryUser(jid types.JID) bool {
	return jid.User != "" && (jid.Server == types.DefaultUserServer || jid.Server == types.HiddenUserServer) && !jid.IsBot()
}

func encodeGroupHistory(history *waGroupHistory.GroupHistory) ([]byte, error) {
	if proto.Size(history) > maxGroupHistoryDecodedSize {
		return nil, fmt.Errorf("group history exceeds %d bytes before compression", maxGroupHistoryDecodedSize)
	}
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(history)
	if err != nil {
		return nil, fmt.Errorf("encode group history: %w", err)
	}
	var compressed bytes.Buffer
	writer := zlib.NewWriter(&compressed)
	if _, err = writer.Write(encoded); err != nil {
		return nil, err
	}
	if err = writer.Close(); err != nil {
		return nil, err
	}
	return compressed.Bytes(), nil
}

// DownloadGroupHistory downloads, authenticates, decompresses and decodes a
// received history bundle. The caller decides how to store or display it.
func (cli *Client) DownloadGroupHistory(ctx context.Context, bundle *waE2E.MessageHistoryBundle) (*waGroupHistory.GroupHistory, error) {
	if len(bundle.GetMediaKey()) != 32 || len(bundle.GetFileEncSHA256()) != 32 || len(bundle.GetFileSHA256()) != 32 {
		return nil, fmt.Errorf("group history media is missing its key or hashes")
	}
	compressed, err := cli.Download(ctx, bundle)
	if err != nil {
		return nil, err
	}
	return decodeGroupHistory(compressed)
}

func decodeGroupHistory(compressed []byte) (*waGroupHistory.GroupHistory, error) {
	reader, err := zlib.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return nil, fmt.Errorf("open group history zlib stream: %w", err)
	}
	defer reader.Close()
	encoded, err := io.ReadAll(io.LimitReader(reader, maxGroupHistoryDecodedSize+1))
	if err != nil {
		return nil, fmt.Errorf("decompress group history: %w", err)
	}
	if len(encoded) > maxGroupHistoryDecodedSize {
		return nil, fmt.Errorf("group history exceeds %d bytes after decompression", maxGroupHistoryDecodedSize)
	}
	var history waGroupHistory.GroupHistory
	if err = proto.Unmarshal(encoded, &history); err != nil {
		return nil, fmt.Errorf("decode group history: %w", err)
	}
	return &history, nil
}

func buildGroupHistoryMessages(upload UploadResponse, keyTimestamp int64, receivers []string, count int, oldest int64) (*waE2E.Message, *waE2E.Message) {
	metadata := &waE2E.MessageHistoryMetadata{
		HistoryReceivers:               slices.Clone(receivers),
		MessageCount:                   new(int64(count)),
		OldestMessageTimestampInWindow: new(oldest),
	}
	bundleMetadata := proto.CloneOf(metadata)
	bundleMetadata.OldestMessageTimestampInBundle = new(oldest)
	return &waE2E.Message{
			MessageHistoryBundle: &waE2E.MessageHistoryBundle{
				Mimetype:               new("application/protobuf"),
				DirectPath:             new(upload.DirectPath),
				FileSHA256:             upload.FileSHA256,
				FileEncSHA256:          upload.FileEncSHA256,
				MediaKey:               upload.MediaKey,
				MediaKeyTimestamp:      new(keyTimestamp),
				MessageHistoryMetadata: bundleMetadata,
			},
			MessageContextInfo: &waE2E.MessageContextInfo{MessageSecret: random.Bytes(32)},
		}, &waE2E.Message{
			MessageHistoryNotice: &waE2E.MessageHistoryNotice{MessageHistoryMetadata: metadata},
		}
}

// groupHistoryFanout uses only addresses in the current group membership
// snapshot, plus the sender's own account for companion-device synchronization.
func groupHistoryFanout(receivers []string, members []types.JID, sender types.JID) ([]types.JID, error) {
	if len(receivers) == 0 || !isGroupHistoryUser(sender.ToNonAD()) {
		return nil, fmt.Errorf("group history has no recipients or sender")
	}
	fanout := make([]types.JID, 0, len(receivers)+1)
	for _, receiver := range receivers {
		jid, err := types.ParseJID(receiver)
		if err != nil || !isGroupHistoryUser(jid) || jid != jid.ToNonAD() ||
			jid == sender.ToNonAD() || !slices.Contains(members, jid) {
			return nil, fmt.Errorf("invalid group history fanout recipient %q", receiver)
		}
		if !slices.Contains(fanout, jid) {
			fanout = append(fanout, jid)
		}
	}
	return append(fanout, sender.ToNonAD()), nil
}

func (cli *Client) sendGroupHistoryBundle(ctx context.Context, ownID, group types.JID, members []types.JID, id types.MessageID, message *waE2E.Message, timings *MessageDebugTimings, extraParams nodeExtraParams) (string, []byte, error) {
	receivers := message.GetMessageHistoryBundle().GetMessageHistoryMetadata().GetHistoryReceivers()
	fanout, err := groupHistoryFanout(receivers, members, ownID)
	if err != nil {
		return "", nil, err
	}
	start := time.Now()
	plaintext, dsmPlaintext, err := marshalMessageWithDSM(group, message, true)
	timings.Marshal = time.Since(start)
	if err != nil {
		return "", nil, err
	}
	extraParams.groupHistoryFanout = true
	if extraParams.addressingMode == "" {
		extraParams.addressingMode = types.AddressingModePN
	}
	node, _, err := cli.prepareMessageNode(ctx, group, id, message, fanout, plaintext, dsmPlaintext, timings, extraParams)
	if err != nil {
		return "", nil, err
	}
	node.Content = append(node.GetChildren(), waBinary.Node{
		Tag:   "enc",
		Attrs: waBinary.Attrs{"v": "2", "type": "skmsg", "mediatype": "group_history"},
	})
	start = time.Now()
	data, err := cli.sendNodeAndGetData(ctx, *node)
	timings.Send = time.Since(start)
	return "", data, err
}
