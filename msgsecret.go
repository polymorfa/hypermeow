// Copyright (c) 2022 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/random"
	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waAICommon"
	"github.com/polymorfa/hypermeow/proto/waCommon"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/gcmutil"
	"github.com/polymorfa/hypermeow/util/hkdfutil"
)

type MsgSecretType string

const (
	EncSecretPollVote      MsgSecretType = "Poll Vote"
	EncSecretReaction      MsgSecretType = "Enc Reaction"
	EncSecretComment       MsgSecretType = "Enc Comment"
	EncSecretReportToken   MsgSecretType = "Report Token"
	EncSecretEventResponse MsgSecretType = "Event Response"
	EncSecretEventEdit     MsgSecretType = "Event Edit"
	EncSecretMessageEdit   MsgSecretType = "Message Edit"
	EncSecretPollEdit      MsgSecretType = "Poll Edit"
	EncSecretPollAddOption MsgSecretType = "Poll Add Option"
	EncSecretBotMsg        MsgSecretType = "Bot Message"
)

func applyBotMessageHKDF(messageSecret []byte) []byte {
	return hkdfutil.SHA256(messageSecret, nil, []byte(EncSecretBotMsg), 32)
}

func (cli *Client) encryptWASAMessage(ctx context.Context, bot types.JID, id types.MessageID, msg *waE2E.Message) ([]byte, error) {
	if msg.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_REQUEST_WELCOME_MESSAGE {
		return proto.Marshal(msg)
	}
	if cli.Store.ChatSettings == nil {
		return nil, fmt.Errorf("chat settings store is required for WASA messages")
	}
	rootID, err := cli.Store.ChatSettings.GetWASARootSecretID(ctx, bot)
	if err != nil {
		return nil, fmt.Errorf("failed to get WASA root secret ID: %w", err)
	}
	if rootID == "" {
		return nil, fmt.Errorf("no active WASA root secret for %s", bot)
	}
	ownLID := cli.getOwnLID().ToNonAD()
	if ownLID.IsEmpty() {
		return nil, fmt.Errorf("own LID not available for WASA message")
	}
	secret, _, err := cli.Store.MsgSecrets.GetMessageSecret(ctx, bot, ownLID, rootID)
	if err != nil {
		return nil, fmt.Errorf("failed to get WASA root secret: %w", err)
	}
	if len(secret) != 32 {
		return nil, fmt.Errorf("invalid WASA root secret for %s", bot)
	}
	msg = proto.Clone(msg).(*waE2E.Message)
	if document := msg.GetDocumentWithCaptionMessage().GetMessage().GetDocumentMessage(); document != nil {
		msg.DocumentMessage = document
		msg.DocumentWithCaptionMessage = nil
	}
	if msg.MessageContextInfo == nil {
		msg.MessageContextInfo = &waE2E.MessageContextInfo{}
	}
	if msg.MessageContextInfo.BotMetadata == nil {
		msg.MessageContextInfo.BotMetadata = &waAICommon.BotMetadata{}
	}
	msg.MessageContextInfo.BotMetadata.CapabilityMetadata = &waAICommon.BotCapabilityMetadata{}
	plaintext, err := proto.Marshal(msg)
	if err != nil {
		return nil, err
	}
	key := hkdfutil.SHA256(applyBotMessageHKDF(secret), nil, []byte(string(id)+ownLID.String()+bot.String()), 32)
	iv := random.Bytes(12)
	additionalData := append(append([]byte(id), 0), []byte(ownLID.String())...)
	ciphertext, err := gcmutil.Encrypt(key, iv, plaintext, additionalData)
	if err != nil {
		return nil, err
	}
	return proto.Marshal(&waE2E.Message{SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
		TargetMessageKey: &waCommon.MessageKey{
			RemoteJID: new(bot.String()),
			FromMe:    new(true),
			ID:        new(rootID),
		},
		EncPayload: ciphertext,
		EncIV:      iv,
	}})
}

func generateMsgSecretKey(
	modificationType MsgSecretType, modificationSender types.JID,
	origMsgID types.MessageID, origMsgSender types.JID, origMsgSecret []byte,
) ([]byte, []byte) {
	origMsgSenderStr := origMsgSender.ToNonAD().String()
	modificationSenderStr := modificationSender.ToNonAD().String()

	useCaseSecret := make([]byte, 0, len(origMsgID)+len(origMsgSenderStr)+len(modificationSenderStr)+len(modificationType))
	useCaseSecret = append(useCaseSecret, origMsgID...)
	useCaseSecret = append(useCaseSecret, origMsgSenderStr...)
	useCaseSecret = append(useCaseSecret, modificationSenderStr...)
	useCaseSecret = append(useCaseSecret, modificationType...)

	secretKey := hkdfutil.SHA256(origMsgSecret, nil, useCaseSecret, 32)
	var additionalData []byte
	switch modificationType {
	case EncSecretPollVote, EncSecretEventResponse, "":
		additionalData = fmt.Appendf(nil, "%s\x00%s", origMsgID, modificationSenderStr)
	}

	return secretKey, additionalData
}

func getOrigSenderFromKey(msg *events.Message, key *waCommon.MessageKey) (types.JID, error) {
	if key.GetFromMe() {
		// fromMe always means the poll and vote were sent by the same user
		// TODO this is wrong if the message key used @s.whatsapp.net, but the new event is from @lid
		return msg.Info.Sender, nil
	} else if msg.Info.Chat.Server == types.DefaultUserServer || msg.Info.Chat.Server == types.HiddenUserServer {
		sender, err := types.ParseJID(key.GetRemoteJID())
		if err != nil {
			return types.EmptyJID, fmt.Errorf("failed to parse JID %q of original message sender: %w", key.GetRemoteJID(), err)
		}
		return sender, nil
	} else {
		sender, err := types.ParseJID(key.GetParticipant())
		if sender.Server != types.DefaultUserServer && sender.Server != types.HiddenUserServer {
			err = fmt.Errorf("unexpected server")
		}
		if err != nil {
			return types.EmptyJID, fmt.Errorf("failed to parse JID %q of original message sender: %w", key.GetParticipant(), err)
		}
		return sender, nil
	}
}

type messageEncryptedSecret interface {
	GetEncIV() []byte
	GetEncPayload() []byte
}

func appendUniqueNonADJID(dst []types.JID, jid types.JID) []types.JID {
	if jid.IsEmpty() {
		return dst
	}
	nonAD := jid.ToNonAD()
	for _, existing := range dst {
		if existing == nonAD {
			return dst
		}
	}
	return append(dst, nonAD)
}

func (cli *Client) alternateUserJID(ctx context.Context, jid types.JID) types.JID {
	nonAD := jid.ToNonAD()
	if nonAD.IsEmpty() || cli.Store == nil {
		return types.EmptyJID
	}
	if nonAD == cli.getOwnID().ToNonAD() || nonAD == cli.getOwnLID().ToNonAD() {
		if nonAD.Server == types.DefaultUserServer {
			return cli.getOwnLID().ToNonAD()
		}
		if nonAD.Server == types.HiddenUserServer {
			return cli.getOwnID().ToNonAD()
		}
	}
	if cli.Store.LIDs == nil {
		return types.EmptyJID
	}
	switch nonAD.Server {
	case types.DefaultUserServer:
		alt, err := cli.Store.LIDs.GetLIDForPN(ctx, nonAD)
		if err == nil {
			return alt.ToNonAD()
		}
	case types.HiddenUserServer:
		alt, err := cli.Store.LIDs.GetPNForLID(ctx, nonAD)
		if err == nil {
			return alt.ToNonAD()
		}
	}
	return types.EmptyJID
}

func (cli *Client) decryptMsgSecret(ctx context.Context, msg *events.Message, useCase MsgSecretType, encrypted messageEncryptedSecret, origMsgKey *waCommon.MessageKey) ([]byte, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	origSender, err := getOrigSenderFromKey(msg, origMsgKey)
	if err != nil {
		return nil, err
	}
	baseEncKey, storedOrigSender, err := cli.Store.MsgSecrets.GetMessageSecret(ctx, msg.Info.Chat, origSender, origMsgKey.GetID())
	if err != nil {
		return nil, fmt.Errorf("failed to get original message secret key: %w", err)
	}
	if baseEncKey == nil {
		return nil, ErrOriginalMessageSecretNotFound
	}
	secretKey, additionalData := generateMsgSecretKey(useCase, msg.Info.Sender, origMsgKey.GetID(), origSender, baseEncKey)
	plaintext, err := gcmutil.Decrypt(secretKey, encrypted.GetEncIV(), encrypted.GetEncPayload(), additionalData)
	if err == nil {
		zerolog.Ctx(ctx).Debug().
			Str("orig_message_id", origMsgKey.GetID()).
			Str("secret_message_id", msg.Info.ID).
			Stringer("stored_orig_sender", storedOrigSender).
			Stringer("key_orig_sender", origSender).
			Msg("Decrypted message secret without fallback")
		return plaintext, nil
	}
	if !strings.Contains(err.Error(), "message authentication failed") {
		return nil, fmt.Errorf("failed to decrypt secret message: %w", err)
	}

	// Mirror WAWebAddonEncryption.decryptAddOn: try LID and PN counterparts for
	// both the original sender and the modification sender after LID migration.
	origSenderNonAD := origSender.ToNonAD()
	modSenderNonAD := msg.Info.Sender.ToNonAD()
	origSenderOptions := appendUniqueNonADJID(nil, origSenderNonAD)
	origSenderOptions = appendUniqueNonADJID(origSenderOptions, storedOrigSender)
	if origMsgKey.GetFromMe() {
		origSenderOptions = appendUniqueNonADJID(origSenderOptions, msg.Info.SenderAlt)
	}
	origSenderOptions = appendUniqueNonADJID(origSenderOptions, cli.alternateUserJID(ctx, origSenderNonAD))

	modSenderOptions := appendUniqueNonADJID(nil, modSenderNonAD)
	modSenderOptions = appendUniqueNonADJID(modSenderOptions, msg.Info.SenderAlt)
	modSenderOptions = appendUniqueNonADJID(modSenderOptions, cli.alternateUserJID(ctx, modSenderNonAD))

	for _, origOpt := range origSenderOptions {
		for _, modOpt := range modSenderOptions {
			if origOpt == origSenderNonAD && modOpt == modSenderNonAD {
				continue
			}
			secretKey, additionalData = generateMsgSecretKey(useCase, modOpt, origMsgKey.GetID(), origOpt, baseEncKey)
			plaintext, err = gcmutil.Decrypt(secretKey, encrypted.GetEncIV(), encrypted.GetEncPayload(), additionalData)
			if err == nil {
				zerolog.Ctx(ctx).Debug().
					Str("orig_message_id", origMsgKey.GetID()).
					Str("secret_message_id", msg.Info.ID).
					Stringer("orig_sender", origOpt).
					Stringer("mod_sender", modOpt).
					Msg("Decrypted message secret with alternate sender fallback")
				return plaintext, nil
			}
			if !strings.Contains(err.Error(), "message authentication failed") {
				return nil, fmt.Errorf("failed to decrypt secret message: %w", err)
			}
		}
	}
	return nil, fmt.Errorf("failed to decrypt secret message: %w (sender: %s/%s, orig sender: %s and %s)", err, msg.Info.Sender, msg.Info.SenderAlt, origSender, storedOrigSender)
}

func (cli *Client) encryptMsgSecret(ctx context.Context, ownID, chat, origSender types.JID, origMsgID types.MessageID, useCase MsgSecretType, plaintext []byte) (ciphertext, iv []byte, err error) {
	if cli == nil {
		return nil, nil, ErrClientIsNil
	} else if ownID.IsEmpty() {
		return nil, nil, ErrNotLoggedIn
	}

	baseEncKey, origSender, err := cli.Store.MsgSecrets.GetMessageSecret(ctx, chat, origSender, origMsgID)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get original message secret key: %w", err)
	} else if baseEncKey == nil {
		return nil, nil, ErrOriginalMessageSecretNotFound
	}
	secretKey, additionalData := generateMsgSecretKey(useCase, ownID, origMsgID, origSender, baseEncKey)

	iv = random.Bytes(12)
	ciphertext, err = gcmutil.Encrypt(secretKey, iv, plaintext, additionalData)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to encrypt secret message: %w", err)
	}
	return ciphertext, iv, nil
}

func (cli *Client) decryptBotMessage(ctx context.Context, messageSecret []byte, msMsg messageEncryptedSecret, messageID types.MessageID, targetSenderJID types.JID, info *types.MessageInfo) ([]byte, error) {
	newKey, additionalData := generateMsgSecretKey("", info.Sender, messageID, targetSenderJID, applyBotMessageHKDF(messageSecret))

	plaintext, err := gcmutil.Decrypt(newKey, msMsg.GetEncIV(), msMsg.GetEncPayload(), additionalData)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt secret message: %w", err)
	}

	return plaintext, nil
}

// DecryptReaction decrypts a reaction message in a community announcement group.
//
//	if evt.Message.GetEncReactionMessage() != nil {
//		reaction, err := cli.DecryptReaction(evt)
//		if err != nil {
//			fmt.Println(":(", err)
//			return
//		}
//		fmt.Printf("Reaction message: %+v\n", reaction)
//	}
func (cli *Client) DecryptReaction(ctx context.Context, reaction *events.Message) (*waE2E.ReactionMessage, error) {
	encReaction := reaction.Message.GetEncReactionMessage()
	if encReaction == nil {
		return nil, ErrNotEncryptedReactionMessage
	}
	plaintext, err := cli.decryptMsgSecret(ctx, reaction, EncSecretReaction, encReaction, encReaction.GetTargetMessageKey())
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt reaction: %w", err)
	}
	var msg waE2E.ReactionMessage
	err = proto.Unmarshal(plaintext, &msg)
	if err != nil {
		return nil, fmt.Errorf("failed to decode reaction protobuf: %w", err)
	}
	return &msg, nil
}

// DecryptComment decrypts a reply/comment message in a community announcement group.
//
//	if evt.Message.GetEncCommentMessage() != nil {
//		comment, err := cli.DecryptComment(evt)
//		if err != nil {
//			fmt.Println(":(", err)
//			return
//		}
//		fmt.Printf("Comment message: %+v\n", comment)
//	}
func (cli *Client) DecryptComment(ctx context.Context, comment *events.Message) (*waE2E.Message, error) {
	encComment := comment.Message.GetEncCommentMessage()
	if encComment == nil {
		return nil, ErrNotEncryptedCommentMessage
	}
	plaintext, err := cli.decryptMsgSecret(ctx, comment, EncSecretComment, encComment, encComment.GetTargetMessageKey())
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt comment: %w", err)
	}
	var msg waE2E.Message
	err = proto.Unmarshal(plaintext, &msg)
	if err != nil {
		return nil, fmt.Errorf("failed to decode comment protobuf: %w", err)
	}
	return &msg, nil
}

// DecryptPollVote decrypts a poll update message. The vote itself includes SHA-256 hashes of the selected options.
//
//	if evt.Message.GetPollUpdateMessage() != nil {
//		pollVote, err := cli.DecryptPollVote(evt)
//		if err != nil {
//			fmt.Println(":(", err)
//			return
//		}
//		fmt.Println("Selected hashes:")
//		for _, hash := range pollVote.GetSelectedOptions() {
//			fmt.Printf("- %X\n", hash)
//		}
//	}
func (cli *Client) DecryptPollVote(ctx context.Context, vote *events.Message) (*waE2E.PollVoteMessage, error) {
	pollUpdate := vote.Message.GetPollUpdateMessage()
	if pollUpdate == nil {
		return nil, ErrNotPollUpdateMessage
	}
	plaintext, err := cli.decryptMsgSecret(ctx, vote, EncSecretPollVote, pollUpdate.GetVote(), pollUpdate.GetPollCreationMessageKey())
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt poll vote: %w", err)
	}
	var msg waE2E.PollVoteMessage
	err = proto.Unmarshal(plaintext, &msg)
	if err != nil {
		return nil, fmt.Errorf("failed to decode poll vote protobuf: %w", err)
	}
	return &msg, nil
}

func (cli *Client) DecryptSecretEncryptedMessage(ctx context.Context, evt *events.Message) (*waE2E.Message, error) {
	encMessage := evt.Message.GetSecretEncryptedMessage()
	if encMessage == nil {
		return nil, ErrNotSecretEncryptedMessage
	}
	var secretType MsgSecretType
	switch encMessage.GetSecretEncType() {
	case waE2E.SecretEncryptedMessage_EVENT_EDIT:
		secretType = EncSecretEventEdit
	case waE2E.SecretEncryptedMessage_POLL_EDIT:
		secretType = EncSecretPollEdit
	case waE2E.SecretEncryptedMessage_POLL_ADD_OPTION:
		secretType = EncSecretPollAddOption
	case waE2E.SecretEncryptedMessage_MESSAGE_EDIT:
		secretType = EncSecretMessageEdit
	default:
		return nil, fmt.Errorf("unsupported secret enc type: %s", encMessage.SecretEncType.String())
	}
	plaintext, err := cli.decryptMsgSecret(ctx, evt, secretType, encMessage, encMessage.GetTargetMessageKey())
	if err != nil {
		return nil, err
	}
	var msg waE2E.Message
	err = proto.Unmarshal(plaintext, &msg)
	if err != nil {
		return nil, fmt.Errorf("failed to decode message protobuf: %w", err)
	}
	if evt.Message.MessageContextInfo != nil && msg.MessageContextInfo == nil {
		msg.MessageContextInfo = evt.Message.MessageContextInfo
	}
	return &msg, nil
}

func getKeyFromInfo(msgInfo *types.MessageInfo) *waCommon.MessageKey {
	creationKey := &waCommon.MessageKey{
		RemoteJID: new(msgInfo.Chat.String()),
		FromMe:    new(msgInfo.IsFromMe),
		ID:        new(msgInfo.ID),
	}
	if msgInfo.IsGroup {
		creationKey.Participant = new(msgInfo.Sender.String())
	}
	return creationKey
}

// HashPollOptions hashes poll option names using SHA-256 for voting.
// This is used by BuildPollVote to convert selected option names to hashes.
func HashPollOptions(optionNames []string) [][]byte {
	optionHashes := make([][]byte, len(optionNames))
	for i, option := range optionNames {
		optionHash := sha256.Sum256([]byte(option))
		optionHashes[i] = optionHash[:]
	}
	return optionHashes
}

// BuildPollVote builds a poll vote message using the given poll message info and option names.
// The built message can be sent normally using Client.SendMessage.
//
// For example, to vote for the first option after receiving a message event (*events.Message):
//
//	if evt.Message.GetPollCreationMessage() != nil {
//		pollVoteMsg, err := cli.BuildPollVote(&evt.Info, []string{evt.Message.GetPollCreationMessage().GetOptions()[0].GetOptionName()})
//		if err != nil {
//			fmt.Println(":(", err)
//			return
//		}
//		resp, err := cli.SendMessage(context.Background(), evt.Info.Chat, pollVoteMsg)
//	}
func (cli *Client) BuildPollVote(ctx context.Context, pollInfo *types.MessageInfo, optionNames []string) (*waE2E.Message, error) {
	pollUpdate, err := cli.EncryptPollVote(ctx, pollInfo, &waE2E.PollVoteMessage{
		SelectedOptions: HashPollOptions(optionNames),
	})
	return &waE2E.Message{PollUpdateMessage: pollUpdate}, err
}

// BuildPollCreation builds a poll creation message with the given poll name, options and maximum number of selections.
// The built message can be sent normally using Client.SendMessage.
//
//	resp, err := cli.SendMessage(context.Background(), chat, cli.BuildPollCreation("meow?", []string{"yes", "no"}, 1))
func (cli *Client) BuildPollCreation(name string, optionNames []string, selectableOptionCount int) *waE2E.Message {
	msgSecret := random.Bytes(32)
	if selectableOptionCount < 0 || selectableOptionCount > len(optionNames) {
		selectableOptionCount = 0
	}
	options := make([]*waE2E.PollCreationMessage_Option, len(optionNames))
	for i, option := range optionNames {
		options[i] = &waE2E.PollCreationMessage_Option{OptionName: new(option)}
	}
	return &waE2E.Message{
		PollCreationMessage: &waE2E.PollCreationMessage{
			Name:                   new(name),
			Options:                options,
			SelectableOptionsCount: new(uint32(selectableOptionCount)),
		},
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageSecret: msgSecret,
		},
	}
}

// BuildQuizCreation builds a quiz: a poll where people pick one option and exactly one option is right.
// WhatsApp only offers quizzes in channels. The built message can be sent normally using Client.SendMessage.
//
// correctAnswer must be one of optionNames, spelled the same way. Otherwise it returns ErrInvalidQuizAnswer.
//
//	quiz, err := cli.BuildQuizCreation("What is the capital of France?", []string{"Lyon", "Paris"}, "Paris")
//	if err != nil {
//		return err
//	}
//	resp, err := cli.SendMessage(context.Background(), channel, quiz)
func (cli *Client) BuildQuizCreation(name string, optionNames []string, correctAnswer string) (*waE2E.Message, error) {
	if correctAnswer == "" || !slices.Contains(optionNames, correctAnswer) {
		return nil, ErrInvalidQuizAnswer
	}
	msg := cli.BuildPollCreation(name, optionNames, 1)
	// WAWebPollsGeneratePollCreationMessageProto sends single-choice polls as V3.
	msg.PollCreationMessageV3, msg.PollCreationMessage = msg.PollCreationMessage, nil
	quiz := msg.PollCreationMessageV3
	quiz.PollContentType = waE2E.PollContentType_TEXT.Enum()
	quiz.PollType = waE2E.PollType_QUIZ.Enum()
	quiz.CorrectAnswer = &waE2E.PollCreationMessage_Option{OptionName: new(correctAnswer)}
	return msg, nil
}

// GetPollCreation returns the poll or quiz in a message, whichever version of the poll field carries it,
// or nil if the message doesn't create a poll.
//
// For a quiz, GetPollType returns waE2E.PollType_QUIZ and GetCorrectAnswer returns the right option.
func GetPollCreation(msg *waE2E.Message) *waE2E.PollCreationMessage {
	switch {
	case msg.GetPollCreationMessage() != nil:
		return msg.PollCreationMessage
	case msg.GetPollCreationMessageV2() != nil:
		return msg.PollCreationMessageV2
	case msg.GetPollCreationMessageV3() != nil:
		return msg.PollCreationMessageV3
	case msg.GetPollCreationMessageV5() != nil:
		return msg.PollCreationMessageV5
	default:
		return msg.GetPollCreationMessageV6()
	}
}

// EncryptPollVote encrypts a poll vote message. This is a slightly lower-level function, using BuildPollVote is recommended.
func (cli *Client) EncryptPollVote(ctx context.Context, pollInfo *types.MessageInfo, vote *waE2E.PollVoteMessage) (*waE2E.PollUpdateMessage, error) {
	plaintext, err := proto.Marshal(vote)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal poll vote protobuf: %w", err)
	}
	ownID := cli.getOwnLID()
	if pollInfo.Sender.Server == types.DefaultUserServer {
		ownID = cli.getOwnID()
	}
	ciphertext, iv, err := cli.encryptMsgSecret(ctx, ownID, pollInfo.Chat, pollInfo.Sender, pollInfo.ID, EncSecretPollVote, plaintext)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt poll vote: %w", err)
	}
	return &waE2E.PollUpdateMessage{
		PollCreationMessageKey: getKeyFromInfo(pollInfo),
		Vote: &waE2E.PollEncValue{
			EncPayload: ciphertext,
			EncIV:      iv,
		},
		SenderTimestampMS: new(time.Now().UnixMilli()),
	}, nil
}

const (
	// maxPollAddOptionOutgoingLength matches WAWebPollsGatingUtils.js:13.
	maxPollAddOptionOutgoingLength = 255
	// maxPollAddOptionIncomingLength matches WAWebPollsGatingUtils.js:15.
	maxPollAddOptionIncomingLength = 2500
)

// DecryptPollAddOption decrypts a SecretEncryptedMessage with type POLL_ADD_OPTION
// and validates its inner PollAddOptionMessage against the target poll key
// (WAWebPollsParsePollAddOptionEncryptedMessageProto.js:13-35,
// WAWebPollAddOptionDecryptedMsgDataConversion.js:13-38).
func (cli *Client) DecryptPollAddOption(ctx context.Context, evt *events.Message) (*waE2E.PollAddOptionMessage, error) {
	if evt == nil || evt.Message == nil {
		return nil, ErrNotPollAddOptionMessage
	}
	enc := evt.Message.GetSecretEncryptedMessage()
	if enc == nil || enc.GetSecretEncType() != waE2E.SecretEncryptedMessage_POLL_ADD_OPTION {
		return nil, ErrNotPollAddOptionMessage
	}
	if enc.GetTargetMessageKey().GetID() == "" {
		return nil, fmt.Errorf("poll add-option message is missing targetMessageKey")
	}
	if len(enc.GetEncIV()) != 12 {
		return nil, fmt.Errorf("poll add-option encIV has length %d, want 12", len(enc.GetEncIV()))
	}
	if len(enc.GetEncPayload()) == 0 {
		return nil, fmt.Errorf("poll add-option message is missing encPayload")
	}
	msg, err := cli.DecryptSecretEncryptedMessage(ctx, evt)
	if err != nil {
		return nil, fmt.Errorf("failed to decrypt poll add-option: %w", err)
	}
	addOpt := msg.GetPollAddOptionMessage()
	if addOpt == nil {
		return nil, fmt.Errorf("decrypted poll add-option payload is missing pollAddOptionMessage")
	}
	if addOpt.GetPollCreationMessageKey().GetID() != enc.GetTargetMessageKey().GetID() {
		return nil, fmt.Errorf("poll add-option pollCreationMessageKey ID %q does not match targetMessageKey ID %q",
			addOpt.GetPollCreationMessageKey().GetID(), enc.GetTargetMessageKey().GetID())
	}
	optName := addOpt.GetAddOption().GetOptionName()
	if optName == "" || len([]rune(optName)) > maxPollAddOptionIncomingLength {
		return nil, fmt.Errorf("invalid poll add-option name")
	}
	return addOpt, nil
}

// BuildPollAddOption builds an encrypted poll add-option message for pollInfo.
// Send the returned message with Client.SendMessage.
func (cli *Client) BuildPollAddOption(ctx context.Context, pollInfo *types.MessageInfo, optionName string) (*waE2E.Message, error) {
	if optionName == "" || len([]rune(optionName)) > maxPollAddOptionOutgoingLength {
		return nil, fmt.Errorf("poll add-option name must be 1 to %d characters", maxPollAddOptionOutgoingLength)
	}
	return cli.EncryptPollAddOption(ctx, pollInfo, &waE2E.PollAddOptionMessage{
		AddOption: &waE2E.PollCreationMessage_Option{
			OptionName: new(optionName),
		},
	})
}

// EncryptPollAddOption encrypts a PollAddOptionMessage into a SecretEncryptedMessage
// with type POLL_ADD_OPTION and a POLL_ADD_OPTION MessageAssociation
// (WAWebAddonEncryption.js:201-205, WAWebPollsParsePollAddOptionEncryptedMessageProto.js:13-35).
func (cli *Client) EncryptPollAddOption(ctx context.Context, pollInfo *types.MessageInfo, addOption *waE2E.PollAddOptionMessage) (*waE2E.Message, error) {
	if pollInfo == nil {
		return nil, fmt.Errorf("poll message info is nil")
	}
	if addOption == nil || addOption.GetAddOption().GetOptionName() == "" {
		return nil, fmt.Errorf("poll add-option requires a non-empty option name")
	}
	cloned := proto.Clone(addOption).(*waE2E.PollAddOptionMessage)
	if cloned.PollCreationMessageKey == nil {
		cloned.PollCreationMessageKey = getKeyFromInfo(pollInfo)
	}
	plaintext, err := proto.Marshal(&waE2E.Message{PollAddOptionMessage: cloned})
	if err != nil {
		return nil, fmt.Errorf("failed to marshal poll add-option protobuf: %w", err)
	}
	ownID := cli.getOwnLID()
	if pollInfo.Sender.Server == types.DefaultUserServer {
		ownID = cli.getOwnID()
	}
	ciphertext, iv, err := cli.encryptMsgSecret(ctx, ownID, pollInfo.Chat, pollInfo.Sender, pollInfo.ID, EncSecretPollAddOption, plaintext)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt poll add-option: %w", err)
	}
	return &waE2E.Message{
		SecretEncryptedMessage: &waE2E.SecretEncryptedMessage{
			TargetMessageKey: getKeyFromInfo(pollInfo),
			EncPayload:       ciphertext,
			EncIV:            iv,
			SecretEncType:    waE2E.SecretEncryptedMessage_POLL_ADD_OPTION.Enum(),
		},
		MessageContextInfo: &waE2E.MessageContextInfo{
			MessageAssociation: &waE2E.MessageAssociation{
				AssociationType:  waE2E.MessageAssociation_POLL_ADD_OPTION.Enum(),
				ParentMessageKey: getKeyFromInfo(pollInfo),
			},
		},
	}, nil
}

func (cli *Client) EncryptComment(ctx context.Context, rootMsgInfo *types.MessageInfo, comment *waE2E.Message) (*waE2E.Message, error) {
	plaintext, err := proto.Marshal(comment)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal comment protobuf: %w", err)
	}
	ciphertext, iv, err := cli.encryptMsgSecret(ctx, cli.getOwnLID(), rootMsgInfo.Chat, rootMsgInfo.Sender, rootMsgInfo.ID, EncSecretComment, plaintext)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt comment: %w", err)
	}
	return &waE2E.Message{
		EncCommentMessage: &waE2E.EncCommentMessage{
			TargetMessageKey: &waCommon.MessageKey{
				RemoteJID:   new(rootMsgInfo.Chat.String()),
				Participant: new(rootMsgInfo.Sender.ToNonAD().String()),
				FromMe:      new(rootMsgInfo.IsFromMe),
				ID:          new(rootMsgInfo.ID),
			},
			EncPayload: ciphertext,
			EncIV:      iv,
		},
	}, nil
}

func (cli *Client) EncryptReaction(ctx context.Context, rootMsgInfo *types.MessageInfo, reaction *waE2E.ReactionMessage) (*waE2E.EncReactionMessage, error) {
	reactionKey := reaction.Key
	reaction.Key = nil
	plaintext, err := proto.Marshal(reaction)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal reaction protobuf: %w", err)
	}
	ciphertext, iv, err := cli.encryptMsgSecret(ctx, cli.getOwnLID(), rootMsgInfo.Chat, rootMsgInfo.Sender, rootMsgInfo.ID, EncSecretReaction, plaintext)
	if err != nil {
		return nil, fmt.Errorf("failed to encrypt reaction: %w", err)
	}
	return &waE2E.EncReactionMessage{
		TargetMessageKey: reactionKey,
		EncPayload:       ciphertext,
		EncIV:            iv,
	}, nil
}
