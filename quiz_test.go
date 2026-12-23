// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

var quizTestChannel = types.NewJID("120363000000000001", types.NewsletterServer)

func buildTestQuiz(t *testing.T) *waE2E.Message {
	t.Helper()
	quiz, err := (&Client{}).BuildQuizCreation("Capital of France?", []string{"Lyon", "Paris"}, "Paris")
	if err != nil {
		t.Fatal(err)
	}
	return quiz
}

func TestBuildQuizCreation(t *testing.T) {
	msg := buildTestQuiz(t)
	quiz := msg.GetPollCreationMessageV3()
	if quiz == nil || msg.PollCreationMessage != nil {
		t.Fatalf("quiz is not a V3 poll: %v", msg)
	}
	if quiz.GetPollType() != waE2E.PollType_QUIZ || quiz.GetPollContentType() != waE2E.PollContentType_TEXT ||
		quiz.GetSelectableOptionsCount() != 1 || len(quiz.GetOptions()) != 2 {
		t.Fatalf("unexpected quiz: %v", quiz)
	}
	if quiz.GetCorrectAnswer().GetOptionName() != "Paris" || quiz.CorrectAnswer.OptionHash != nil {
		t.Fatalf("unexpected answer: %v", quiz.GetCorrectAnswer())
	}
	for _, answer := range []string{"Nice", "paris", ""} {
		if msg, err := (&Client{}).BuildQuizCreation("Capital of France?", []string{"Lyon", "Paris", ""}, answer); !errors.Is(err, ErrInvalidQuizAnswer) || msg != nil {
			t.Errorf("answer %q: got %v, %v", answer, msg, err)
		}
	}
}

func TestGetPollCreationReadsEveryVersion(t *testing.T) {
	poll := &waE2E.PollCreationMessage{Name: proto.String("Lunch?")}
	for name, msg := range map[string]*waE2E.Message{
		"v1": {PollCreationMessage: poll},
		"v2": {PollCreationMessageV2: poll},
		"v3": {PollCreationMessageV3: poll},
		"v5": {PollCreationMessageV5: poll},
		"v6": {PollCreationMessageV6: poll},
	} {
		if GetPollCreation(msg) != poll {
			t.Errorf("%s: poll not found", name)
		}
		if msgType := getTypeFromMessage(msg); msgType != "poll" {
			t.Errorf("%s: stanza type is %q", name, msgType)
		}
	}
	if GetPollCreation(nil) != nil || GetPollCreation(&waE2E.Message{Conversation: proto.String("hi")}) != nil {
		t.Error("found a poll in a message without one")
	}
}

func TestNewsletterPollStanzas(t *testing.T) {
	imageQuiz := buildTestQuiz(t)
	imageQuiz.PollCreationMessageV3.PollContentType = waE2E.PollContentType_IMAGE.Enum()
	poll := (&Client{}).BuildPollCreation("Lunch?", []string{"Pizza", "Soup"}, 1)
	for _, tc := range []struct {
		name                  string
		msg                   *waE2E.Message
		pollType, contentType string
	}{
		{"quiz", buildTestQuiz(t), "quiz_creation", "text"},
		{"image quiz", imageQuiz, "quiz_creation", "image"},
		{"poll", poll, "creation", "text"},
		{"text", &waE2E.Message{Conversation: proto.String("hi")}, "", ""},
		{"edited text", (&Client{}).BuildEdit(quizTestChannel, "id", &waE2E.Message{Conversation: proto.String("hi")}), "", ""},
		{"deleted poll", (&Client{}).BuildRevoke(quizTestChannel, types.EmptyJID, "id"), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli, _, recorded := newTestRemote(t)
			if _, err := cli.sendNewsletter(context.Background(), quizTestChannel, "id", tc.msg, "", &MessageDebugTimings{}); err != nil {
				t.Fatal(err)
			}
			sent := recorded.nodes[0]
			meta, ok := sent.GetOptionalChildByTag("meta")
			if ok != (tc.pollType != "") {
				t.Fatalf("unexpected stanza: %s", sent)
			}
			if !ok {
				return
			}
			if sent.Attrs["type"] != "poll" || meta.Attrs["polltype"] != tc.pollType || meta.Attrs["contenttype"] != tc.contentType || len(meta.Attrs) != 2 {
				t.Fatalf("unexpected stanza: %s", sent)
			}
		})
	}
}

func TestQuizOutsideChannelsIsAnOrdinaryPollStanza(t *testing.T) {
	content := (&Client{}).getMessageContent(waBinary.Node{Tag: "enc"}, buildTestQuiz(t), waBinary.Attrs{"type": "poll"}, false, nodeExtraParams{})
	if len(content) != 2 || content[1].Tag != "meta" || content[1].Attrs["polltype"] != "creation" {
		t.Fatalf("unexpected content: %v", content)
	}
}

func TestReceivedChannelQuizIsReadable(t *testing.T) {
	quiz := buildTestQuiz(t)
	quiz.MessageContextInfo = nil // the test client has no message secret store
	payload, err := proto.Marshal(quiz)
	if err != nil {
		t.Fatal(err)
	}
	content := []waBinary.Node{
		{Tag: "meta", Attrs: waBinary.Attrs{"polltype": "quiz_creation", "contenttype": "text"}},
		{Tag: "plaintext", Content: payload},
	}
	check := func(t *testing.T, msg *waE2E.Message) {
		t.Helper()
		quiz := GetPollCreation(msg)
		if quiz.GetPollType() != waE2E.PollType_QUIZ || quiz.GetCorrectAnswer().GetOptionName() != "Paris" {
			t.Fatalf("quiz is not readable: %v", msg)
		}
	}
	t.Run("message", func(t *testing.T) {
		cli, _, _ := newTestRemote(t)
		own := types.NewJID("100000000001", types.HiddenUserServer)
		cli.Store.ID = &own
		var got *events.Message
		cli.AddEventHandler(func(evt any) {
			if e, ok := evt.(*events.Message); ok {
				got = e
			}
		})
		cli.handleEncryptedMessage(context.Background(), &waBinary.Node{
			Tag: "message", Attrs: waBinary.Attrs{"id": "quiz", "from": quizTestChannel, "type": "poll", "t": "1700000000"}, Content: content,
		})
		if got == nil {
			t.Fatal("no message event")
		}
		check(t, got.Message)
	})
	t.Run("history", func(t *testing.T) {
		cli, _, _ := newTestRemote(t)
		messages := cli.parseNewsletterMessages(&waBinary.Node{Tag: "messages", Content: []waBinary.Node{{
			Tag: "message", Attrs: waBinary.Attrs{"server_id": "7", "id": "quiz", "type": "poll", "t": "1700000000"}, Content: content,
		}}})
		if len(messages) != 1 {
			t.Fatalf("got %d messages", len(messages))
		}
		check(t, messages[0].Message)
	})
}
