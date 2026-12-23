// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"io"
	"math"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

var (
	themeGroup   = types.NewJID("120363000000001", types.GroupServer)
	themePeerLID = types.NewJID("100000000000001", types.HiddenUserServer)
)

func solidTheme() *waE2E.ChatThemeSetting {
	return &waE2E.ChatThemeSetting{
		ColorSchemeID: proto.String("Royal-Blue"),
		Wallpaper: &waE2E.ChatThemeSetting_SolidColor{SolidColor: &waE2E.ChatSolidColorWallpaper{
			BackgroundLightArgb: proto.Uint32(0xffccebdc),
			BackgroundDarkArgb:  proto.Uint32(0xff587d6b),
		}},
	}
}

func animatedTheme(id string, dim *float32) *waE2E.ChatThemeSetting {
	return &waE2E.ChatThemeSetting{Wallpaper: &waE2E.ChatThemeSetting_AnimatedWallpaper{
		AnimatedWallpaper: &waE2E.ChatAnimatedWallpaper{AnimatedWallpaperID: &id, DimLevel: dim},
	}}
}

func customTheme(image *waE2E.ChatCustomImageWallpaper) *waE2E.ChatThemeSetting {
	return &waE2E.ChatThemeSetting{Wallpaper: &waE2E.ChatThemeSetting_CustomImage{CustomImage: image}}
}

func themeMessage(setting *waE2E.ChatThemeSetting, at time.Time) *waE2E.Message {
	setting = proto.Clone(setting).(*waE2E.ChatThemeSetting)
	setting.SettingTimestampMS = proto.Int64(at.UnixMilli())
	return &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{
		Type:             waE2E.ProtocolMessage_CHAT_THEME_SETTING.Enum(),
		ChatThemeSetting: setting,
	}}
}

func TestBuildChatTheme(t *testing.T) {
	cli := &Client{}
	cli.serverTimeOffset.Store(int64(-time.Hour))
	input := solidTheme()
	input.SettingTimestampMS = proto.Int64(1)
	msg, err := cli.BuildChatTheme(input)
	if err != nil {
		t.Fatal(err)
	}
	if input.GetSettingTimestampMS() != 1 {
		t.Error("the setting passed in was modified")
	}
	if msg.ProtocolMessage.Key != nil || msg.ProtocolMessage.GetType() != waE2E.ProtocolMessage_CHAT_THEME_SETTING {
		t.Errorf("unexpected protocol message: %v", msg)
	}
	got := msg.ProtocolMessage.ChatThemeSetting
	if diff := time.Until(time.UnixMilli(got.GetSettingTimestampMS()).Add(time.Hour)); diff.Abs() > time.Minute {
		t.Errorf("timestamp does not follow the server's clock: off by %s", diff)
	}
	got.SettingTimestampMS = input.SettingTimestampMS
	if !proto.Equal(got, input) {
		t.Errorf("setting = %v, want %v", got, input)
	}

	withClear := solidTheme()
	withClear.ClearTheme = proto.Bool(true)
	msg, err = cli.BuildChatTheme(withClear)
	if err != nil {
		t.Fatal(err)
	}
	if got = msg.ProtocolMessage.ChatThemeSetting; !got.GetClearTheme() || got.SettingTimestampMS == nil || got.ColorSchemeID != nil || got.Wallpaper != nil {
		t.Errorf("unexpected cleared theme: %v", got)
	}

	fullImage := &waE2E.ChatCustomImageWallpaper{
		DirectPath: proto.String("/v/x"), MediaKey: []byte{1}, FileSHA256: []byte{2}, FileEncSHA256: []byte{3},
	}
	for name, valid := range map[string]*waE2E.ChatThemeSetting{
		"color only":        {ColorSchemeID: proto.String("Royal-Blue")},
		"default wallpaper": {Wallpaper: &waE2E.ChatThemeSetting_DefaultWallpaper{DefaultWallpaper: &waE2E.ChatDefaultWallpaper{}}},
		"stock":             {Wallpaper: &waE2E.ChatThemeSetting_StockImage{StockImage: &waE2E.ChatStockImageWallpaper{StockImageID: proto.String("wallpaper_sunset_001")}}},
		"dim 0":             animatedTheme(AnimatedWallpaperAurora, proto.Float32(0)),
		"dim 1":             animatedTheme(AnimatedWallpaperLavaLamp, proto.Float32(1)),
		"custom":            customTheme(fullImage),
	} {
		if _, err = cli.BuildChatTheme(valid); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}

	noHash := proto.Clone(fullImage).(*waE2E.ChatCustomImageWallpaper)
	noHash.FileEncSHA256 = nil
	noDark := solidTheme()
	noDark.GetSolidColor().BackgroundDarkArgb = nil
	for name, invalid := range map[string]*waE2E.ChatThemeSetting{
		"nil":                nil,
		"empty":              {},
		"light only":         noDark,
		"stock without ID":   {Wallpaper: &waE2E.ChatThemeSetting_StockImage{}},
		"animated no ID":     animatedTheme("", nil),
		"dim below 0":        animatedTheme("aurora", proto.Float32(-0.1)),
		"dim above 1":        animatedTheme("aurora", proto.Float32(1.1)),
		"dim not a number":   animatedTheme("aurora", proto.Float32(float32(math.NaN()))),
		"custom, no hash":    customTheme(noHash),
		"custom, nil image":  customTheme(nil),
		"default, nil value": {Wallpaper: &waE2E.ChatThemeSetting_DefaultWallpaper{}},
	} {
		if _, err = cli.BuildChatTheme(invalid); !errors.Is(err, ErrInvalidChatTheme) {
			t.Errorf("%s: error = %v, want ErrInvalidChatTheme", name, err)
		}
	}
}

func TestSetChatThemeRefusesOtherChats(t *testing.T) {
	cli := &Client{Log: waLog.Noop}
	for _, chat := range []types.JID{
		types.NewJID("120363000000002", types.NewsletterServer),
		types.StatusBroadcastJID,
		types.NewJID("123", types.BroadcastServer),
		types.MetaAIJID,
		types.EmptyJID,
	} {
		if _, err := cli.SetChatTheme(context.Background(), chat, solidTheme()); !errors.Is(err, ErrInvalidChatTheme) {
			t.Errorf("%s: error = %v, want ErrInvalidChatTheme", chat, err)
		}
	}
}

// Phones reject a theme unless both the stanza type and the mediatype are set.
func TestChatThemeStanza(t *testing.T) {
	ownPN := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "100000000000000", Device: 7, Server: types.HiddenUserServer}
	companion, _ := newSignalTestDevice(ownPN, &lidStub{})
	companion.LID = ownLID
	companion.SenderKeys = themeSenderKeys{}
	peer, _ := newSignalTestDevice(themePeerLID, &lidStub{})
	builder := session.NewBuilderFromSignal(companion, themePeerLID.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(context.Background(), signalTestBundle(t, peer, 0)); err != nil {
		t.Fatal(err)
	}
	cli := NewClient(companion, waLog.Noop)
	cli.groupCache = map[types.JID]*groupMetaCache{
		themeGroup: {AddressingMode: types.AddressingModeLID, Members: []types.JID{themePeerLID}},
	}
	ensureMap(&cli.userDevicesCache)[themePeerLID] = deviceCache{devices: []types.JID{themePeerLID}}
	ensureMap(&cli.userDevicesCache)[ownLID.ToNonAD()] = deviceCache{devices: []types.JID{ownLID}}
	sent := &sentNodes{}
	cli.testSendHook = func(raw []byte) error {
		if err := sent.hook(raw); err != nil {
			return err
		}
		sent.mu.Lock()
		node := sent.nodes[len(sent.nodes)-1]
		sent.mu.Unlock()
		if node.Tag == "message" {
			cli.receiveResponse(context.Background(), &waBinary.Node{Tag: "ack", Attrs: waBinary.Attrs{
				"id": node.AttrGetter().String("id"), "class": "message", "t": "1700002000",
			}})
		}
		return nil
	}

	send := map[types.JID]func() (SendResponse, error){
		themeGroup:   func() (SendResponse, error) { return cli.SetChatTheme(context.Background(), themeGroup, solidTheme()) },
		themePeerLID: func() (SendResponse, error) { return cli.ClearChatTheme(context.Background(), themePeerLID) },
	}
	for chat, fn := range send {
		sent.mu.Lock()
		sent.nodes = nil
		sent.mu.Unlock()
		if _, err := fn(); err != nil {
			t.Fatalf("%s: %v", chat, err)
		}
		sent.mu.Lock()
		var msg *waBinary.Node
		for _, node := range sent.nodes {
			if node.Tag == "message" {
				msg = node
			}
		}
		sent.mu.Unlock()
		if msg == nil {
			t.Fatalf("%s: no message was sent", chat)
		}
		if got := msg.AttrGetter().String("type"); got != "media" {
			t.Errorf("%s: type = %q, want media", chat, got)
		}
		if edit := msg.AttrGetter().OptionalString("edit"); edit != "" {
			t.Errorf("%s: unexpected edit attribute %q", chat, edit)
		}
		path := []string{"enc"}
		if chat != themeGroup {
			path = []string{"participants", "to", "enc"}
		}
		enc, ok := msg.GetOptionalChildByTag(path...)
		if !ok {
			t.Fatalf("%s: no <enc> in %s", chat, msg)
		}
		ag := enc.AttrGetter()
		if got := ag.OptionalString("mediatype"); got != "chat_theme" {
			t.Errorf("%s: mediatype = %q, want chat_theme", chat, got)
		}
		if got := ag.OptionalString("decrypt-fail"); got != "" {
			t.Errorf("%s: unexpected decrypt-fail %q", chat, got)
		}
	}

	if got := getMediaTypeFromMessage(&waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_REVOKE.Enum()}}); got != "" {
		t.Errorf("mediatype of a revoke = %q, want none", got)
	}
}

func TestReceiveChatTheme(t *testing.T) {
	now := time.Now()
	sender := types.JID{User: themePeerLID.User, Device: 3, Server: types.HiddenUserServer}
	pn := types.NewJID("15551234567", types.DefaultUserServer)
	groupInfo := func() *types.MessageInfo {
		return &types.MessageInfo{
			MessageSource: types.MessageSource{Chat: themeGroup, Sender: sender, SenderAlt: pn, IsGroup: true},
			ID:            "THEME",
		}
	}
	receive := func(info *types.MessageInfo, msg *waE2E.Message) (themes []*events.ChatTheme, messages int) {
		cli := NewClient(newThemeDevice(), waLog.Noop)
		cli.AddEventHandler(func(evt any) {
			switch evt := evt.(type) {
			case *events.ChatTheme:
				themes = append(themes, evt)
			case *events.Message:
				messages++
			}
		})
		if cli.handleDecryptedMessage(context.Background(), info, msg, 0) {
			t.Error("handler reported as failed")
		}
		return
	}

	themes, messages := receive(groupInfo(), themeMessage(solidTheme(), now))
	if len(themes) != 1 || messages != 1 {
		t.Fatalf("got %d theme and %d message events, want 1 and 1", len(themes), messages)
	}
	evt := themes[0]
	if evt.Chat != themeGroup || evt.Sender != themePeerLID || evt.SenderAlt != pn || evt.IsFromMe || evt.MessageID != "THEME" || evt.Timestamp.UnixMilli() != now.UnixMilli() {
		t.Errorf("unexpected event: %+v", evt)
	}
	if evt.Theme.GetColorSchemeID() != "Royal-Blue" || evt.Theme.GetSolidColor().GetBackgroundDarkArgb() != 0xff587d6b {
		t.Errorf("unexpected theme: %v", evt.Theme)
	}

	// Removed from our own phone in a private chat.
	dm := &types.MessageInfo{
		MessageSource: types.MessageSource{Chat: themePeerLID, Sender: types.NewJID("100000000000000", types.HiddenUserServer), IsFromMe: true},
		ID:            "CLEAR",
	}
	clearMsg := &waE2E.Message{DeviceSentMessage: &waE2E.DeviceSentMessage{
		DestinationJID: proto.String(themePeerLID.String()),
		Message:        themeMessage(&waE2E.ChatThemeSetting{ClearTheme: proto.Bool(true)}, now),
	}}
	if themes, _ = receive(dm, clearMsg); len(themes) != 1 || themes[0].Theme != nil || !themes[0].IsFromMe || themes[0].Chat != themePeerLID {
		t.Errorf("unexpected events for a removed theme: %+v", themes)
	}

	// A bad wallpaper does not take a good color with it.
	partial := solidTheme()
	partial.GetSolidColor().BackgroundDarkArgb = nil
	if themes, _ = receive(groupInfo(), themeMessage(partial, now)); len(themes) != 1 || themes[0].Theme.GetWallpaper() != nil || themes[0].Theme.GetColorSchemeID() == "" {
		t.Errorf("unexpected events for a bad wallpaper: %+v", themes)
	}
	if themes, _ = receive(groupInfo(), themeMessage(animatedTheme("aurora", proto.Float32(7)), now)); len(themes) != 1 || themes[0].Theme.GetAnimatedWallpaper().GetDimLevel() != 1 {
		t.Errorf("dim level was not limited: %+v", themes)
	}
	if themes, _ = receive(groupInfo(), themeMessage(solidTheme(), now.Add(4*time.Minute))); len(themes) != 1 {
		t.Error("a theme 4 minutes ahead was ignored")
	}

	noTime := themeMessage(solidTheme(), now)
	noTime.ProtocolMessage.ChatThemeSetting.SettingTimestampMS = nil
	channel := groupInfo()
	channel.Chat = types.NewJID("120363000000002", types.NewsletterServer)
	status := groupInfo()
	status.Chat = types.StatusBroadcastJID
	for name, tc := range map[string]struct {
		info *types.MessageInfo
		msg  *waE2E.Message
	}{
		"too far ahead": {groupInfo(), themeMessage(solidTheme(), now.Add(6*time.Minute))},
		"no timestamp":  {groupInfo(), noTime},
		"empty theme":   {groupInfo(), themeMessage(&waE2E.ChatThemeSetting{}, now)},
		"channel":       {channel, themeMessage(solidTheme(), now)},
		"status":        {status, themeMessage(solidTheme(), now)},
		"text":          {groupInfo(), &waE2E.Message{Conversation: proto.String("hi")}},
	} {
		if themes, messages = receive(tc.info, tc.msg); len(themes) != 0 || messages != 1 {
			t.Errorf("%s: got %d theme and %d message events, want 0 and 1", name, len(themes), messages)
		}
	}
}

type wallpaperServer struct {
	path string
	// response replaces the answer to an upload.
	response string
	body     []byte
}

func (s *wallpaperServer) RoundTrip(req *http.Request) (*http.Response, error) {
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: req}
	if req.Method == http.MethodPost {
		s.path = req.URL.Path
		s.body, _ = io.ReadAll(req.Body)
		resp.Body = io.NopCloser(strings.NewReader(cmp.Or(s.response, `{"url":"https://mmg.test/v/wall","direct_path":"/v/wall"}`)))
	} else {
		resp.Body = io.NopCloser(bytes.NewReader(s.body))
		resp.ContentLength = int64(len(s.body))
	}
	return resp, nil
}

func TestUploadChatWallpaper(t *testing.T) {
	server := &wallpaperServer{}
	cli := NewClient(newThemeDevice(), waLog.Noop)
	cli.mediaHTTP = &http.Client{Transport: server}
	cli.mediaConnCache = mediaConnWith("auth", MediaConnHost{Hostname: "mmg.test"})

	if _, err := cli.UploadChatWallpaper(context.Background(), []byte("\x89PNG")); !errors.Is(err, ErrInvalidChatTheme) || server.path != "" {
		t.Fatalf("PNG: error = %v, uploaded to %q", err, server.path)
	}
	picture := append(bytes.Clone(jpegMagic), "picture"...)
	image, err := cli.UploadChatWallpaper(context.Background(), picture)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(server.path, "/mms/chat-wallpaper-image/") {
		t.Errorf("uploaded to %q", server.path)
	}
	if _, err = cli.BuildChatTheme(customTheme(image)); err != nil {
		t.Error(err)
	}
	if got := GetMediaType(image); got != "WhatsApp Chat Wallpaper Keys" {
		t.Errorf("media type = %q", got)
	}
	got, err := cli.Download(context.Background(), image)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, picture) {
		t.Errorf("downloaded %q, want %q", got, picture)
	}

	server.response = `{"url":"https://mmg.test/v/wall"}`
	if image, err = cli.UploadChatWallpaper(context.Background(), picture); err == nil {
		t.Errorf("an upload without a direct path returned %v", image)
	}
}

func newThemeDevice() *store.Device {
	device, _ := newSignalTestDevice(types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}, &lidStub{})
	device.LID = types.JID{User: "100000000000000", Device: 7, Server: types.HiddenUserServer}
	return device
}

type themeSenderKeys map[string][]byte

func (s themeSenderKeys) PutSenderKey(_ context.Context, group, user string, key []byte) error {
	s[group+"|"+user] = bytes.Clone(key)
	return nil
}

func (s themeSenderKeys) GetSenderKey(_ context.Context, group, user string) ([]byte, error) {
	return bytes.Clone(s[group+"|"+user]), nil
}
