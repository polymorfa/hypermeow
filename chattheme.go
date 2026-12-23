// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
)

// The animated wallpapers that come with WhatsApp, for ChatAnimatedWallpaper.AnimatedWallpaperID.
const (
	AnimatedWallpaperGradient   = "gradient"
	AnimatedWallpaperIridescent = "iridescent"
	AnimatedWallpaperAurora     = "aurora"
	AnimatedWallpaperLavaLamp   = "lavaLamp"
)

// maxChatThemeFuture is how far ahead of the current time a theme may be dated before phones ignore it.
const maxChatThemeFuture = 5 * time.Minute

var jpegMagic = []byte{0xff, 0xd8, 0xff}

// BuildChatTheme builds a message that sets the colors, the wallpaper or both for everyone in a chat.
// The one left out stays as it is. Set ClearTheme to remove the theme.
//
// SettingTimestampMS is always replaced with the current time. The newest theme wins, so build the
// message right before sending it. The setting passed in is not modified.
//
// Only groups and private chats have themes. If only admins can edit a group's info, phones ignore a
// theme from anyone else.
//
//	msg, err := cli.BuildChatTheme(&waE2E.ChatThemeSetting{
//		ColorSchemeID: proto.String("Royal-Blue"),
//		Wallpaper: &waE2E.ChatThemeSetting_SolidColor{SolidColor: &waE2E.ChatSolidColorWallpaper{
//			BackgroundLightArgb: proto.Uint32(0xffccebdc),
//			BackgroundDarkArgb:  proto.Uint32(0xff587d6b),
//		}},
//	})
func (cli *Client) BuildChatTheme(setting *waE2E.ChatThemeSetting) (*waE2E.Message, error) {
	var built *waE2E.ChatThemeSetting
	if setting.GetClearTheme() {
		built = &waE2E.ChatThemeSetting{ClearTheme: proto.Bool(true)}
	} else {
		if setting.GetColorSchemeID() == "" && setting.GetWallpaper() == nil {
			return nil, fmt.Errorf("%w: a color scheme or a wallpaper is required", ErrInvalidChatTheme)
		}
		if err := validateChatWallpaper(setting); err != nil {
			return nil, err
		}
		built = proto.Clone(setting).(*waE2E.ChatThemeSetting)
	}
	built.SettingTimestampMS = proto.Int64(cli.chatThemeNow().UnixMilli())
	return &waE2E.Message{
		ProtocolMessage: &waE2E.ProtocolMessage{
			Type:             waE2E.ProtocolMessage_CHAT_THEME_SETTING.Enum(),
			ChatThemeSetting: built,
		},
	}, nil
}

// SetChatTheme sets the theme everyone in a group or private chat sees. See BuildChatTheme for the rules.
//
// The response only says that the server accepted the message, not that a phone applied the theme.
func (cli *Client) SetChatTheme(ctx context.Context, chat types.JID, setting *waE2E.ChatThemeSetting) (SendResponse, error) {
	if !hasChatTheme(chat) {
		return SendResponse{}, fmt.Errorf("%w: %s is not a group or a private chat", ErrInvalidChatTheme, chat)
	}
	msg, err := cli.BuildChatTheme(setting)
	if err != nil {
		return SendResponse{}, err
	}
	return cli.SendMessage(ctx, chat, msg)
}

// ClearChatTheme removes the theme of a group or private chat for everyone in it.
func (cli *Client) ClearChatTheme(ctx context.Context, chat types.JID) (SendResponse, error) {
	return cli.SetChatTheme(ctx, chat, &waE2E.ChatThemeSetting{ClearTheme: proto.Bool(true)})
}

// UploadChatWallpaper uploads a JPEG picture and returns it as a wallpaper for ChatThemeSetting_CustomImage.
// DimLevel can be set on the result, from 0 to 1. Use Download to get the picture of a received theme.
func (cli *Client) UploadChatWallpaper(ctx context.Context, jpeg []byte) (*waE2E.ChatCustomImageWallpaper, error) {
	if !bytes.HasPrefix(jpeg, jpegMagic) {
		return nil, fmt.Errorf("%w: the wallpaper must be a JPEG", ErrInvalidChatTheme)
	}
	resp, err := cli.Upload(ctx, jpeg, MediaChatWallpaperImage)
	if err != nil {
		return nil, err
	}
	if resp.DirectPath == "" {
		return nil, errors.New("chat wallpaper upload returned no direct path")
	}
	return &waE2E.ChatCustomImageWallpaper{
		DirectPath:    proto.String(resp.DirectPath),
		MediaKey:      resp.MediaKey,
		FileEncSHA256: resp.FileEncSHA256,
		FileSHA256:    resp.FileSHA256,
	}, nil
}

// ParseChatTheme reads the theme change in a message, with the checks phones make before they apply one.
// It returns nil if the message has no theme or one that phones ignore.
//
// It does not check whether the sender may edit the group's info, as that needs the group's metadata.
// Live messages are already reported as events.ChatTheme. This is for messages from other places,
// like history sync.
func (cli *Client) ParseChatTheme(info *types.MessageInfo, msg *waE2E.Message) *events.ChatTheme {
	if info == nil || !hasChatTheme(info.Chat) {
		return nil
	}
	if inner := msg.GetDeviceSentMessage().GetMessage(); inner != nil {
		msg = inner
	}
	protoMsg := msg.GetProtocolMessage()
	setting := protoMsg.GetChatThemeSetting()
	if protoMsg.GetType() != waE2E.ProtocolMessage_CHAT_THEME_SETTING || setting.GetSettingTimestampMS() <= 0 {
		return nil
	}
	timestamp := time.UnixMilli(setting.GetSettingTimestampMS())
	if timestamp.After(cli.chatThemeNow().Add(maxChatThemeFuture)) {
		return nil
	}
	evt := &events.ChatTheme{
		Chat:      info.Chat,
		Sender:    info.Sender.ToNonAD(),
		SenderAlt: info.SenderAlt.ToNonAD(),
		IsFromMe:  info.IsFromMe,
		MessageID: info.ID,
		Timestamp: timestamp,
	}
	if setting.GetClearTheme() {
		return evt
	}
	theme := proto.Clone(setting).(*waE2E.ChatThemeSetting)
	clampChatWallpaperDim(theme)
	if validateChatWallpaper(theme) != nil {
		theme.Wallpaper = nil
	}
	if theme.GetColorSchemeID() == "" && theme.GetWallpaper() == nil {
		return nil
	}
	evt.Theme = theme
	return evt
}

func (cli *Client) chatThemeNow() time.Time {
	return time.Now().Add(time.Duration(cli.serverTimeOffset.Load()))
}

func hasChatTheme(chat types.JID) bool {
	switch chat.Server {
	case types.GroupServer:
		return true
	case types.DefaultUserServer, types.HiddenUserServer:
		return !chat.IsBot()
	default:
		return false
	}
}

// clampChatWallpaperDim keeps the dim level of a received wallpaper between 0 and 1, and drops one that is not a number.
func clampChatWallpaperDim(setting *waE2E.ChatThemeSetting) {
	clamp := func(level *float32) *float32 {
		if level == nil || *level != *level {
			return nil
		}
		return proto.Float32(min(max(*level, 0), 1))
	}
	if image := setting.GetStockImage(); image != nil {
		image.DimLevel = clamp(image.DimLevel)
	} else if animated := setting.GetAnimatedWallpaper(); animated != nil {
		animated.DimLevel = clamp(animated.DimLevel)
	} else if custom := setting.GetCustomImage(); custom != nil {
		custom.DimLevel = clamp(custom.DimLevel)
	}
}

// validateChatWallpaper checks the wallpaper of a theme. A theme without one is valid.
func validateChatWallpaper(setting *waE2E.ChatThemeSetting) error {
	var dimLevel *float32
	switch wallpaper := setting.GetWallpaper().(type) {
	case nil:
		return nil
	case *waE2E.ChatThemeSetting_DefaultWallpaper:
		if wallpaper.DefaultWallpaper == nil {
			return fmt.Errorf("%w: the default wallpaper is empty", ErrInvalidChatTheme)
		}
	case *waE2E.ChatThemeSetting_SolidColor:
		color := wallpaper.SolidColor
		if color == nil || color.BackgroundLightArgb == nil || color.BackgroundDarkArgb == nil {
			return fmt.Errorf("%w: a solid color needs both a light and a dark color", ErrInvalidChatTheme)
		}
	case *waE2E.ChatThemeSetting_StockImage:
		if wallpaper.StockImage.GetStockImageID() == "" {
			return fmt.Errorf("%w: a stock image needs an ID", ErrInvalidChatTheme)
		}
		dimLevel = wallpaper.StockImage.DimLevel
	case *waE2E.ChatThemeSetting_AnimatedWallpaper:
		if wallpaper.AnimatedWallpaper.GetAnimatedWallpaperID() == "" {
			return fmt.Errorf("%w: an animated wallpaper needs an ID", ErrInvalidChatTheme)
		}
		dimLevel = wallpaper.AnimatedWallpaper.DimLevel
	case *waE2E.ChatThemeSetting_CustomImage:
		image := wallpaper.CustomImage
		if image.GetDirectPath() == "" || len(image.GetMediaKey()) == 0 || len(image.GetFileSHA256()) == 0 || len(image.GetFileEncSHA256()) == 0 {
			return fmt.Errorf("%w: a custom image needs a direct path, a media key and both hashes", ErrInvalidChatTheme)
		}
		dimLevel = image.DimLevel
	default:
		return fmt.Errorf("%w: unknown wallpaper type %T", ErrInvalidChatTheme, wallpaper)
	}
	// Written so that NaN fails too.
	if dimLevel != nil && !(*dimLevel >= 0 && *dimLevel <= 1) {
		return fmt.Errorf("%w: the dim level must be between 0 and 1", ErrInvalidChatTheme)
	}
	return nil
}
