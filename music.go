// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"errors"
	"fmt"
	"math"
	"net/url"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
)

// Music message style values matching Message$MusicMessage$MusicMessageStyle
// (WAWebProtobufsE2E.pb.js:300-305).
const (
	MusicStyleUnknown       int32 = 0
	MusicStyleVinyl         int32 = 1
	MusicStyleMessageBubble int32 = 2
	MusicStyleLyrics        int32 = 3
)

// Music clip duration bounds in milliseconds (WAWebMusicClip.js:2).
const (
	MusicMinClipMS     int64 = 5000
	MusicDefaultClipMS int64 = 15000
	MusicMaxClipMS     int64 = 30000
)

// MusicMessageParams defines the fields used to construct a MusicMessage
// (WAWebMusicGenerateMusicMessageProto.js:8-42).
type MusicMessageParams struct {
	MusicContentMediaID string
	SongID              string
	Author              string
	Title               string
	ArtistAttribution   string
	SongURI             string
	ArtworkURI          string
	ArtworkDirectPath   string
	ArtworkSHA256       []byte
	ArtworkEncSHA256    []byte
	ArtworkMediaKey     []byte
	CountryBlocklist    []byte
	IsExplicit          bool
	SongStartTimeMS     int64
	ClipDurationMS      int64
	Style               int32
	ContextInfo         *waE2E.ContextInfo
}

// ValidateMusicURI verifies that raw is an HTTPS URL hosted on .fbcdn.net or
// .whatsapp.net, matching WAWebMusicParsingUtils.toAllowedUri (lines 12, 88-111).
func ValidateMusicURI(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid music URI: %w", err)
	}
	host := strings.ToLower(u.Hostname())
	if u.Scheme != "https" || (!strings.HasSuffix(host, ".fbcdn.net") && !strings.HasSuffix(host, ".whatsapp.net")) {
		return fmt.Errorf("music URI %q must use https on .fbcdn.net or .whatsapp.net", raw)
	}
	return nil
}

// EncodeMusicCountryBlocklist encodes 2-letter ISO country codes into the packed
// ASCII byte slice used in EmbeddedMusic.CountryBlocklist (WAWebMusicParsingUtils.js:13-17).
func EncodeMusicCountryBlocklist(codes []string) ([]byte, error) {
	out := make([]byte, 0, len(codes)*2)
	for _, code := range codes {
		upper := strings.ToUpper(code)
		if len(upper) != 2 || upper[0] < 'A' || upper[0] > 'Z' || upper[1] < 'A' || upper[1] > 'Z' {
			return nil, fmt.Errorf("invalid ISO country code %q", code)
		}
		out = append(out, upper[0], upper[1])
	}
	return out, nil
}

// DecodeMusicCountryBlocklist decodes the packed 2-letter ASCII country codes
// from EmbeddedMusic.CountryBlocklist (WAWebMusicParsingUtils.js:24-32).
func DecodeMusicCountryBlocklist(raw []byte) []string {
	if len(raw) < 2 {
		return nil
	}
	out := make([]string, 0, len(raw)/2)
	for i := 0; i < len(raw)-1; i += 2 {
		c0, c1 := toUpperASCII(raw[i]), toUpperASCII(raw[i+1])
		if c0 < 'A' || c0 > 'Z' || c1 < 'A' || c1 > 'Z' {
			continue
		}
		out = append(out, string([]byte{c0, c1}))
	}
	return out
}

func toUpperASCII(b byte) byte {
	if b >= 'a' && b <= 'z' {
		return b - ('a' - 'A')
	}
	return b
}

// BuildMusicMessage constructs a validated MusicMessage matching
// WAWebMusicGenerateMusicMessageProto.js:8-42.
func BuildMusicMessage(params MusicMessageParams) (*waE2E.Message, error) {
	if params.MusicContentMediaID == "" {
		return nil, errors.New("music message requires MusicContentMediaID")
	}
	if params.SongID == "" || params.Author == "" || params.Title == "" {
		return nil, errors.New("music message requires SongID, Author, and Title")
	}
	if params.SongURI != "" {
		if err := ValidateMusicURI(params.SongURI); err != nil {
			return nil, err
		}
	}
	if params.ArtworkURI != "" {
		if err := ValidateMusicURI(params.ArtworkURI); err != nil {
			return nil, err
		}
	}
	if params.SongStartTimeMS < 0 || params.SongStartTimeMS > math.MaxInt32 {
		return nil, fmt.Errorf("song start time %d out of range", params.SongStartTimeMS)
	}
	if params.ClipDurationMS < 0 || params.ClipDurationMS > MusicMaxClipMS || params.ClipDurationMS > math.MaxInt32-params.SongStartTimeMS {
		return nil, fmt.Errorf("clip duration %d out of range", params.ClipDurationMS)
	}
	if params.Style < MusicStyleUnknown || params.Style > MusicStyleLyrics {
		return nil, fmt.Errorf("unsupported music message style %d", params.Style)
	}

	embedded := &waE2E.EmbeddedMusic{
		MusicContentMediaID:         proto.String(params.MusicContentMediaID),
		SongID:                      proto.String(params.SongID),
		Author:                      proto.String(params.Author),
		Title:                       proto.String(params.Title),
		ArtworkSHA256:               append([]byte(nil), params.ArtworkSHA256...),
		ArtworkEncSHA256:            append([]byte(nil), params.ArtworkEncSHA256...),
		ArtworkMediaKey:             append([]byte(nil), params.ArtworkMediaKey...),
		CountryBlocklist:            append([]byte(nil), params.CountryBlocklist...),
		DerivedContentStartTimeInMS: proto.Int64(0),
	}
	if params.ArtistAttribution != "" {
		embedded.ArtistAttribution = proto.String(params.ArtistAttribution)
	}
	if params.ArtworkDirectPath != "" {
		embedded.ArtworkDirectPath = proto.String(params.ArtworkDirectPath)
	}
	if params.IsExplicit {
		embedded.IsExplicit = proto.Bool(true)
	}
	if params.SongStartTimeMS > 0 {
		embedded.MusicSongStartTimeInMS = proto.Int64(params.SongStartTimeMS)
	}
	if params.ClipDurationMS > 0 {
		embedded.OverlapDurationInMS = proto.Int64(params.ClipDurationMS)
	}

	music := &waE2E.MusicMessage{
		EmbeddedMusic: embedded,
		ContextInfo:   params.ContextInfo,
	}
	if params.SongURI != "" {
		music.SongUri = proto.String(params.SongURI)
	}
	if params.ArtworkURI != "" {
		music.ArtworkUri = proto.String(params.ArtworkURI)
	}
	if params.Style != MusicStyleUnknown {
		music.Style = proto.Int32(params.Style)
	}
	return &waE2E.Message{MusicMessage: music}, nil
}
