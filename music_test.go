// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"slices"
	"testing"

	"github.com/polymorfa/hypermeow/proto/waE2E"
)

func TestMusicMessageStanzaAttributesAndBuilder(t *testing.T) {
	blocklist, err := EncodeMusicCountryBlocklist([]string{"us", "GB"})
	if err != nil {
		t.Fatalf("EncodeMusicCountryBlocklist: %v", err)
	}
	if string(blocklist) != "USGB" {
		t.Fatalf("blocklist = %q, want USGB", string(blocklist))
	}
	if decoded := DecodeMusicCountryBlocklist(blocklist); !slices.Equal(decoded, []string{"US", "GB"}) {
		t.Fatalf("DecodeMusicCountryBlocklist = %v, want [US GB]", decoded)
	}
	if decoded := DecodeMusicCountryBlocklist([]byte("US9!FRX")); !slices.Equal(decoded, []string{"US", "FR"}) {
		t.Fatalf("DecodeMusicCountryBlocklist malformed = %v, want [US FR]", decoded)
	}
	if _, err := EncodeMusicCountryBlocklist([]string{"USA"}); err == nil {
		t.Fatal("expected error for 3-letter country code")
	}

	msg, err := BuildMusicMessage(MusicMessageParams{
		MusicContentMediaID: "media-1",
		SongID:              "song-1",
		Author:              "Artist",
		Title:               "Track",
		SongURI:             "https://scontent.fbcdn.net/song.mp4",
		ArtworkURI:          "https://mmg.whatsapp.net/art.jpg",
		CountryBlocklist:    blocklist,
		IsExplicit:          true,
		SongStartTimeMS:     10000,
		ClipDurationMS:      MusicDefaultClipMS,
		Style:               MusicStyleVinyl,
	})
	if err != nil {
		t.Fatalf("BuildMusicMessage: %v", err)
	}
	if got := getTypeFromMessage(msg); got != "media" {
		t.Fatalf("getTypeFromMessage(music) = %q, want media", got)
	}
	if got := getMediaTypeFromMessage(msg); got != "music" {
		t.Fatalf("getMediaTypeFromMessage(music) = %q, want music", got)
	}
	ephemeral := &waE2E.Message{EphemeralMessage: &waE2E.FutureProofMessage{Message: msg}}
	if got := getMediaTypeFromMessage(ephemeral); got != "music" {
		t.Fatalf("getMediaTypeFromMessage(ephemeral music) = %q, want music", got)
	}
	mm := msg.GetMusicMessage()
	if mm.GetEmbeddedMusic().GetDerivedContentStartTimeInMS() != 0 || mm.GetEmbeddedMusic().DerivedContentStartTimeInMS == nil {
		t.Fatal("DerivedContentStartTimeInMS must be explicitly set to 0")
	}
	if mm.GetStyle() != MusicStyleVinyl || mm.GetEmbeddedMusic().GetOverlapDurationInMS() != MusicDefaultClipMS {
		t.Fatalf("unexpected music message fields: %+v", mm)
	}

	// Validation errors.
	badCases := []struct {
		name   string
		params MusicMessageParams
	}{
		{
			name:   "missing media ID",
			params: MusicMessageParams{SongID: "s", Author: "a", Title: "t"},
		},
		{
			name:   "missing title",
			params: MusicMessageParams{MusicContentMediaID: "m", SongID: "s", Author: "a"},
		},
		{
			name:   "http URI rejected",
			params: MusicMessageParams{MusicContentMediaID: "m", SongID: "s", Author: "a", Title: "t", SongURI: "http://scontent.fbcdn.net/a.mp4"},
		},
		{
			name:   "non-allowlisted host rejected",
			params: MusicMessageParams{MusicContentMediaID: "m", SongID: "s", Author: "a", Title: "t", ArtworkURI: "https://example.com/art.jpg"},
		},
		{
			name:   "clip duration above max",
			params: MusicMessageParams{MusicContentMediaID: "m", SongID: "s", Author: "a", Title: "t", ClipDurationMS: MusicMaxClipMS + 1},
		},
		{
			name:   "negative start time",
			params: MusicMessageParams{MusicContentMediaID: "m", SongID: "s", Author: "a", Title: "t", SongStartTimeMS: -1},
		},
		{
			name:   "invalid style",
			params: MusicMessageParams{MusicContentMediaID: "m", SongID: "s", Author: "a", Title: "t", Style: 99},
		},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := BuildMusicMessage(tc.params); err == nil {
				t.Errorf("expected error for %s", tc.name)
			}
		})
	}
}
