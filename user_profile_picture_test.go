// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/keys"
)

func TestGetProfilePictureInfoTypesAndStanza(t *testing.T) {
	targetJID := types.NewJID("15551234567", types.DefaultUserServer)
	wantHash := []byte("synthetic-hash")

	cases := []struct {
		name     string
		params   *GetProfilePictureParams
		wantType string
	}{
		{name: "default image", params: nil, wantType: "image"},
		{name: "preview flag", params: &GetProfilePictureParams{Preview: true}, wantType: "preview"},
		{name: "explicit cover", params: &GetProfilePictureParams{Type: types.ProfilePictureTypeCover}, wantType: "cover"},
		{name: "explicit image overrides preview", params: &GetProfilePictureParams{Type: types.ProfilePictureTypeImage, Preview: true}, wantType: "image"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cli := newProfilePictureTestClient(t)
			sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				pic := node.GetChildByTag("picture")
				picType := pic.AttrGetter().String("type")
				return iqResult(node, waBinary.Node{
					Tag: "picture",
					Attrs: waBinary.Attrs{
						"id":          "pic-42",
						"type":        picType,
						"url":         "https://example.test/pic/" + picType,
						"direct_path": "/v/t61/" + picType,
						"hash":        base64.StdEncoding.EncodeToString(wantHash),
					},
				})
			})

			info, err := cli.GetProfilePictureInfo(context.Background(), targetJID, tc.params)
			if err != nil {
				t.Fatalf("GetProfilePictureInfo failed: %v", err)
			}
			iqs := sent.iqs()
			if len(iqs) != 1 {
				t.Fatalf("expected 1 IQ, got %d", len(iqs))
			}
			iq := iqs[0]
			ag := iq.AttrGetter()
			if ag.String("xmlns") != "w:profile:picture" || ag.String("type") != "get" || ag.JID("to") != types.ServerJID || ag.JID("target") != targetJID {
				t.Fatalf("unexpected IQ attrs: %+v", iq.Attrs)
			}
			pic, ok := iq.GetOptionalChildByTag("picture")
			if !ok {
				t.Fatalf("missing <picture> child in IQ: %+v", iq)
			}
			pag := pic.AttrGetter()
			if pag.String("query") != "url" || pag.String("type") != tc.wantType {
				t.Fatalf("unexpected <picture> attrs: %+v (want type=%q)", pic.Attrs, tc.wantType)
			}
			if info.ID != "pic-42" || info.Type != tc.wantType || info.URL != "https://example.test/pic/"+tc.wantType || info.DirectPath != "/v/t61/"+tc.wantType || !bytes.Equal(info.Hash, wantHash) {
				t.Fatalf("unexpected ProfilePictureInfo: %+v", info)
			}
		})
	}
}

func TestGetProfilePictureInfoRejectsUnsupportedTypeAndMalformedResponse(t *testing.T) {
	targetJID := types.NewJID("15551234567", types.DefaultUserServer)

	t.Run("unsupported type", func(t *testing.T) {
		cli := newProfilePictureTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node)
		})
		if _, err := cli.GetProfilePictureInfo(context.Background(), targetJID, &GetProfilePictureParams{Type: "bogus"}); err == nil {
			t.Fatal("expected error for unsupported picture type")
		}
		if len(sent.iqs()) != 0 {
			t.Fatalf("invalid type should not send IQ, sent %d", len(sent.iqs()))
		}
	})

	t.Run("cover rejected for community query", func(t *testing.T) {
		cli := newProfilePictureTestClient(t)
		sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node)
		})
		groupJID := types.NewJID("120363000000001", types.GroupServer)
		if _, err := cli.GetProfilePictureInfo(context.Background(), groupJID, &GetProfilePictureParams{
			Type:        types.ProfilePictureTypeCover,
			IsCommunity: true,
		}); err == nil {
			t.Fatal("expected error for cover type on community query")
		}
		if len(sent.iqs()) != 0 {
			t.Fatalf("invalid community cover query should not send IQ, sent %d", len(sent.iqs()))
		}
	})

	t.Run("malformed response missing url", func(t *testing.T) {
		cli := newProfilePictureTestClient(t)
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			return iqResult(node, waBinary.Node{
				Tag:   "picture",
				Attrs: waBinary.Attrs{"id": "pic-42", "type": "cover"},
			})
		})
		if _, err := cli.GetProfilePictureInfo(context.Background(), targetJID, &GetProfilePictureParams{Type: types.ProfilePictureTypeCover}); err == nil {
			t.Fatal("expected error for malformed response missing url and direct_path")
		}
	})

	t.Run("status 304 and 204", func(t *testing.T) {
		for _, tc := range []struct {
			status  string
			wantErr error
		}{
			{status: "304", wantErr: nil},
			{status: "204", wantErr: ErrProfilePictureNotSet},
		} {
			cli := newProfilePictureTestClient(t)
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				return iqResult(node, waBinary.Node{
					Tag:   "picture",
					Attrs: waBinary.Attrs{"status": tc.status},
				})
			})
			info, err := cli.GetProfilePictureInfo(context.Background(), targetJID, &GetProfilePictureParams{
				Type:       types.ProfilePictureTypeCover,
				ExistingID: "pic-41",
			})
			if !errors.Is(err, tc.wantErr) || info != nil {
				t.Fatalf("status=%s got info=%+v err=%v, want nil/%v", tc.status, info, err, tc.wantErr)
			}
		}
	})
}

func newProfilePictureTestClient(t *testing.T) *Client {
	t.Helper()
	lid := types.NewJID("123456789", types.HiddenUserServer)
	device := &store.Device{
		NoiseKey:       keys.NewKeyPair(),
		IdentityKey:    keys.NewKeyPair(),
		RegistrationID: 1,
		ID:             &lid,
		LID:            lid,
	}
	device.SignedPreKey = device.IdentityKey.CreateSignedPreKey(1)
	noop := &store.NoopStore{}
	device.SetAllStores(noop)
	device.LIDs = noop
	device.Container = noop
	device.Initialized = true

	cli := NewClient(device, nil)
	cli.DisablePostConnectPassiveIQ = true
	return cli
}
