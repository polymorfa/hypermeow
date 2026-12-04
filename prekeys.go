// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"slices"
	"time"

	"go.mau.fi/libsignal/ecc"
	"go.mau.fi/libsignal/keys/identity"
	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/state/record"
	"go.mau.fi/libsignal/util/optional"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/util/keys"
)

const (
	// WantedPreKeyCount is the number of prekeys that the client should upload to the WhatsApp servers in a single batch.
	WantedPreKeyCount = 50
	// MinPreKeyCount is the number of prekeys when the client will upload a new batch of prekeys to the WhatsApp servers.
	MinPreKeyCount = 5
)

func (cli *Client) getServerPreKeyCount(ctx context.Context) (int, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      "get",
		To:        types.ServerJID,
		Content: []waBinary.Node{
			{Tag: "count"},
		},
	})
	if err != nil {
		return 0, fmt.Errorf("failed to get prekey count on server: %w", err)
	}
	count := resp.GetChildByTag("count")
	ag := count.AttrGetter()
	val := ag.Int("value")
	return val, ag.Error()
}

func (cli *Client) uploadPreKeys(ctx context.Context, initialUpload bool) {
	cli.uploadPreKeysLock.Lock()
	defer cli.uploadPreKeysLock.Unlock()
	if cli.lastPreKeyUpload.Add(10 * time.Minute).After(time.Now()) {
		sc, _ := cli.getServerPreKeyCount(ctx)
		if sc >= WantedPreKeyCount {
			cli.Log.Debugf("Canceling prekey upload request due to likely race condition")
			return
		}
	}
	var registrationIDBytes [4]byte
	binary.BigEndian.PutUint32(registrationIDBytes[:], cli.Store.RegistrationID)
	wantedCount := WantedPreKeyCount
	if initialUpload {
		wantedCount = 812
	}
	preKeys, err := cli.Store.PreKeys.GetOrGenPreKeys(ctx, uint32(wantedCount))
	if err != nil {
		cli.Log.Errorf("Failed to get prekeys to upload: %v", err)
		return
	}
	err = cli.resetKyberPreKeysMigrated(ctx)
	if err != nil {
		cli.Log.Errorf("Failed to reset kyber prekey upload state: %v", err)
		return
	}
	cli.Log.Infof("Uploading %d new prekeys to server", len(preKeys))
	_, err = cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      "set",
		To:        types.ServerJID,
		Content: []waBinary.Node{
			{Tag: "registration", Content: registrationIDBytes[:]},
			{Tag: "type", Content: []byte{ecc.DjbType}},
			{Tag: "identity", Content: cli.Store.IdentityKey.Pub[:]},
			{Tag: "list", Content: preKeysToNodes(preKeys)},
			preKeyToNode(cli.Store.SignedPreKey),
		},
	})
	if err != nil {
		cli.Log.Errorf("Failed to send request to upload prekeys: %v", err)
		return
	}
	cli.Log.Debugf("Got response to uploading prekeys")
	err = cli.Store.PreKeys.MarkPreKeysAsUploaded(ctx, preKeys[len(preKeys)-1].KeyID)
	if err != nil {
		cli.Log.Warnf("Failed to mark prekeys as uploaded: %v", err)
		return
	}
	cli.lastPreKeyUpload = time.Now()
	cli.PreKeysUploaded.Set()
}

func (cli *Client) fetchPreKeysNoError(ctx context.Context, retryDevices []types.JID, pqSupport bool) map[types.JID]*prekey.Bundle {
	if len(retryDevices) == 0 {
		return nil
	}
	bundlesResp, err := cli.fetchPreKeys(ctx, retryDevices, pqSupport)
	if err != nil {
		cli.Log.Warnf("Failed to fetch prekeys for %v with no existing session: %v", retryDevices, err)
		return nil
	}
	bundles := make(map[types.JID]*prekey.Bundle, len(retryDevices))
	for _, jid := range retryDevices {
		resp := bundlesResp[jid]
		if resp.err != nil {
			cli.Log.Warnf("Failed to fetch prekey for %s: %v", jid, resp.err)
			continue
		}
		bundles[jid] = resp.bundle
	}
	return bundles
}

type preKeyResp struct {
	bundle *prekey.Bundle
	err    error
}

func (cli *Client) fetchPreKeys(ctx context.Context, users []types.JID, pqSupport bool) (map[types.JID]preKeyResp, error) {
	requests := make([]waBinary.Node, len(users))
	for i, user := range users {
		requests[i].Tag = "user"
		requests[i].Attrs = waBinary.Attrs{
			"jid":    user,
			"reason": "identity",
		}
	}
	keyNode := waBinary.Node{
		Tag:     "key",
		Content: requests,
	}
	if pqSupport {
		keyNode.Attrs = waBinary.Attrs{"pqsupport": "true"}
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      "get",
		To:        types.ServerJID,
		Content:   []waBinary.Node{keyNode},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to send prekey request: %w", err)
	} else if len(resp.GetChildren()) == 0 {
		return nil, fmt.Errorf("got empty response to prekey request")
	}
	list := resp.GetChildByTag("list")
	respData := make(map[types.JID]preKeyResp)
	for _, child := range list.GetChildren() {
		if child.Tag != "user" {
			continue
		}
		jid := child.AttrGetter().JID("jid")
		bundle, err := nodeToPreKeyBundle(uint32(jid.Device), child)
		respData[jid] = preKeyResp{bundle, err}
	}
	return respData, nil
}

func preKeyToNode(key *keys.PreKey) waBinary.Node {
	var keyID [4]byte
	binary.BigEndian.PutUint32(keyID[:], key.KeyID)
	node := waBinary.Node{
		Tag: "key",
		Content: []waBinary.Node{
			{Tag: "id", Content: keyID[1:]},
			{Tag: "value", Content: key.Pub[:]},
		},
	}
	if key.Signature != nil {
		node.Tag = "skey"
		node.Content = append(node.GetChildren(), waBinary.Node{
			Tag:     "signature",
			Content: key.Signature[:],
		})
	}
	return node
}

func nodeToPreKeyBundle(deviceID uint32, node waBinary.Node) (*prekey.Bundle, error) {
	errorNode, ok := node.GetOptionalChildByTag("error")
	if ok && errorNode.Tag == "error" {
		return nil, fmt.Errorf("got error getting prekeys: %s", &errorNode)
	}

	registrationBytes, ok := node.GetChildByTag("registration").Content.([]byte)
	if !ok || len(registrationBytes) != 4 {
		return nil, fmt.Errorf("invalid registration ID in prekey response")
	}
	registrationID := binary.BigEndian.Uint32(registrationBytes)

	keysNode, ok := node.GetOptionalChildByTag("keys")
	if !ok {
		keysNode = node
	}

	identityKeyRaw, ok := keysNode.GetChildByTag("identity").Content.([]byte)
	if !ok || len(identityKeyRaw) != 32 {
		return nil, fmt.Errorf("invalid identity key in prekey response")
	}
	identityKeyPub := *(*[32]byte)(identityKeyRaw)

	preKeyNode, ok := keysNode.GetOptionalChildByTag("key")
	preKey := &keys.PreKey{}
	if ok {
		var err error
		preKey, err = nodeToPreKey(preKeyNode)
		if err != nil {
			return nil, fmt.Errorf("invalid prekey in prekey response: %w", err)
		}
	}

	signedPreKey, err := nodeToPreKey(keysNode.GetChildByTag("skey"))
	if err != nil {
		return nil, fmt.Errorf("invalid signed prekey in prekey response: %w", err)
	}

	var bundle *prekey.Bundle
	if ok {
		bundle = prekey.NewBundle(registrationID, deviceID,
			optional.NewOptionalUint32(preKey.KeyID), signedPreKey.KeyID,
			ecc.NewDjbECPublicKey(*preKey.Pub), ecc.NewDjbECPublicKey(*signedPreKey.Pub), *signedPreKey.Signature,
			identity.NewKey(ecc.NewDjbECPublicKey(identityKeyPub)))
	} else {
		bundle = prekey.NewBundle(registrationID, deviceID, optional.NewEmptyUint32(), signedPreKey.KeyID,
			nil, ecc.NewDjbECPublicKey(*signedPreKey.Pub), *signedPreKey.Signature,
			identity.NewKey(ecc.NewDjbECPublicKey(identityKeyPub)))
	}
	if kyberNode, ok := keysNode.GetOptionalChildByTag("pqkey"); ok {
		addKyberPreKeyToBundle(bundle, kyberNode)
	} else if kyberNode, ok = keysNode.GetOptionalChildByTag("pq"); ok {
		addKyberPreKeyToBundle(bundle, kyberNode)
	}

	return bundle, nil
}

func nodeToPreKey(node waBinary.Node) (*keys.PreKey, error) {
	key := keys.PreKey{
		KeyPair:   keys.KeyPair{},
		KeyID:     0,
		Signature: nil,
	}
	if id := node.GetChildByTag("id"); id.Tag != "id" {
		return nil, fmt.Errorf("prekey node doesn't contain ID tag")
	} else if idBytes, ok := id.Content.([]byte); !ok {
		return nil, fmt.Errorf("prekey ID has unexpected content (%T)", id.Content)
	} else if len(idBytes) != 3 {
		return nil, fmt.Errorf("prekey ID has unexpected number of bytes (%d, expected 3)", len(idBytes))
	} else {
		key.KeyID = binary.BigEndian.Uint32(append([]byte{0}, idBytes...))
	}
	if pubkey := node.GetChildByTag("value"); pubkey.Tag != "value" {
		return nil, fmt.Errorf("prekey node doesn't contain value tag")
	} else if pubkeyBytes, ok := pubkey.Content.([]byte); !ok {
		return nil, fmt.Errorf("prekey value has unexpected content (%T)", pubkey.Content)
	} else if len(pubkeyBytes) != 32 {
		return nil, fmt.Errorf("prekey value has unexpected number of bytes (%d, expected 32)", len(pubkeyBytes))
	} else {
		key.KeyPair.Pub = (*[32]byte)(pubkeyBytes)
	}
	if node.Tag == "skey" {
		if sig := node.GetChildByTag("signature"); sig.Tag != "signature" {
			return nil, fmt.Errorf("prekey node doesn't contain signature tag")
		} else if sigBytes, ok := sig.Content.([]byte); !ok {
			return nil, fmt.Errorf("prekey signature has unexpected content (%T)", sig.Content)
		} else if len(sigBytes) != 64 {
			return nil, fmt.Errorf("prekey signature has unexpected number of bytes (%d, expected 64)", len(sigBytes))
		} else {
			key.Signature = (*[64]byte)(sigBytes)
		}
	}
	return &key, nil
}

func preKeysToNodes(prekeys []*keys.PreKey) []waBinary.Node {
	nodes := make([]waBinary.Node, len(prekeys))
	for i, key := range prekeys {
		nodes[i] = preKeyToNode(key)
	}
	return nodes
}

func digestKeyID(node waBinary.Node) (uint32, bool) {
	id, ok := node.GetChildByTag("id").Content.([]byte)
	if !ok || len(id) != 3 {
		return 0, false
	}
	return binary.BigEndian.Uint32(append([]byte{0}, id...)), true
}

func digestKeyIDList(node waBinary.Node) ([]uint32, bool) {
	ids := make([]uint32, 0, len(node.GetChildren()))
	for _, child := range node.GetChildrenByTag("id") {
		id, ok := child.Content.([]byte)
		if !ok || len(id) != 3 {
			return nil, false
		}
		ids = append(ids, binary.BigEndian.Uint32(append([]byte{0}, id...)))
	}
	return ids, true
}

// validatePreKeyDigest compares the server's digest of the uploaded prekeys with the local keys,
// and uploads new prekeys if they don't match.
func (cli *Client) validatePreKeyDigest(ctx context.Context) error {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      iqGet,
		To:        types.ServerJID,
		Content:   []waBinary.Node{{Tag: "digest"}},
	})
	if err != nil {
		return fmt.Errorf("failed to get prekey digest: %w", err)
	}
	digest, ok := resp.GetOptionalChildByTag("digest")
	if !ok {
		return &ElementMissingError{Tag: "digest", In: "prekey digest response"}
	}
	mismatch, err := cli.comparePreKeyDigest(ctx, digest)
	if err != nil {
		return err
	} else if mismatch == "" {
		return nil
	}
	cli.Log.Warnf("Prekey digest mismatch (%s), uploading new prekeys", mismatch)
	cli.uploadPreKeysLock.Lock()
	// The server having enough prekeys doesn't fix a mismatch, so don't skip the upload if one was done recently.
	cli.lastPreKeyUpload = time.Time{}
	cli.uploadPreKeysLock.Unlock()
	cli.uploadPreKeys(ctx, false)
	return cli.uploadKyberPreKeys(ctx)
}

func (cli *Client) comparePreKeyDigest(ctx context.Context, digest waBinary.Node) (string, error) {
	regIDBytes, ok := digest.GetChildByTag("registration").Content.([]byte)
	if !ok || len(regIDBytes) != 4 {
		return "", fmt.Errorf("invalid registration ID in prekey digest")
	}
	preKeyIDs, ok := digestKeyIDList(digest.GetChildByTag("list"))
	if !ok {
		return "", fmt.Errorf("invalid prekey list in prekey digest")
	}
	signedPreKeyID, ok := digestKeyID(digest.GetChildByTag("skey"))
	if !ok {
		return "", fmt.Errorf("invalid signed prekey ID in prekey digest")
	}
	expectedHash, _ := digest.GetChildByTag("hash").Content.([]byte)
	var h hash.Hash
	switch len(expectedHash) {
	case sha1.Size:
		h = sha1.New()
	case sha256.Size:
		h = sha256.New()
	default:
		return "", fmt.Errorf("invalid hash length %d in prekey digest", len(expectedHash))
	}
	if binary.BigEndian.Uint32(regIDBytes) != cli.Store.RegistrationID {
		return "registration ID mismatch", nil
	} else if signedPreKeyID != cli.Store.SignedPreKey.KeyID {
		return "signed prekey ID mismatch", nil
	}
	h.Write(cli.Store.IdentityKey.Pub[:])
	h.Write(cli.Store.SignedPreKey.Pub[:])
	h.Write(cli.Store.SignedPreKey.Signature[:])
	for _, id := range preKeyIDs {
		key, err := cli.Store.PreKeys.GetPreKey(ctx, id)
		if err != nil {
			return "", fmt.Errorf("failed to get prekey %d: %w", id, err)
		} else if key == nil {
			return fmt.Sprintf("unknown prekey %d", id), nil
		}
		h.Write(key.Pub[:])
	}
	if len(expectedHash) == sha256.Size {
		mismatch, err := cli.hashKyberPreKeyDigest(ctx, h, digest)
		if err != nil || mismatch != "" {
			return mismatch, err
		}
	}
	if !bytes.Equal(h.Sum(nil), expectedHash) {
		return "hash mismatch", nil
	}
	return "", nil
}

func (cli *Client) hashKyberPreKeyDigest(ctx context.Context, h hash.Hash, digest waBinary.Node) (string, error) {
	getKey := func(id uint32, lastResort bool) (*record.KyberPreKey, error) {
		if !cli.pqPreKeysEnabled() {
			return nil, nil
		}
		key, err := cli.Store.KyberPreKeys.GetKyberPreKey(ctx, id)
		if err != nil {
			return nil, fmt.Errorf("failed to get kyber prekey %d: %w", id, err)
		} else if key == nil || key.LastResort != lastResort {
			return nil, nil
		}
		return key, nil
	}
	if lastResortNode, ok := digest.GetOptionalChildByTag("pq_last_resort_key"); ok {
		if id, ok := digestKeyID(lastResortNode); ok {
			key, err := getKey(id, true)
			if err != nil {
				return "", err
			} else if key == nil {
				return fmt.Sprintf("unknown kyber last resort key %d", id), nil
			}
			pub, err := key.PublicKey()
			if err != nil {
				return "", err
			}
			h.Write(pub)
			h.Write(key.Signature)
		}
	}
	listNode, ok := digest.GetOptionalChildByTag("pq_list")
	if !ok {
		return "", nil
	}
	ids, ok := digestKeyIDList(listNode)
	if !ok {
		return "", nil
	}
	slices.Sort(ids)
	for _, id := range ids {
		key, err := getKey(id, false)
		if err != nil {
			return "", err
		} else if key == nil {
			return fmt.Sprintf("unknown kyber prekey %d", id), nil
		}
		pub, err := key.PublicKey()
		if err != nil {
			return "", err
		}
		h.Write(pub)
	}
	return "", nil
}
