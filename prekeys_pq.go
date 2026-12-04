// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/mlkem"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"go.mau.fi/libsignal/keys/prekey"
	"go.mau.fi/libsignal/state/record"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types"
)

const (
	kyberPreKeyBatchSize   = 10
	kyberPreKeyServerCount = 200
)

type kyberPreKeySet struct {
	start      uint32
	lastResort *record.KyberPreKey
	preKeys    []*record.KyberPreKey
}

func (cli *Client) pqPreKeysEnabled() bool {
	return cli.EnablePQPreKeys && cli.MessengerConfig == nil && cli.Store.KyberPreKeys != nil
}

func (cli *Client) pqSessionsEnabled() bool {
	return cli.EnablePQSessions && cli.pqPreKeysEnabled()
}

func kyberPreKeyID(start, offset uint32) uint32 {
	return (start + offset) % record.KyberPreKeyIDLimit
}

func isKyberPreKeyUploadRejected(err error) bool {
	var iqErr *IQError
	return errors.As(err, &iqErr) && iqErr.Code >= 400 && iqErr.Code < 500
}

// uploadKyberPreKeys uploads a new set of Kyber prekeys if they haven't been uploaded since the last classic prekey upload.
// The set contains a last resort key and the first batch, then the rest of the keys are added in batches.
func (cli *Client) uploadKyberPreKeys(ctx context.Context) error {
	if !cli.pqPreKeysEnabled() {
		return nil
	}
	cli.uploadPreKeysLock.Lock()
	defer cli.uploadPreKeysLock.Unlock()
	if migrated, err := cli.Store.KyberPreKeys.GetKyberPreKeysMigrated(ctx); err != nil {
		return fmt.Errorf("failed to check kyber prekey upload state: %w", err)
	} else if migrated {
		return nil
	}
	set, err := cli.getKyberPreKeySet(ctx)
	if err != nil {
		return err
	}
	resent := set == cli.pendingKyberPreKeys
	cli.pendingKyberPreKeys = nil
	allKeys := append([]*record.KyberPreKey{set.lastResort}, set.preKeys...)
	lastResortNode, err := kyberPreKeyToNode("pq_last_resort_key", set.lastResort)
	if err != nil {
		return err
	}
	listNode, err := kyberPreKeysToListNode(set.preKeys)
	if err != nil {
		return err
	}
	cli.Log.Infof("Uploading %d new kyber prekeys to server", len(allKeys))
	_, err = cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      iqSet,
		To:        types.ServerJID,
		Content:   []waBinary.Node{lastResortNode, listNode},
	})
	if err != nil {
		// The server may have stored the keys if the request failed for other reasons,
		// so they're kept and the same set is sent again next time.
		// A resent set may have been stored by an earlier attempt even if it's rejected now.
		if !isKyberPreKeyUploadRejected(err) {
			cli.pendingKyberPreKeys = set
		} else if !resent {
			cli.removeKyberPreKeys(ctx, allKeys)
		}
		return fmt.Errorf("failed to upload kyber prekeys: %w", err)
	}
	err = cli.Store.KyberPreKeys.MarkKyberPreKeysAsUploaded(ctx, kyberPreKeyIDs(allKeys))
	if err != nil {
		return fmt.Errorf("failed to mark kyber prekeys as uploaded: %w", err)
	}
	err = cli.Store.KyberPreKeys.SetKyberPreKeysMigrated(ctx, true)
	if err != nil {
		return fmt.Errorf("failed to save kyber prekey upload state: %w", err)
	}
	uploaded := uint32(len(set.preKeys))
	for uploaded < kyberPreKeyServerCount {
		err = cli.addKyberPreKeys(ctx, set.start, uploaded, min(kyberPreKeyBatchSize, kyberPreKeyServerCount-uploaded))
		if err != nil {
			cli.Log.Warnf("Kyber prekey upload incomplete, only %d/%d keys uploaded: %v", uploaded, kyberPreKeyServerCount, err)
			return nil
		}
		uploaded += min(kyberPreKeyBatchSize, kyberPreKeyServerCount-uploaded)
	}
	return nil
}

// getKyberPreKeySet returns the set whose previous upload failed with an unknown result,
// or generates a new set if there isn't one or its keys have changed in the store.
func (cli *Client) getKyberPreKeySet(ctx context.Context) (*kyberPreKeySet, error) {
	if set := cli.pendingKyberPreKeys; set != nil {
		reusable := true
		for _, key := range append([]*record.KyberPreKey{set.lastResort}, set.preKeys...) {
			stored, err := cli.Store.KyberPreKeys.GetKyberPreKey(ctx, key.ID)
			if err != nil {
				return nil, fmt.Errorf("failed to get kyber prekey %d: %w", key.ID, err)
			} else if stored == nil || !bytes.Equal(stored.Seed, key.Seed) {
				reusable = false
				break
			}
		}
		if reusable {
			return set, nil
		}
	}
	start, err := cli.Store.KyberPreKeys.ReserveKyberPreKeyIDs(ctx, kyberPreKeyServerCount+1)
	if err != nil {
		return nil, fmt.Errorf("failed to reserve kyber prekey IDs: %w", err)
	}
	lastResort, err := record.GenerateKyberPreKey(kyberPreKeyID(start, kyberPreKeyServerCount), cli.Store.GetIdentityKeyPair(), time.Now().UnixMilli(), true)
	if err != nil {
		return nil, fmt.Errorf("failed to generate kyber last resort key: %w", err)
	}
	preKeys, err := cli.generateKyberPreKeys(start, 0, kyberPreKeyBatchSize)
	if err != nil {
		return nil, err
	}
	err = cli.Store.KyberPreKeys.PutKyberPreKeys(ctx, append([]*record.KyberPreKey{lastResort}, preKeys...))
	if err != nil {
		return nil, fmt.Errorf("failed to store kyber prekeys: %w", err)
	}
	return &kyberPreKeySet{start: start, lastResort: lastResort, preKeys: preKeys}, nil
}

// replenishKyberPreKeys adds one batch of Kyber prekeys after the server says it's running low.
func (cli *Client) replenishKyberPreKeys(ctx context.Context) error {
	if !cli.pqPreKeysEnabled() {
		return nil
	}
	cli.uploadPreKeysLock.Lock()
	defer cli.uploadPreKeysLock.Unlock()
	if migrated, err := cli.Store.KyberPreKeys.GetKyberPreKeysMigrated(ctx); err != nil {
		return fmt.Errorf("failed to check kyber prekey upload state: %w", err)
	} else if !migrated {
		return nil
	}
	start, err := cli.Store.KyberPreKeys.ReserveKyberPreKeyIDs(ctx, kyberPreKeyBatchSize)
	if err != nil {
		return fmt.Errorf("failed to reserve kyber prekey IDs: %w", err)
	}
	return cli.addKyberPreKeys(ctx, start, 0, kyberPreKeyBatchSize)
}

func (cli *Client) addKyberPreKeys(ctx context.Context, start, offset, count uint32) error {
	preKeys, err := cli.generateKyberPreKeys(start, offset, count)
	if err != nil {
		return err
	}
	listNode, err := kyberPreKeysToListNode(preKeys)
	if err != nil {
		return err
	}
	err = cli.Store.KyberPreKeys.PutKyberPreKeys(ctx, preKeys)
	if err != nil {
		return fmt.Errorf("failed to store kyber prekeys: %w", err)
	}
	_, err = cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      iqSet,
		To:        types.ServerJID,
		Content: []waBinary.Node{
			{Tag: "op", Attrs: waBinary.Attrs{"mode": "add"}},
			listNode,
		},
	})
	if err != nil {
		if isKyberPreKeyUploadRejected(err) {
			cli.removeKyberPreKeys(ctx, preKeys)
		}
		return fmt.Errorf("failed to add kyber prekeys: %w", err)
	}
	err = cli.Store.KyberPreKeys.MarkKyberPreKeysAsUploaded(ctx, kyberPreKeyIDs(preKeys))
	if err != nil {
		return fmt.Errorf("failed to mark kyber prekeys as uploaded: %w", err)
	}
	return nil
}

// resetKyberPreKeysMigrated must be called before uploading classic prekeys, as the classic upload replaces the Kyber prekeys on the server.
func (cli *Client) resetKyberPreKeysMigrated(ctx context.Context) error {
	if cli.Store.KyberPreKeys == nil {
		return nil
	}
	return cli.Store.KyberPreKeys.SetKyberPreKeysMigrated(ctx, false)
}

func (cli *Client) generateKyberPreKeys(start, offset, count uint32) ([]*record.KyberPreKey, error) {
	identityKeyPair := cli.Store.GetIdentityKeyPair()
	ts := time.Now().UnixMilli()
	preKeys := make([]*record.KyberPreKey, count)
	for i := range preKeys {
		var err error
		preKeys[i], err = record.GenerateKyberPreKey(kyberPreKeyID(start, offset+uint32(i)), identityKeyPair, ts, false)
		if err != nil {
			return nil, fmt.Errorf("failed to generate kyber prekey: %w", err)
		}
	}
	return preKeys, nil
}

func (cli *Client) removeKyberPreKeys(ctx context.Context, keys []*record.KyberPreKey) {
	err := cli.Store.KyberPreKeys.RemoveKyberPreKeys(ctx, kyberPreKeyIDs(keys))
	if err != nil {
		cli.Log.Warnf("Failed to remove rejected kyber prekeys: %v", err)
	}
}

func kyberPreKeyIDs(keys []*record.KyberPreKey) []uint32 {
	ids := make([]uint32, len(keys))
	for i, key := range keys {
		ids[i] = key.ID
	}
	return ids
}

func kyberPreKeyToNode(tag string, key *record.KyberPreKey) (waBinary.Node, error) {
	pub, err := key.PublicKey()
	if err != nil {
		return waBinary.Node{}, fmt.Errorf("failed to get public key of kyber prekey %d: %w", key.ID, err)
	}
	var keyID [4]byte
	binary.BigEndian.PutUint32(keyID[:], key.ID)
	return waBinary.Node{
		Tag: tag,
		Content: []waBinary.Node{
			{Tag: "id", Content: keyID[1:]},
			{Tag: "value", Content: pub},
			{Tag: "signature", Content: key.Signature},
		},
	}, nil
}

func kyberPreKeysToListNode(keys []*record.KyberPreKey) (waBinary.Node, error) {
	nodes := make([]waBinary.Node, len(keys))
	for i, key := range keys {
		var err error
		nodes[i], err = kyberPreKeyToNode("key", key)
		if err != nil {
			return waBinary.Node{}, err
		}
	}
	return waBinary.Node{Tag: "pq_list", Content: nodes}, nil
}

// getKyberLastResortKeyNode returns the last resort key to include in retry receipts to one-to-one chats.
func (cli *Client) getKyberLastResortKeyNode(ctx context.Context) (waBinary.Node, bool) {
	if !cli.pqSessionsEnabled() {
		return waBinary.Node{}, false
	} else if migrated, err := cli.Store.KyberPreKeys.GetKyberPreKeysMigrated(ctx); err != nil || !migrated {
		return waBinary.Node{}, false
	}
	key, err := cli.Store.KyberPreKeys.GetLatestKyberLastResortKey(ctx)
	if err != nil {
		cli.Log.Warnf("Failed to get kyber last resort key for retry receipt: %v", err)
		return waBinary.Node{}, false
	} else if key == nil {
		return waBinary.Node{}, false
	}
	node, err := kyberPreKeyToNode("pqkey", key)
	if err != nil {
		cli.Log.Warnf("Failed to encode kyber last resort key for retry receipt: %v", err)
		return waBinary.Node{}, false
	}
	return node, true
}

func addKyberPreKeyToBundle(bundle *prekey.Bundle, node waBinary.Node) {
	id, _ := node.GetChildByTag("id").Content.([]byte)
	pub, _ := node.GetChildByTag("value").Content.([]byte)
	sig, _ := node.GetChildByTag("signature").Content.([]byte)
	if len(id) == 3 && len(pub) == mlkem.EncapsulationKeySize1024 && len(sig) == 64 {
		bundle.SetKyberPreKey(binary.BigEndian.Uint32(append([]byte{0}, id...)), pub, sig)
	}
}

func bundleHasKyberPreKey(bundle *prekey.Bundle) bool {
	return bundle != nil && len(bundle.KyberPreKeyPublic()) > 0
}

func classicBundle(bundle *prekey.Bundle) *prekey.Bundle {
	if !bundleHasKyberPreKey(bundle) {
		return bundle
	}
	return prekey.NewBundle(
		bundle.RegistrationID(), bundle.DeviceID(), bundle.PreKeyID(), bundle.SignedPreKeyID(),
		bundle.PreKey(), bundle.SignedPreKey(), bundle.SignedPreKeySignature(), bundle.IdentityKey(),
	)
}

// canUsePQSession returns whether a post-quantum session may be used with the given device in a one-to-one chat.
func canUsePQSession(encryptionIdentity types.JID) bool {
	return encryptionIdentity.Server == types.HiddenUserServer && !encryptionIdentity.IsBot()
}

func hasPQSessionType(node *waBinary.Node) bool {
	for _, child := range node.GetChildren() {
		if child.Tag == "enc" && child.AttrGetter().OptionalString("session_type") == "pq" {
			return true
		}
	}
	return false
}
