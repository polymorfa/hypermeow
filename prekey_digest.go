// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"slices"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

// PreKeyDigestResult is the outcome of comparing the server's prekey digest
// with this device's keys, named like WARequestPreKeyDigestProtocol.compareData.
type PreKeyDigestResult string

const (
	PreKeyDigestOK                     PreKeyDigestResult = "ok"
	PreKeyDigestRegIDMismatch          PreKeyDigestResult = "RegIdMismatch"
	PreKeyDigestSignedPreKeyIDMismatch PreKeyDigestResult = "SignedPreKeyIdMismatch"
	PreKeyDigestUnknownPreKey          PreKeyDigestResult = "UnknownPreKey"
	PreKeyDigestHashMismatch           PreKeyDigestResult = "HashMismatch"
	preKeyDigestRetryReceiptMinimum                       = 3
	preKeyDigestLegacyHashSize                            = sha1.Size
	preKeyDigestPQHashSize                                = sha256.Size
	preKeyDigestMaxPreKeyIDs                              = 20000
	preKeyDigestMaxPQPreKeyIDs                            = 5000
)

// serverPreKeyDigest is the <digest> of a FetchDigest response
// (WASmaxPreKeysFetchDigestRPC).
type serverPreKeyDigest struct {
	regID           uint32
	signedPreKeyID  uint32
	preKeyIDs       []uint32
	hash            []byte
	pqPreKeyIDs     []uint32
	pqLastResortID  uint32
	hasPQLastResort bool
	isPQHash        bool
}

// ValidatePreKeyDigest asks the server for the digest of the keys it holds for
// this device and compares it with the local keys, as WhatsApp Web does before
// a third retry receipt (WARequestPreKeyDigest). On a mismatch it uploads a new
// set of prekeys; the classic upload re-runs the post-quantum upload when that
// gate is on. A request error is returned without an upload.
func (cli *Client) ValidatePreKeyDigest(ctx context.Context) (PreKeyDigestResult, error) {
	if cli == nil || cli.isShadow() || cli.isRemoteSignal() || cli.DisabledFeatures.Signal ||
		cli.MessengerConfig != nil || cli.Store == nil || cli.Store.RemoteKeys {
		return "", errors.New("prekey digest is unavailable for this client")
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      "get",
		To:        types.ServerJID,
		Content:   []waBinary.Node{{Tag: "digest"}},
	})
	if err != nil {
		return "", fmt.Errorf("failed to request prekey digest: %w", err)
	}
	digestNode, ok := resp.GetOptionalChildByTag("digest")
	if !ok {
		return "", errors.New("prekey digest response has no <digest>")
	}
	digest, err := parsePreKeyDigest(digestNode)
	if err != nil {
		return "", fmt.Errorf("failed to parse prekey digest: %w", err)
	}
	result, err := cli.comparePreKeyDigest(ctx, digest)
	if err != nil {
		return "", err
	}
	if result != PreKeyDigestOK {
		cli.Log.Warnf("Prekey digest comparison failed (%s), uploading new prekeys", result)
		cli.uploadPreKeysWith(ctx, preKeyUploadOptions{repair: true})
	}
	return result, nil
}

// validatePreKeyDigestForRetry runs the digest check for a retry receipt with
// count >= 3 (WAReceiptUtils.makeRetryReceipt). Web awaits it before sending
// the receipt; here it runs beside the receipt so the receive loop never waits
// on an IQ, and at most one check runs at a time.
func (cli *Client) validatePreKeyDigestForRetry(ctx context.Context, retryCount int) {
	if retryCount < preKeyDigestRetryReceiptMinimum || cli.isShadow() || cli.isRemoteSignal() ||
		cli.DisabledFeatures.Signal || cli.MessengerConfig != nil || cli.Store == nil || cli.Store.RemoteKeys {
		return
	}
	if !cli.preKeyDigestLock.TryLock() {
		return
	}
	go func() {
		defer cli.preKeyDigestLock.Unlock()
		if _, err := cli.ValidatePreKeyDigest(context.WithoutCancel(ctx)); err != nil {
			cli.Log.Warnf("Prekey digest check before retry receipt failed: %v", err)
		}
	}()
}

func digestUint(node waBinary.Node, size int) (uint32, error) {
	content, ok := node.Content.([]byte)
	if !ok || len(content) != size {
		return 0, fmt.Errorf("<%s> must be %d bytes", node.Tag, size)
	}
	var out uint32
	for _, b := range content {
		out = out<<8 | uint32(b)
	}
	return out, nil
}

func digestIDList(parent waBinary.Node, limit int) ([]uint32, error) {
	children := parent.GetChildren()
	if len(children) > limit {
		return nil, fmt.Errorf("<%s> lists more than %d IDs", parent.Tag, limit)
	}
	ids := make([]uint32, 0, len(children))
	for _, child := range children {
		if child.Tag != "id" {
			continue
		}
		id, err := digestUint(child, 3)
		if err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, nil
}

func parsePreKeyDigest(node waBinary.Node) (*serverPreKeyDigest, error) {
	var d serverPreKeyDigest
	var err error
	reg, ok := node.GetOptionalChildByTag("registration")
	if !ok {
		return nil, errors.New("missing <registration>")
	}
	if d.regID, err = digestUint(reg, 4); err != nil {
		return nil, err
	}
	list, ok := node.GetOptionalChildByTag("list")
	if !ok {
		return nil, errors.New("missing <list>")
	}
	if d.preKeyIDs, err = digestIDList(list, preKeyDigestMaxPreKeyIDs); err != nil {
		return nil, err
	}
	skey, ok := node.GetOptionalChildByTag("skey")
	if !ok {
		return nil, errors.New("missing <skey>")
	}
	skeyID, ok := skey.GetOptionalChildByTag("id")
	if !ok {
		return nil, errors.New("missing <skey><id>")
	}
	if d.signedPreKeyID, err = digestUint(skeyID, 3); err != nil {
		return nil, err
	}
	hashNode, ok := node.GetOptionalChildByTag("hash")
	if !ok {
		return nil, errors.New("missing <hash>")
	}
	d.hash, _ = hashNode.Content.([]byte)
	switch len(d.hash) {
	case preKeyDigestLegacyHashSize:
	case preKeyDigestPQHashSize:
		d.isPQHash = true
	default:
		return nil, fmt.Errorf("<hash> is %d bytes, want 20 or 32", len(d.hash))
	}
	// The PQ mixins are optional: a malformed one is treated as absent.
	if pqList, ok := node.GetOptionalChildByTag("pq_list"); ok {
		if ids, err := digestIDList(pqList, preKeyDigestMaxPQPreKeyIDs); err == nil {
			d.pqPreKeyIDs = ids
		}
	}
	if lastResort, ok := node.GetOptionalChildByTag("pq_last_resort_key"); ok {
		if idNode, ok := lastResort.GetOptionalChildByTag("id"); ok {
			if id, err := digestUint(idNode, 3); err == nil {
				d.pqLastResortID, d.hasPQLastResort = id, true
			}
		}
	}
	return &d, nil
}

// comparePreKeyDigest is WARequestPreKeyDigestProtocol.compareData. The hash
// covers what was uploaded: identity key, signed prekey and its signature, the
// listed one-time prekeys in server order, and for the SHA-256 form the
// last-resort Kyber key and signature followed by the listed Kyber prekeys
// sorted by ID.
func (cli *Client) comparePreKeyDigest(ctx context.Context, d *serverPreKeyDigest) (PreKeyDigestResult, error) {
	if d.regID != cli.Store.RegistrationID {
		return PreKeyDigestRegIDMismatch, nil
	}
	if cli.Store.SignedPreKey == nil || d.signedPreKeyID != cli.Store.SignedPreKey.KeyID {
		return PreKeyDigestSignedPreKeyIDMismatch, nil
	}
	var h hash.Hash
	if d.isPQHash {
		h = sha256.New()
	} else {
		h = sha1.New()
	}
	h.Write(cli.Store.IdentityKey.Pub[:])
	h.Write(cli.Store.SignedPreKey.Pub[:])
	if cli.Store.SignedPreKey.Signature == nil {
		return PreKeyDigestHashMismatch, nil
	}
	h.Write(cli.Store.SignedPreKey.Signature[:])
	for _, id := range d.preKeyIDs {
		key, err := cli.Store.PreKeys.GetPreKey(ctx, id)
		if err != nil {
			return "", fmt.Errorf("failed to load prekey %d: %w", id, err)
		}
		if key == nil {
			return PreKeyDigestUnknownPreKey, nil
		}
		h.Write(key.Pub[:])
	}
	if d.isPQHash {
		// Web loads Kyber keys for the digest only while pq_keys_upload is on
		// (WAGetKeysForUpload); without them any listed Kyber ID is unknown.
		var kyber store.KyberPreKeyStore
		if cli.pqSignalGates().KeysUpload {
			kyber = cli.Store.KyberPreKeys
		}
		load := func(id uint32, lastResort bool) (*store.KyberPreKey, error) {
			if kyber == nil {
				return nil, nil
			}
			key, err := kyber.GetKyberPreKey(ctx, id)
			if err != nil {
				return nil, fmt.Errorf("failed to load kyber prekey %d: %w", id, err)
			}
			if key == nil || key.LastResort != lastResort {
				return nil, nil
			}
			return key, nil
		}
		pqKeys := make([]*store.KyberPreKey, 0, len(d.pqPreKeyIDs))
		for _, id := range d.pqPreKeyIDs {
			key, err := load(id, false)
			if err != nil {
				return "", err
			}
			if key == nil {
				return PreKeyDigestUnknownPreKey, nil
			}
			pqKeys = append(pqKeys, key)
		}
		if d.hasPQLastResort {
			key, err := load(d.pqLastResortID, true)
			if err != nil {
				return "", err
			}
			if key == nil {
				return PreKeyDigestUnknownPreKey, nil
			}
			pub, err := key.PublicKey()
			if err != nil {
				return "", err
			}
			h.Write(pub)
			h.Write(key.Signature[:])
		}
		slices.SortFunc(pqKeys, func(a, b *store.KyberPreKey) int { return int(a.KeyID) - int(b.KeyID) })
		for _, key := range pqKeys {
			pub, err := key.PublicKey()
			if err != nil {
				return "", err
			}
			h.Write(pub)
		}
	}
	if !bytes.Equal(h.Sum(nil), d.hash) {
		return PreKeyDigestHashMismatch, nil
	}
	return PreKeyDigestOK, nil
}
