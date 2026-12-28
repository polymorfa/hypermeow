// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"github.com/polymorfa/libsignal-protocol-go/keys/identity"
	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/util/optional"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/keys"
)

const (
	// WantedPreKeyCount is the number of prekeys that the client should upload to the WhatsApp servers in a single batch.
	WantedPreKeyCount = 812
	// MinPreKeyCount is the number of prekeys when the client will upload a new batch of prekeys to the WhatsApp servers.
	MinPreKeyCount = 5

	defaultOfflineDeliveryWaitTimeout = 5 * time.Minute
)

type offlineDeliveryWait struct {
	done    chan struct{}
	aborted atomic.Bool
}

func (cli *Client) beginOfflineDelivery() {
	cli.offlineDeliveryLock.Lock()
	if cli.offlineDelivery == nil {
		cli.offlineDelivery = &offlineDeliveryWait{done: make(chan struct{})}
	}
	cli.offlineDeliveryLock.Unlock()
}

func (cli *Client) endOfflineDelivery() {
	cli.offlineDeliveryLock.Lock()
	w := cli.offlineDelivery
	cli.offlineDelivery = nil
	cli.offlineDeliveryLock.Unlock()
	if w != nil {
		close(w.done)
	}
}

func (cli *Client) abortOfflineDelivery() {
	cli.offlineDeliveryLock.Lock()
	w := cli.offlineDelivery
	cli.offlineDelivery = nil
	cli.offlineDeliveryLock.Unlock()
	if w != nil {
		w.aborted.Store(true)
		close(w.done)
	}
}

// waitForOfflineDeliveryEnd mirrors WAWebEventsWaitForOfflineDeliveryEnd:
// waits for the current offline sync to end (up to 5 minutes) before refilling
// prekeys, or returns immediately when no offline sync is active. Returns false
// when aborted by disconnect or context cancellation.
func (cli *Client) waitForOfflineDeliveryEnd(ctx context.Context) bool {
	cli.offlineDeliveryLock.Lock()
	w := cli.offlineDelivery
	cli.offlineDeliveryLock.Unlock()
	if w == nil {
		return true
	}
	timeout := cli.offlineDeliveryTimeout
	if timeout <= 0 {
		timeout = defaultOfflineDeliveryWaitTimeout
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-w.done:
		return !w.aborted.Load()
	case <-timer.C:
		cli.Log.Warnf("Timed out waiting for offline delivery to end before uploading prekeys")
		return true
	case <-ctx.Done():
		return false
	}
}

func (cli *Client) handlePreKeyLowNotification(ctx context.Context) {
	if cli.isShadow() || cli.DisabledFeatures.Signal {
		return
	}
	if !cli.preKeyRefillInFlight.CompareAndSwap(false, true) {
		cli.Log.Debugf("Skipping duplicate prekey refill notification while one is already in flight")
		return
	}
	defer cli.preKeyRefillInFlight.Store(false)
	if !cli.waitForOfflineDeliveryEnd(ctx) {
		return
	}
	cli.uploadPreKeys(ctx, false)
}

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
	cli.uploadPreKeysWith(ctx, preKeyUploadOptions{initial: initialUpload})
}

type preKeyUploadOptions struct {
	// initial uploads the larger first-login set.
	initial bool
	// repair skips the recent-upload check: a prekey digest mismatch is not
	// fixed by the server holding enough keys.
	repair bool
	// skipPQ leaves the post-quantum follow-up to the caller, so the connect
	// path can run it after the client reports itself connected.
	skipPQ bool
}

func (cli *Client) uploadPreKeysWith(ctx context.Context, opts preKeyUploadOptions) {
	if cli.isShadow() {
		return
	}
	if cli.DisabledFeatures.Signal {
		cli.Log.Debugf("Prekey upload skipped (DisabledFeatures.Signal)")
		return
	}
	cli.uploadPreKeysLock.Lock()
	defer cli.uploadPreKeysLock.Unlock()
	if !opts.repair && cli.lastPreKeyUpload.Add(10*time.Minute).After(time.Now()) {
		sc, _ := cli.getServerPreKeyCount(ctx)
		if sc >= WantedPreKeyCount {
			cli.Log.Debugf("Canceling prekey upload request due to likely race condition")
			return
		}
	}
	var registrationIDBytes [4]byte
	binary.BigEndian.PutUint32(registrationIDBytes[:], cli.Store.RegistrationID)
	preKeys, err := cli.Store.PreKeys.GetOrGenPreKeys(ctx, uint32(WantedPreKeyCount))
	if err != nil {
		cli.Log.Errorf("Failed to get prekeys to upload: %v", err)
		return
	}
	cli.Log.Infof("Uploading %d new prekeys to server", len(preKeys))
	if err = cli.resetPQMigration(ctx); err != nil {
		cli.Log.Errorf("Not uploading prekeys: %v", err)
		return
	}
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
	if opts.skipPQ {
		return
	}
	if err = cli.uploadPQPreKeys(ctx); err != nil {
		cli.Log.Warnf("Failed to upload PQ prekeys after classic prekeys: %v", err)
	}
}

func (cli *Client) fetchPreKeysNoError(ctx context.Context, retryDevices []types.JID) map[types.JID]*prekey.Bundle {
	return cli.fetchPreKeysNoErrorPQ(ctx, retryDevices, false)
}

func (cli *Client) fetchPreKeysNoErrorPQ(ctx context.Context, retryDevices []types.JID, pqSupport bool) map[types.JID]*prekey.Bundle {
	if len(retryDevices) == 0 {
		return nil
	}
	if cli.isShadow() {
		// A headless client has no socket to run the prekey IQ; delegate to
		// the relay oracle.
		bundles, err := cli.shadowRelay.FetchPreKeys(ctx, retryDevices)
		if err != nil {
			cli.Log.Warnf("Failed to fetch prekeys for %v via relay: %v", retryDevices, err)
			return nil
		}
		return bundles
	}
	bundlesResp, err := cli.fetchPreKeysPQ(ctx, retryDevices, pqSupport)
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
	bundle         *prekey.Bundle
	deviceIdentity []byte
	err            error
}

// FetchedPreKey is one device's prekey bundle together with the
// <device-identity> (serialized ADVSignedDeviceIdentity) the server returned
// with it. Companion devices carry one; a primary device has none, so
// DeviceIdentity is nil.
type FetchedPreKey struct {
	Bundle         *prekey.Bundle
	DeviceIdentity []byte
}

// fetchPreKeysWithIdentityNoError is fetchPreKeysNoError, keeping each
// bundle's <device-identity>. A headless client fetches through its relay,
// which returns bundles only, so DeviceIdentity is nil there.
func (cli *Client) fetchPreKeysWithIdentityNoError(ctx context.Context, devices []types.JID) map[types.JID]FetchedPreKey {
	if len(devices) == 0 {
		return nil
	}
	if cli.isShadow() {
		bundles, err := cli.shadowRelay.FetchPreKeys(ctx, devices)
		if err != nil {
			cli.Log.Warnf("Failed to fetch prekeys for %v via relay: %v", devices, err)
			return nil
		}
		out := make(map[types.JID]FetchedPreKey, len(bundles))
		for jid, bundle := range bundles {
			out[jid] = FetchedPreKey{Bundle: bundle}
		}
		return out
	}
	resp, err := cli.fetchPreKeys(ctx, devices)
	if err != nil {
		cli.Log.Warnf("Failed to fetch prekeys for %v: %v", devices, err)
		return nil
	}
	out := make(map[types.JID]FetchedPreKey, len(devices))
	for _, jid := range devices {
		r, ok := resp[jid]
		if !ok {
			continue
		}
		if r.err != nil {
			cli.Log.Warnf("Failed to fetch prekey for %s: %v", jid, r.err)
			continue
		}
		out[jid] = FetchedPreKey{Bundle: r.bundle, DeviceIdentity: r.deviceIdentity}
	}
	return out
}

func (cli *Client) fetchPreKeys(ctx context.Context, users []types.JID) (map[types.JID]preKeyResp, error) {
	return cli.fetchPreKeysPQ(ctx, users, false)
}

// fetchPreKeysPQ sets pqsupport="true" like WASmaxPreKeysFetchKeyBundlesRPC
// when a PQ session may be created from the returned bundles.
func (cli *Client) fetchPreKeysPQ(ctx context.Context, users []types.JID, pqSupport bool) (map[types.JID]preKeyResp, error) {
	requests := make([]waBinary.Node, len(users))
	for i, user := range users {
		requests[i].Tag = "user"
		requests[i].Attrs = waBinary.Attrs{
			"jid":    user,
			"reason": "identity",
		}
	}
	var keyAttrs waBinary.Attrs
	if pqSupport {
		keyAttrs = waBinary.Attrs{"pqsupport": "true"}
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      "get",
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag:     "key",
			Attrs:   keyAttrs,
			Content: requests,
		}},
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
		respData[jid] = preKeyResp{bundle: bundle, deviceIdentity: preKeyDeviceIdentity(child), err: err}
	}
	return respData, nil
}

// preKeyDeviceIdentity returns the <device-identity> bytes of one prekey
// response entry. WhatsApp places it beside the identity key, which may sit
// under a <keys> wrapper.
func preKeyDeviceIdentity(node waBinary.Node) []byte {
	for _, parent := range []waBinary.Node{node, node.GetChildByTag("keys")} {
		if child, ok := parent.GetOptionalChildByTag("device-identity"); ok {
			if content, ok := child.Content.([]byte); ok && len(content) > 0 {
				return content
			}
		}
	}
	return nil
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
	addKyberPreKeyToBundle(bundle, keysNode)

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
