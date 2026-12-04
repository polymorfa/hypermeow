// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"github.com/polymorfa/libsignal-protocol-go/signalerror"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

// PQSignalGates mirrors the WhatsApp Web AB props that control post-quantum
// (PQXDH) pairwise Signal sessions (WAWebPQGatingUtils).
//
// The zero value keeps post-quantum Signal off: no Kyber prekeys are
// uploaded, no PQ bundle is requested and no PQ session is created for sends.
// Incoming PQ messages are always decrypted when a Kyber key exists locally.
type PQSignalGates struct {
	// KeysUpload is pq_keys_upload: generate and upload signed ML-KEM-1024 prekeys.
	KeysUpload bool
	// OneToOneMessages is pq_1on1_message_enabled. It takes effect only with
	// KeysUpload, as in WAWebPQGatingUtils.isPq1on1MessageEnabled.
	OneToOneMessages bool
	// BatchUploadSize is pq_batch_upload_size. Non-positive values use 10.
	BatchUploadSize int
	// MaxKeysOnServer is pq_max_keys_on_server. Non-positive values use 200.
	MaxKeysOnServer int
}

const (
	defaultPQBatchUploadSize = 10
	defaultPQMaxKeysOnServer = 200
	kyberPublicKeySize       = 1568
)

func (g PQSignalGates) oneToOne() bool {
	return g.KeysUpload && g.OneToOneMessages
}

func (g PQSignalGates) batchUploadSize() uint32 {
	if g.BatchUploadSize <= 0 {
		return defaultPQBatchUploadSize
	}
	return uint32(min(g.BatchUploadSize, store.KyberPreKeyIDLimit-1))
}

func (g PQSignalGates) maxKeysOnServer() uint32 {
	if g.MaxKeysOnServer <= 0 {
		return defaultPQMaxKeysOnServer
	}
	return uint32(min(g.MaxKeysOnServer, store.KyberPreKeyIDLimit-2))
}

// pqSignalGates returns the served gates when this client can hold local PQ
// state. Shadow and remote-key clients, Messenger and stores without Kyber
// support stay classic.
func (cli *Client) pqSignalGates() PQSignalGates {
	if cli == nil || cli.GetPQSignalGates == nil || cli.isShadow() || cli.isRemoteSignal() ||
		cli.MessengerConfig != nil || cli.DisabledFeatures.Signal || cli.Store == nil ||
		cli.Store.RemoteKeys || cli.Store.KyberPreKeys == nil {
		return PQSignalGates{}
	}
	return cli.GetPQSignalGates()
}

// EnsurePQPreKeys uploads the signed Kyber prekeys when pq_keys_upload is on
// and this device has not completed the post-quantum upload since its last
// classic prekey SET. It returns nil without a request when nothing is due.
//
// It waits for a classic prekey upload in progress, so a PQ upload never
// marks the migration complete for a classic SET that has not finished.
func (cli *Client) EnsurePQPreKeys(ctx context.Context) error {
	cli.uploadPreKeysLock.Lock()
	defer cli.uploadPreKeysLock.Unlock()
	return cli.uploadPQPreKeys(ctx)
}

// pqUploadRejected reports whether the server refused a PQ SET or ADD with a
// request error. Only then are the generated keys deleted, as
// WAPQUploadPreKeysProtocol does for SetResponseRequestError and
// AddResponseRequestError. After a timeout, disconnect or server error the
// server may have stored the keys, so the private keys stay to decrypt any
// message a peer builds from them.
func pqUploadRejected(err error) bool {
	var iqErr *IQError
	return errors.As(err, &iqErr) && iqErr.Code >= 400 && iqErr.Code < 500
}

// uploadPQPreKeys follows WAWebUploadPQPrekeysJob.generateAndUploadPQPreKeys:
// reserve max+1 IDs, SET the last-resort key and the first batch, then ADD
// the remaining keys in batches.
func (cli *Client) uploadPQPreKeys(ctx context.Context) error {
	gates := cli.pqSignalGates()
	if !gates.KeysUpload {
		return nil
	}
	kyber := cli.Store.KyberPreKeys
	cli.uploadPQPreKeysLock.Lock()
	defer cli.uploadPQPreKeysLock.Unlock()
	if migrated, err := kyber.GetPQMigrated(ctx); err != nil {
		return fmt.Errorf("failed to read PQ prekey state: %w", err)
	} else if migrated {
		return nil
	}
	maxKeys, batch := gates.maxKeysOnServer(), gates.batchUploadSize()
	set, err := cli.preparePQSet(ctx, maxKeys, batch)
	if err != nil {
		return err
	}
	resent := set == cli.pendingPQSet
	cli.pendingPQSet = nil
	start, lastResort, first := set.start, set.lastResort, set.first
	setNode, err := pqPreKeySetContent(lastResort, first)
	if err == nil {
		_, err = cli.sendIQ(ctx, infoQuery{
			Namespace: "encrypt",
			Type:      iqSet,
			To:        types.ServerJID,
			Content:   setNode,
		})
	}
	if err != nil {
		// A resent set may have been stored by the server on the attempt whose
		// outcome was unknown, so a rejection now does not prove that peers
		// never received its keys. Only a fresh rejected set is deleted.
		if !pqUploadRejected(err) {
			cli.pendingPQSet = set
		} else if !resent {
			cli.removeKyberPreKeys(ctx, append([]*store.KyberPreKey{lastResort}, first...))
		}
		return fmt.Errorf("failed to upload PQ prekeys: %w", err)
	}
	// Mark the keys before the migration flag: if marking fails the flag stays
	// off and the next call uploads again, instead of a migrated device whose
	// last-resort key retry receipts cannot find.
	if err = kyber.MarkKyberPreKeysUploaded(ctx, kyberPreKeyIDs(append([]*store.KyberPreKey{lastResort}, first...))); err != nil {
		return fmt.Errorf("failed to mark PQ prekeys as uploaded: %w", err)
	}
	if err = kyber.SetPQMigrated(ctx, true); err != nil {
		return fmt.Errorf("failed to save PQ prekey state: %w", err)
	}
	uploaded := uint32(len(first))
	for offset := uploaded; offset < maxKeys; offset += batch {
		n, err := cli.addPQPreKeys(ctx, start, offset, min(batch, maxKeys-offset))
		if err != nil {
			cli.Log.Warnf("PQ prekey upload incomplete, %d/%d keys uploaded: %v", uploaded, maxKeys, err)
			return nil
		}
		uploaded += n
	}
	cli.Log.Infof("Uploaded %d PQ prekeys and a last-resort key", uploaded)
	return nil
}

// pendingPQSet is the content of one PQ SET: the reserved ID range, the
// last-resort key and the first one-time batch.
type pendingPQSet struct {
	start, maxKeys, batch uint32
	lastResort            *store.KyberPreKey
	first                 []*store.KyberPreKey
}

// preparePQSet returns the keys for a PQ SET. After a SET whose outcome is
// unknown it resends the same keys, as WAPQUploadPreKeysProtocol retries the
// same request, so repeated timeouts do not pile up private keys. It
// generates a new set when there is none, the gates changed, or a retained
// key is gone or marked uploaded.
func (cli *Client) preparePQSet(ctx context.Context, maxKeys, batch uint32) (*pendingPQSet, error) {
	kyber := cli.Store.KyberPreKeys
	if p := cli.pendingPQSet; p != nil && p.maxKeys == maxKeys && p.batch == batch {
		reusable := true
		for _, key := range append([]*store.KyberPreKey{p.lastResort}, p.first...) {
			stored, err := kyber.GetKyberPreKey(ctx, key.KeyID)
			if err != nil {
				return nil, fmt.Errorf("failed to load kyber prekey %d: %w", key.KeyID, err)
			}
			if stored == nil || stored.Uploaded || !bytes.Equal(stored.Seed, key.Seed) {
				reusable = false
				break
			}
		}
		if reusable {
			return p, nil
		}
	}
	start, err := kyber.ReserveKyberPreKeyIDs(ctx, maxKeys+1)
	if err != nil {
		return nil, fmt.Errorf("failed to reserve kyber prekey IDs: %w", err)
	}
	lastResort, err := cli.Store.GenerateKyberPreKey(store.KyberPreKeyIDAt(start, maxKeys), true)
	if err != nil {
		return nil, err
	}
	first, err := cli.generateKyberPreKeys(start, 0, min(batch, maxKeys))
	if err != nil {
		return nil, err
	}
	if err = kyber.PutKyberPreKeys(ctx, append([]*store.KyberPreKey{lastResort}, first...)); err != nil {
		return nil, fmt.Errorf("failed to store kyber prekeys: %w", err)
	}
	return &pendingPQSet{start: start, maxKeys: maxKeys, batch: batch, lastResort: lastResort, first: first}, nil
}

// replenishPQPreKeys answers a <pq_count> low-key notification by adding one
// batch, as WAWebHandlePreKeyLow does once the device is PQ-migrated.
func (cli *Client) replenishPQPreKeys(ctx context.Context) error {
	gates := cli.pqSignalGates()
	if !gates.KeysUpload {
		return nil
	}
	kyber := cli.Store.KyberPreKeys
	cli.uploadPQPreKeysLock.Lock()
	defer cli.uploadPQPreKeysLock.Unlock()
	if migrated, err := kyber.GetPQMigrated(ctx); err != nil {
		return fmt.Errorf("failed to read PQ prekey state: %w", err)
	} else if !migrated {
		cli.Log.Debugf("Skipping PQ prekey replenish, PQ prekeys are not migrated")
		return nil
	}
	batch := gates.batchUploadSize()
	start, err := kyber.ReserveKyberPreKeyIDs(ctx, batch)
	if err != nil {
		return fmt.Errorf("failed to reserve kyber prekey IDs: %w", err)
	}
	_, err = cli.addPQPreKeys(ctx, start, 0, batch)
	return err
}

func (cli *Client) addPQPreKeys(ctx context.Context, start, offset, count uint32) (uint32, error) {
	keys, err := cli.generateKyberPreKeys(start, offset, count)
	if err != nil {
		return 0, err
	}
	kyber := cli.Store.KyberPreKeys
	if err = kyber.PutKyberPreKeys(ctx, keys); err != nil {
		return 0, fmt.Errorf("failed to store kyber prekeys: %w", err)
	}
	_, err = cli.sendIQ(ctx, infoQuery{
		Namespace: "encrypt",
		Type:      iqSet,
		To:        types.ServerJID,
		Content: []waBinary.Node{
			{Tag: "op", Attrs: waBinary.Attrs{"mode": "add"}},
			pqPreKeyListNode(keys),
		},
	})
	if err != nil {
		if pqUploadRejected(err) {
			cli.removeKyberPreKeys(ctx, keys)
		}
		return 0, fmt.Errorf("failed to add PQ prekeys: %w", err)
	}
	if err = kyber.MarkKyberPreKeysUploaded(ctx, kyberPreKeyIDs(keys)); err != nil {
		return 0, fmt.Errorf("failed to mark PQ prekeys as uploaded: %w", err)
	}
	return uint32(len(keys)), nil
}

// resetPQMigration runs before every classic prekey SET. WhatsApp Web clears
// its PQ migration flag there (WAWebUploadPreKeysJob) and uploads Kyber keys
// again afterwards. Like Web, a failed reset stops the classic SET, so an
// accepted SET never leaves the old flag in place.
func (cli *Client) resetPQMigration(ctx context.Context) error {
	if cli.Store == nil || cli.Store.KyberPreKeys == nil || cli.Store.RemoteKeys {
		return nil
	}
	if err := cli.Store.KyberPreKeys.SetPQMigrated(ctx, false); err != nil {
		return fmt.Errorf("failed to reset PQ prekey state: %w", err)
	}
	return nil
}

func (cli *Client) generateKyberPreKeys(start, offset, count uint32) ([]*store.KyberPreKey, error) {
	keys := make([]*store.KyberPreKey, count)
	for i := range count {
		key, err := cli.Store.GenerateKyberPreKey(store.KyberPreKeyIDAt(start, offset+i), false)
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	return keys, nil
}

func (cli *Client) removeKyberPreKeys(ctx context.Context, keys []*store.KyberPreKey) {
	if err := cli.Store.KyberPreKeys.RemoveKyberPreKeys(ctx, kyberPreKeyIDs(keys)); err != nil {
		cli.Log.Warnf("Failed to remove rejected PQ prekeys: %v", err)
	}
}

func kyberPreKeyIDs(keys []*store.KyberPreKey) []uint32 {
	ids := make([]uint32, len(keys))
	for i, key := range keys {
		ids[i] = key.KeyID
	}
	return ids
}

// kyberPreKeyNode encodes <tag><id/><value/><signature/></tag>
// (WASmaxOutPreKeysPQPreKeyContentsMixin).
func kyberPreKeyNode(tag string, key *store.KyberPreKey) (waBinary.Node, error) {
	pub, err := key.PublicKey()
	if err != nil {
		return waBinary.Node{}, fmt.Errorf("invalid kyber prekey %d: %w", key.KeyID, err)
	}
	var id [4]byte
	binary.BigEndian.PutUint32(id[:], key.KeyID)
	return waBinary.Node{
		Tag: tag,
		Content: []waBinary.Node{
			{Tag: "id", Content: id[1:]},
			{Tag: "value", Content: pub},
			{Tag: "signature", Content: key.Signature[:]},
		},
	}, nil
}

func pqPreKeyListNode(keys []*store.KyberPreKey) waBinary.Node {
	children := make([]waBinary.Node, 0, len(keys))
	for _, key := range keys {
		node, err := kyberPreKeyNode("key", key)
		if err != nil {
			// Keys come from GenerateKyberPreKey and always encode.
			panic(err)
		}
		children = append(children, node)
	}
	return waBinary.Node{Tag: "pq_list", Content: children}
}

// pqPreKeySetContent orders the SET like WASmaxPreKeysSetRPC: the last-resort
// key, then the one-time key list.
func pqPreKeySetContent(lastResort *store.KyberPreKey, keys []*store.KyberPreKey) ([]waBinary.Node, error) {
	lastResortNode, err := kyberPreKeyNode("pq_last_resort_key", lastResort)
	if err != nil {
		return nil, err
	}
	return []waBinary.Node{lastResortNode, pqPreKeyListNode(keys)}, nil
}

// latestKyberLastResortNode returns the <pqkey> a retry receipt carries
// (WAWebSendRetryReceiptJob), or false when none applies.
func (cli *Client) latestKyberLastResortNode(ctx context.Context) (waBinary.Node, bool) {
	if !cli.pqSignalGates().oneToOne() {
		return waBinary.Node{}, false
	}
	kyber := cli.Store.KyberPreKeys
	if migrated, err := kyber.GetPQMigrated(ctx); err != nil || !migrated {
		return waBinary.Node{}, false
	}
	key, err := kyber.GetLatestKyberLastResortKey(ctx)
	if err != nil || key == nil {
		if err != nil {
			cli.Log.Warnf("Failed to load the PQ last-resort key for a retry receipt: %v", err)
		}
		return waBinary.Node{}, false
	}
	node, err := kyberPreKeyNode("pqkey", key)
	if err != nil {
		cli.Log.Warnf("Failed to encode the PQ last-resort key for a retry receipt: %v", err)
		return waBinary.Node{}, false
	}
	return node, true
}

// parseKyberPreKeyNode reads a <pqkey> (or the deprecated <pq>) bundle entry.
func parseKyberPreKeyNode(node waBinary.Node) (id uint32, pub, sig []byte, err error) {
	idBytes, ok := node.GetChildByTag("id").Content.([]byte)
	if !ok || len(idBytes) != 3 {
		return 0, nil, nil, errors.New("kyber prekey ID must be 3 bytes")
	}
	id = uint32(idBytes[0])<<16 | uint32(idBytes[1])<<8 | uint32(idBytes[2])
	if pub, ok = node.GetChildByTag("value").Content.([]byte); !ok || len(pub) != kyberPublicKeySize {
		return 0, nil, nil, fmt.Errorf("kyber prekey must be %d bytes", kyberPublicKeySize)
	}
	if sig, ok = node.GetChildByTag("signature").Content.([]byte); !ok || len(sig) != 64 {
		return 0, nil, nil, errors.New("kyber prekey signature must be 64 bytes")
	}
	return id, pub, sig, nil
}

// addKyberPreKeyToBundle attaches the <pqkey> child of keysNode, or the
// deprecated <pq> when there is no <pqkey>. WhatsApp Web treats a malformed
// entry as absent in both the fetch (WASmaxInPreKeysDeviceSuccessMixin) and
// the retry receipt (WAWebRetryRequestParser), leaving a classic bundle.
func addKyberPreKeyToBundle(bundle *prekey.Bundle, keysNode waBinary.Node) bool {
	node, ok := keysNode.GetOptionalChildByTag("pqkey")
	if !ok {
		if node, ok = keysNode.GetOptionalChildByTag("pq"); !ok {
			return false
		}
	}
	id, pub, sig, err := parseKyberPreKeyNode(node)
	if err != nil {
		return false
	}
	bundle.SetKyberPreKey(id, pub, sig)
	return true
}

func bundleHasKyberPreKey(bundle *prekey.Bundle) bool {
	return bundle != nil && len(bundle.KyberPreKeyPublic()) > 0
}

// classicBundle returns bundle without its Kyber prekey, so libsignal runs
// X3DH for scopes that stay classic.
func classicBundle(bundle *prekey.Bundle) *prekey.Bundle {
	if !bundleHasKyberPreKey(bundle) {
		return bundle
	}
	return prekey.NewBundle(bundle.RegistrationID(), bundle.DeviceID(), bundle.PreKeyID(), bundle.SignedPreKeyID(),
		bundle.PreKey(), bundle.SignedPreKey(), bundle.SignedPreKeySignature(), bundle.IdentityKey())
}

// pqEligibleDevice matches WAWebPQSessionScope.resolvePqSendScope and the
// PQ branch of WAWebManageE2ESessionsJob: LID-addressed, not hosted, not a bot.
func pqEligibleDevice(encryptionIdentity types.JID) bool {
	return encryptionIdentity.Server == types.HiddenUserServer && !isHostedJID(encryptionIdentity) && !encryptionIdentity.IsBot()
}

type pqFanoutContextKey struct{}

// withPQFanout marks a 1:1 chat fanout, the only fanout WhatsApp Web sends in
// PQ sessions (WAWebSendMsgCreateFanoutStanza). Groups, sender-key
// distribution, status, peer and bot messages keep classic sessions.
func withPQFanout(ctx context.Context) context.Context {
	return context.WithValue(ctx, pqFanoutContextKey{}, true)
}

func isPQFanout(ctx context.Context) bool {
	v, _ := ctx.Value(pqFanoutContextKey{}).(bool)
	return v
}

// pqSessionAttr is the <enc session_type="pq"> marker. WhatsApp Web sets it
// when the ciphertext's version nibble is 4 (WAWebEncryptMsgProtobuf.isPqxdhCiphertext).
func pqSessionAttr(ciphertext []byte) bool {
	return len(ciphertext) > 0 && ciphertext[0]>>4 == 4
}

// hasPQSessionAttr reports whether any pairwise <enc> child is marked as PQ.
// WAWebHandleMsg then decrypts the message in the PQ scope.
func hasPQSessionAttr(node *waBinary.Node) bool {
	for _, child := range node.GetChildren() {
		if child.Tag == "enc" && child.AttrGetter().OptionalString("session_type") == "pq" {
			return true
		}
	}
	return false
}

// usePQSendScope resolves one eligible device's scope in a PQ fanout. An
// existing PQ session wins (WAWebPQSessionScope.resolvePqSendScope); a new
// session is PQ when the fetched bundle carries a Kyber key
// (WAWebManageE2ESessionsJob). Otherwise the classic session is used.
func usePQSendScope(addr string, bundle *prekey.Bundle, existingSessions map[string]bool) bool {
	if existingSessions[store.PQSessionAddress(addr)] {
		return true
	}
	return !existingSessions[addr] && bundleHasKyberPreKey(bundle)
}

// pairwiseSessionContext selects the session scope for a pairwise <enc>. A
// status scope wins; otherwise session_type="pq" selects the PQ session
// (WAWebHandleMsg). Decryption is not gated, so a peer that used one of our
// Kyber keys can always reach us.
func (cli *Client) pairwiseSessionContext(ctx context.Context, info *types.MessageInfo, node *waBinary.Node) context.Context {
	ctx = cli.statusSessionContext(ctx, info)
	if hasPQSessionAttr(node) {
		ctx = store.WithPQSession(ctx)
	}
	return ctx
}

// isPQRetryPeer is WAWebSendRetryReceiptJob's is1on1: the receipt goes to a
// user that is neither a bot nor this account.
func (cli *Client) isPQRetryPeer(node *waBinary.Node) bool {
	from, ok := node.Attrs["from"].(types.JID)
	if !ok || (from.Server != types.DefaultUserServer && from.Server != types.HiddenUserServer) || from.IsBot() {
		return false
	}
	return from.User != cli.getOwnID().User && from.User != cli.getOwnLID().User
}

// preparePQRetrySession follows WAWebProcessRetryKeyBundle and
// WAWebPQSessionScope for a 1:1 retry. A bundle carried in the retry receipt
// rebuilds the classic session without its Kyber key, drops any PQ session and
// builds a new PQ session when the bundle has a Kyber key. The resend then uses
// the PQ session when one exists. Every bundle is consumed here, so the
// returned bundle is always nil.
func (cli *Client) preparePQRetrySession(
	ctx context.Context, to types.JID, bundle *prekey.Bundle, bundleFromReceipt bool,
) (context.Context, *prekey.Bundle, error) {
	pqCtx := store.WithPQSession(ctx)
	if bundle != nil {
		if err := cli.processBundleForScope(ctx, to, classicBundle(bundle)); err != nil {
			return ctx, nil, err
		}
	}
	// A bundle fetched for a session recreation rebuilds the classic session only.
	if bundle != nil && bundleFromReceipt {
		if err := cli.Store.DeleteSession(pqCtx, to.SignalAddress()); err != nil {
			return ctx, nil, fmt.Errorf("failed to drop PQ session: %w", err)
		}
		if bundleHasKyberPreKey(bundle) {
			if err := cli.processBundleForScope(pqCtx, to, bundle); err != nil {
				cli.Log.Warnf("Failed to build PQXDH session for %s from retry bundle: %v", to, err)
			}
		}
	}
	hasPQ, err := cli.Store.ContainsSession(pqCtx, to.SignalAddress())
	if err != nil {
		return ctx, nil, err
	} else if hasPQ {
		return pqCtx, nil, nil
	}
	return ctx, nil, nil
}

// processBundleForScope builds a session from bundle in the scope selected by
// ctx, clearing an untrusted identity first when AutoTrustIdentity is set.
func (cli *Client) processBundleForScope(ctx context.Context, to types.JID, bundle *prekey.Bundle) error {
	return cli.Store.WithSessionStateLock(ctx, func(ctx context.Context) error {
		if err := cli.Store.CheckCachedSession(ctx, store.SignalSessionAddress(ctx, to.SignalAddress().String())); err != nil {
			return err
		}
		builder := session.NewBuilderFromSignal(cli.Store, to.SignalAddress(), pbSerializer)
		err := builder.ProcessBundle(ctx, bundle)
		if cli.AutoTrustIdentity && errors.Is(err, signalerror.ErrUntrustedIdentity) {
			cli.Log.Warnf("Got %v error while processing prekey bundle for %s, clearing stored identity and retrying", err, to)
			if err = cli.clearUntrustedIdentity(ctx, to); err != nil {
				return fmt.Errorf("failed to clear untrusted identity: %w", err)
			}
			err = builder.ProcessBundle(ctx, bundle)
		}
		if err != nil {
			return fmt.Errorf("failed to process prekey bundle: %w", err)
		}
		return nil
	})
}
