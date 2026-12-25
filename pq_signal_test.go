// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"github.com/polymorfa/libsignal-protocol-go/keys/prekey"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waAdv"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/keys"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// memKyberStore is an in-memory store.KyberPreKeyStore.
type memKyberStore struct {
	kyberLock    sync.Mutex
	kyberKeys    map[uint32]*store.KyberPreKey
	nextKyber    uint32
	migrated     bool
	markFail     error
	migratedFail error
}

func (m *memKyberStore) ReserveKyberPreKeyIDs(_ context.Context, count uint32) (uint32, error) {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	if m.nextKyber == 0 {
		m.nextKyber = 1
	}
	start := m.nextKyber
	m.nextKyber = store.KyberPreKeyIDAt(start, count)
	return start, nil
}

func (m *memKyberStore) PutKyberPreKeys(_ context.Context, keys []*store.KyberPreKey) error {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	for _, key := range keys {
		cp := *key
		m.kyberKeys[key.KeyID] = &cp
	}
	return nil
}

func (m *memKyberStore) GetKyberPreKey(_ context.Context, id uint32) (*store.KyberPreKey, error) {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	if key, ok := m.kyberKeys[id]; ok {
		cp := *key
		return &cp, nil
	}
	return nil, nil
}

func (m *memKyberStore) RemoveKyberPreKeys(_ context.Context, ids []uint32) error {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	for _, id := range ids {
		delete(m.kyberKeys, id)
	}
	return nil
}

func (m *memKyberStore) MarkKyberPreKeysUploaded(_ context.Context, ids []uint32) error {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	if m.markFail != nil {
		return m.markFail
	}
	for _, id := range ids {
		if key, ok := m.kyberKeys[id]; ok {
			key.Uploaded = true
		}
	}
	return nil
}

func (m *memKyberStore) GetLatestKyberLastResortKey(context.Context) (*store.KyberPreKey, error) {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	var latest *store.KyberPreKey
	for _, key := range m.kyberKeys {
		if key.LastResort && key.Uploaded && (latest == nil || key.CreatedAt.After(latest.CreatedAt) ||
			(key.CreatedAt.Equal(latest.CreatedAt) && key.KeyID > latest.KeyID)) {
			latest = key
		}
	}
	if latest == nil {
		return nil, nil
	}
	cp := *latest
	return &cp, nil
}

func (m *memKyberStore) GetPQMigrated(context.Context) (bool, error) {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	return m.migrated, nil
}

func (m *memKyberStore) SetPQMigrated(_ context.Context, migrated bool) error {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	if m.migratedFail != nil {
		return m.migratedFail
	}
	m.migrated = migrated
	return nil
}

func (m *memKyberStore) ids() []uint32 {
	m.kyberLock.Lock()
	defer m.kyberLock.Unlock()
	out := make([]uint32, 0, len(m.kyberKeys))
	for id := range m.kyberKeys {
		out = append(out, id)
	}
	slices.Sort(out)
	return out
}

type pqMemStore struct {
	*memSignalStore
	*memKyberStore
}

var _ store.KyberPreKeyStore = pqMemStore{}

func newPQTestDevice(id types.JID, lids store.LIDStore) (*store.Device, *memSignalStore, *memKyberStore) {
	device, mem := newSignalTestDevice(id, lids)
	kyber := &memKyberStore{kyberKeys: make(map[uint32]*store.KyberPreKey)}
	device.SetAllStores(pqMemStore{mem, kyber})
	device.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}}
	return device, mem, kyber
}

type iqResponder func(node *waBinary.Node) *waBinary.Node

func iqResult(node *waBinary.Node, content ...waBinary.Node) *waBinary.Node {
	resp := &waBinary.Node{Tag: "iq", Attrs: waBinary.Attrs{"id": node.AttrGetter().OptionalString("id"), "type": "result"}}
	if len(content) > 0 {
		resp.Content = content
	}
	return resp
}

func iqError(node *waBinary.Node) *waBinary.Node {
	return &waBinary.Node{
		Tag:     "iq",
		Attrs:   waBinary.Attrs{"id": node.AttrGetter().OptionalString("id"), "type": "error"},
		Content: []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": "406", "text": "not-acceptable"}}},
	}
}

// installIQResponder records every outbound node and answers IQs through respond.
func installIQResponder(t *testing.T, cli *Client, respond iqResponder) *sentNodes {
	t.Helper()
	sent := &sentNodes{}
	cli.testSendHook = func(raw []byte) error {
		if err := sent.hook(raw); err != nil {
			return err
		}
		sent.mu.Lock()
		node := sent.nodes[len(sent.nodes)-1]
		sent.mu.Unlock()
		if node.Tag == "iq" && respond != nil {
			if resp := respond(node); resp != nil && !cli.receiveResponse(context.Background(), resp) {
				t.Error("IQ response had no registered waiter")
			}
		}
		return nil
	}
	return sent
}

func (s *sentNodes) iqs() []*waBinary.Node {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []*waBinary.Node
	for _, node := range s.nodes {
		if node.Tag == "iq" {
			out = append(out, node)
		}
	}
	return out
}

func childTags(node waBinary.Node) []string {
	var tags []string
	for _, child := range node.GetChildren() {
		tags = append(tags, child.Tag)
	}
	return tags
}

func kyberNodeID(t *testing.T, node waBinary.Node) uint32 {
	t.Helper()
	id, pub, sig, err := parseKyberPreKeyNode(node)
	if err != nil {
		t.Fatalf("%s: %v", node.Tag, err)
	}
	if len(pub) != kyberPublicKeySize || len(sig) != 64 {
		t.Fatalf("%s has a %d-byte key and %d-byte signature", node.Tag, len(pub), len(sig))
	}
	return id
}

func verifyKyberNodeSignature(t *testing.T, device *store.Device, node waBinary.Node) {
	t.Helper()
	_, pub, sig, err := parseKyberPreKeyNode(node)
	if err != nil {
		t.Fatal(err)
	}
	if !ecc.VerifySignature(ecc.NewDjbECPublicKey(*device.IdentityKey.Pub), pub, [64]byte(sig)) {
		t.Fatalf("%s signature does not verify against the identity key", node.Tag)
	}
}

func newPQUploadClient(t *testing.T, gates PQSignalGates) (*Client, *memKyberStore) {
	t.Helper()
	id := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	device, _, kyber := newPQTestDevice(id, &store.NoopStore{})
	cli := NewClient(device, waLog.Noop)
	cli.GetPQSignalGates = func() PQSignalGates { return gates }
	return cli, kyber
}

// WAWebUploadPQPrekeysJob: SET <pq_last_resort_key/><pq_list/> with the first
// batch, then ADD <op mode="add"/><pq_list/> batches up to the server maximum.
func TestPQPreKeyUploadFollowsWebStanzas(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 3, MaxKeysOnServer: 7})
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })

	if err := cli.EnsurePQPreKeys(ctx); err != nil {
		t.Fatal(err)
	}
	iqs := sent.iqs()
	if len(iqs) != 3 {
		t.Fatalf("sent %d IQs, want SET and two ADDs", len(iqs))
	}
	for _, iq := range iqs {
		ag := iq.AttrGetter()
		if ag.String("xmlns") != "encrypt" || ag.String("type") != "set" || ag.JID("to") != types.ServerJID {
			t.Fatalf("unexpected IQ attrs %v", iq.Attrs)
		}
	}
	set := *iqs[0]
	if tags := childTags(set); !slices.Equal(tags, []string{"pq_last_resort_key", "pq_list"}) {
		t.Fatalf("SET children = %v", tags)
	}
	if id := kyberNodeID(t, set.GetChildByTag("pq_last_resort_key")); id != 8 {
		t.Fatalf("last-resort ID = %d, want start+max = 8", id)
	}
	verifyKyberNodeSignature(t, cli.Store, set.GetChildByTag("pq_last_resort_key"))
	var uploadedIDs []uint32
	for i, want := range []int{3, 3, 1} {
		iq := *iqs[i]
		if i > 0 {
			if tags := childTags(iq); !slices.Equal(tags, []string{"op", "pq_list"}) {
				t.Fatalf("ADD children = %v", tags)
			} else if op := iq.GetChildByTag("op"); op.AttrGetter().String("mode") != "add" {
				t.Fatal("ADD op lacks mode=add")
			}
		}
		pqList := iq.GetChildByTag("pq_list")
		list := pqList.GetChildren()
		if len(list) != want {
			t.Fatalf("IQ %d carries %d keys, want %d", i, len(list), want)
		}
		for _, key := range list {
			if key.Tag != "key" || !slices.Equal(childTags(key), []string{"id", "value", "signature"}) {
				t.Fatalf("pq_list entry = %s %v", key.Tag, childTags(key))
			}
			verifyKyberNodeSignature(t, cli.Store, key)
			uploadedIDs = append(uploadedIDs, kyberNodeID(t, key))
		}
	}
	if !slices.Equal(uploadedIDs, []uint32{1, 2, 3, 4, 5, 6, 7}) {
		t.Fatalf("one-time IDs = %v", uploadedIDs)
	}
	if !kyber.migrated || !slices.Equal(kyber.ids(), []uint32{1, 2, 3, 4, 5, 6, 7, 8}) {
		t.Fatalf("migrated=%v ids=%v", kyber.migrated, kyber.ids())
	}
	for _, key := range kyber.kyberKeys {
		if !key.Uploaded || key.LastResort != (key.KeyID == 8) {
			t.Fatalf("key %d uploaded=%v lastResort=%v", key.KeyID, key.Uploaded, key.LastResort)
		}
	}

	// A migrated device sends nothing until a classic SET resets the flag.
	if err := cli.EnsurePQPreKeys(ctx); err != nil || len(sent.iqs()) != 3 {
		t.Fatalf("migrated device re-uploaded: %v, %d IQs", err, len(sent.iqs()))
	}
	cli.resetPQMigration(ctx)
	if err := cli.EnsurePQPreKeys(ctx); err != nil || len(sent.iqs()) != 6 {
		t.Fatalf("reset device did not upload again: %v, %d IQs", err, len(sent.iqs()))
	}
	if id := kyberNodeID(t, sent.iqs()[3].GetChildByTag("pq_last_resort_key")); id != 16 {
		t.Fatalf("second last-resort ID = %d, want 16", id)
	}
	if latest, _ := kyber.GetLatestKyberLastResortKey(ctx); latest == nil || latest.KeyID != 16 {
		t.Fatalf("latest last-resort key = %v", latest)
	}
}

func TestPQPreKeyUploadStaysOffWithoutGates(t *testing.T) {
	ctx := context.Background()
	for name, setup := range map[string]func(*Client){
		"no callback": func(cli *Client) { cli.GetPQSignalGates = nil },
		"keys upload off": func(cli *Client) {
			cli.GetPQSignalGates = func() PQSignalGates { return PQSignalGates{OneToOneMessages: true} }
		},
		"no kyber store":    func(cli *Client) { cli.Store.KyberPreKeys = nil },
		"signal disabled":   func(cli *Client) { cli.DisabledFeatures.Signal = true },
		"messenger session": func(cli *Client) { cli.MessengerConfig = &MessengerConfig{} },
		"remote keys":       func(cli *Client) { cli.Store.RemoteKeys = true },
	} {
		t.Run(name, func(t *testing.T) {
			cli, _ := newPQUploadClient(t, PQSignalGates{KeysUpload: true, OneToOneMessages: true})
			setup(cli)
			sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })
			if err := cli.EnsurePQPreKeys(ctx); err != nil || len(sent.iqs()) != 0 {
				t.Fatalf("gated-off upload sent %d IQs: %v", len(sent.iqs()), err)
			}
			if cli.pqSignalGates().oneToOne() {
				t.Fatal("PQ 1:1 reported on")
			}
		})
	}
}

func TestPQPreKeySetFailureRemovesKeys(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 2, MaxKeysOnServer: 4})
	installIQResponder(t, cli, iqError)
	if err := cli.EnsurePQPreKeys(ctx); err == nil {
		t.Fatal("rejected SET reported success")
	}
	if kyber.migrated || len(kyber.ids()) != 0 {
		t.Fatalf("rejected SET kept state: migrated=%v ids=%v", kyber.migrated, kyber.ids())
	}
}

// WAPQUploadPreKeysProtocol deletes keys only on a request error. After a
// server error, timeout or disconnect the server may hold them, so they stay
// for decryption, and the device is not marked migrated.
func TestPQPreKeyUploadKeepsKeysWhenOutcomeUnknown(t *testing.T) {
	ctx := context.Background()
	serverError := func(node *waBinary.Node) *waBinary.Node {
		resp := iqError(node)
		resp.Content = []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": "500", "text": "internal-server-error"}}}
		return resp
	}
	t.Run("SET", func(t *testing.T) {
		cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 2, MaxKeysOnServer: 4})
		installIQResponder(t, cli, serverError)
		if err := cli.EnsurePQPreKeys(ctx); err == nil {
			t.Fatal("failed SET reported success")
		}
		if kyber.migrated || !slices.Equal(kyber.ids(), []uint32{1, 2, 5}) {
			t.Fatalf("migrated=%v ids=%v", kyber.migrated, kyber.ids())
		}
	})
	t.Run("ADD", func(t *testing.T) {
		cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 2, MaxKeysOnServer: 4})
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
			if _, isAdd := node.GetOptionalChildByTag("op"); isAdd {
				return serverError(node)
			}
			return iqResult(node)
		})
		if err := cli.EnsurePQPreKeys(ctx); err != nil {
			t.Fatal(err)
		}
		if !kyber.migrated || !slices.Equal(kyber.ids(), []uint32{1, 2, 3, 4, 5}) {
			t.Fatalf("migrated=%v ids=%v", kyber.migrated, kyber.ids())
		}
		if key, _ := kyber.GetKyberPreKey(ctx, 3); key == nil || key.Uploaded {
			t.Fatalf("ADD batch with unknown outcome = %+v, want kept and not marked uploaded", key)
		}
	})
}

// A SET with an unknown outcome is resent with the same keys, so repeated
// timeouts or server errors do not keep generating and storing new keys.
func TestPQPreKeySetRetryReusesRetainedKeys(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 2, MaxKeysOnServer: 4})
	failSET := 2
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if _, isSET := node.GetOptionalChildByTag("pq_last_resort_key"); isSET && failSET > 0 {
			failSET--
			resp := iqError(node)
			resp.Content = []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": "503", "text": "service-unavailable"}}}
			return resp
		}
		return iqResult(node)
	})
	for range 2 {
		if err := cli.EnsurePQPreKeys(ctx); err == nil {
			t.Fatal("failed SET reported success")
		}
	}
	if err := cli.EnsurePQPreKeys(ctx); err != nil {
		t.Fatal(err)
	}
	var lastResortIDs []uint32
	for _, iq := range sent.iqs() {
		if node, ok := iq.GetOptionalChildByTag("pq_last_resort_key"); ok {
			lastResortIDs = append(lastResortIDs, kyberNodeID(t, node))
		}
	}
	if !slices.Equal(lastResortIDs, []uint32{5, 5, 5}) {
		t.Fatalf("SET last-resort IDs = %v, want the same key each time", lastResortIDs)
	}
	if !kyber.migrated || !slices.Equal(kyber.ids(), []uint32{1, 2, 3, 4, 5}) {
		t.Fatalf("migrated=%v ids=%v", kyber.migrated, kyber.ids())
	}
}

// A resent SET may have reached the server on the earlier attempt, so its
// keys stay when the resend is rejected; the next attempt uses a new set.
func TestPQPreKeyRejectedResendKeepsKeys(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 2, MaxKeysOnServer: 4})
	responses := []string{"503", "406"}
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if _, isSET := node.GetOptionalChildByTag("pq_last_resort_key"); isSET && len(responses) > 0 {
			code := responses[0]
			responses = responses[1:]
			resp := iqError(node)
			resp.Content = []waBinary.Node{{Tag: "error", Attrs: waBinary.Attrs{"code": code}}}
			return resp
		}
		return iqResult(node)
	})
	for range 2 {
		if err := cli.EnsurePQPreKeys(ctx); err == nil {
			t.Fatal("failed SET reported success")
		}
	}
	if !slices.Equal(kyber.ids(), []uint32{1, 2, 5}) {
		t.Fatalf("rejected resend removed keys: ids=%v", kyber.ids())
	}
	if cli.pendingPQSet != nil {
		t.Fatal("rejected resend stayed pending")
	}
	if err := cli.EnsurePQPreKeys(ctx); err != nil || !kyber.migrated {
		t.Fatalf("next upload: %v migrated=%v", err, kyber.migrated)
	}
	if key, _ := kyber.GetKyberPreKey(ctx, 6); key == nil || !key.Uploaded {
		t.Fatal("next upload did not use a new set")
	}
}

// If the uploaded keys cannot be marked, the migration flag stays off so the
// next call uploads again, rather than a migrated device with no uploaded
// last-resort key for retry receipts.
func TestPQPreKeyMarkFailureLeavesMigrationOff(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, OneToOneMessages: true, BatchUploadSize: 2, MaxKeysOnServer: 2})
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })
	kyber.markFail = errors.New("store unavailable")
	if err := cli.EnsurePQPreKeys(ctx); err == nil {
		t.Fatal("mark failure reported success")
	}
	if kyber.migrated {
		t.Fatal("device marked migrated although its keys are not marked uploaded")
	}
	kyber.markFail = nil
	if err := cli.EnsurePQPreKeys(ctx); err != nil || !kyber.migrated || len(sent.iqs()) != 2 {
		t.Fatalf("retry: %v migrated=%v IQs=%d", err, kyber.migrated, len(sent.iqs()))
	}
	if _, ok := cli.latestKyberLastResortNode(ctx); !ok {
		t.Fatal("retry receipt has no last-resort key after the retried upload")
	}
}

// Like WAWebUploadPreKeysJob, a classic SET is not sent when the PQ migration
// flag cannot be cleared first.
func TestClassicPreKeyUploadStopsWhenPQResetFails(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true})
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })
	kyber.migrated = true
	kyber.migratedFail = errors.New("store unavailable")
	cli.uploadPreKeys(ctx, false)
	if len(sent.iqs()) != 0 {
		t.Fatalf("classic upload sent %d IQs after a failed PQ reset", len(sent.iqs()))
	}
}

// EnsurePQPreKeys waits for a classic upload in progress, so it cannot mark
// the migration complete for a classic SET that has not finished.
func TestEnsurePQPreKeysWaitsForClassicUpload(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 2, MaxKeysOnServer: 2})
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })
	cli.uploadPreKeysLock.Lock()
	done := make(chan error, 1)
	go func() { done <- cli.EnsurePQPreKeys(ctx) }()
	select {
	case err := <-done:
		t.Fatalf("PQ upload ran during a classic upload: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if len(sent.iqs()) != 0 || kyber.migrated {
		t.Fatal("PQ upload sent during a classic upload")
	}
	cli.uploadPreKeysLock.Unlock()
	if err := <-done; err != nil || !kyber.migrated {
		t.Fatalf("PQ upload after the classic one: %v migrated=%v", err, kyber.migrated)
	}
}

func TestPQPreKeyAddFailureKeepsMigrationAndDropsBatch(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 2, MaxKeysOnServer: 6})
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if _, isAdd := node.GetOptionalChildByTag("op"); isAdd {
			return iqError(node)
		}
		return iqResult(node)
	})
	if err := cli.EnsurePQPreKeys(ctx); err != nil {
		t.Fatal(err)
	}
	if len(sent.iqs()) != 2 {
		t.Fatalf("ADD failure did not stop the batches: %d IQs", len(sent.iqs()))
	}
	// SET kept: keys 1-2 and last resort 7; the rejected batch 3-4 is removed.
	if !kyber.migrated || !slices.Equal(kyber.ids(), []uint32{1, 2, 7}) {
		t.Fatalf("migrated=%v ids=%v", kyber.migrated, kyber.ids())
	}
}

// WAWebHandlePreKeyLow: <pq_count> alone replenishes one batch when migrated.
func TestPQCountNotificationReplenishesOneBatch(t *testing.T) {
	ctx := context.Background()
	cli, kyber := newPQUploadClient(t, PQSignalGates{KeysUpload: true, BatchUploadSize: 4, MaxKeysOnServer: 8})
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })
	notification := &waBinary.Node{
		Tag:     "notification",
		Attrs:   waBinary.Attrs{"from": types.ServerJID, "type": "encrypt", "id": "1"},
		Content: []waBinary.Node{{Tag: "pq_count", Attrs: waBinary.Attrs{"value": "3"}}},
	}
	cli.handleEncryptNotification(ctx, notification)
	if len(sent.iqs()) != 0 {
		t.Fatal("replenished before PQ migration")
	}
	kyber.migrated = true
	cli.handleEncryptNotification(ctx, notification)
	iqs := sent.iqs()
	if len(iqs) != 1 || !slices.Equal(childTags(*iqs[0]), []string{"op", "pq_list"}) {
		t.Fatalf("replenish IQs = %v", sent.tags())
	}
	if pqList := iqs[0].GetChildByTag("pq_list"); len(pqList.GetChildren()) != 4 {
		t.Fatalf("replenish IQs = %v", sent.tags())
	}
	if len(kyber.ids()) != 4 {
		t.Fatalf("stored keys = %v", kyber.ids())
	}
}

func peerBundleNode(jid types.JID, device *store.Device, preKey *keys.PreKey, kyberNode *waBinary.Node) waBinary.Node {
	var reg [4]byte
	binary.BigEndian.PutUint32(reg[:], device.RegistrationID)
	content := []waBinary.Node{
		{Tag: "registration", Content: reg[:]},
		{Tag: "type", Content: []byte{ecc.DjbType}},
		{Tag: "identity", Content: device.IdentityKey.Pub[:]},
		preKeyToNode(preKey),
		preKeyToNode(device.SignedPreKey),
	}
	if kyberNode != nil {
		content = append(content, *kyberNode)
	}
	return waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}, Content: content}
}

func mustKyberNode(t *testing.T, tag string, key *store.KyberPreKey) *waBinary.Node {
	t.Helper()
	node, err := kyberPreKeyNode(tag, key)
	if err != nil {
		t.Fatal(err)
	}
	return &node
}

func TestPreKeyBundleParsesKyberKey(t *testing.T) {
	peerJID := types.JID{User: "200000000000000", Device: 3, Server: types.HiddenUserServer}
	peer, _, _ := newPQTestDevice(peerJID, &store.NoopStore{})
	preKey, _ := peer.PreKeys.GenOnePreKey(context.Background())
	kyberKey, err := peer.GenerateKyberPreKey(77, false)
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := kyberKey.PublicKey()

	for _, tag := range []string{"pqkey", "pq"} {
		bundle, err := nodeToPreKeyBundle(3, peerBundleNode(peerJID, peer, preKey, mustKyberNode(t, tag, kyberKey)))
		if err != nil {
			t.Fatal(err)
		}
		if bundle.KyberPreKeyID().Value != 77 || !slices.Equal(bundle.KyberPreKeyPublic(), pub) || !slices.Equal(bundle.KyberPreKeySignature(), kyberKey.Signature[:]) {
			t.Fatalf("%s was not attached to the bundle", tag)
		}
		if classicBundle(bundle) == bundle || bundleHasKyberPreKey(classicBundle(bundle)) {
			t.Fatal("classicBundle kept the Kyber key")
		}
	}

	malformed := &waBinary.Node{Tag: "pqkey", Content: []waBinary.Node{
		{Tag: "id", Content: []byte{0, 0, 77}},
		{Tag: "value", Content: pub[:32]},
		{Tag: "signature", Content: kyberKey.Signature[:]},
	}}
	bundle, err := nodeToPreKeyBundle(3, peerBundleNode(peerJID, peer, preKey, malformed))
	if err != nil {
		t.Fatalf("a malformed pqkey failed the classic bundle: %v", err)
	}
	if bundleHasKyberPreKey(bundle) {
		t.Fatal("a malformed pqkey was attached")
	}
}

type pqPeer struct {
	jid    types.JID
	device *store.Device
	kyber  *memKyberStore
	preKey *keys.PreKey
	key    *store.KyberPreKey
}

func newPQPeer(t *testing.T, jid types.JID, lastResort bool) *pqPeer {
	t.Helper()
	device, _, kyber := newPQTestDevice(jid, &store.NoopStore{})
	preKey, err := device.PreKeys.GenOnePreKey(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	key, err := device.GenerateKyberPreKey(900, lastResort)
	if err != nil {
		t.Fatal(err)
	}
	if err = kyber.PutKyberPreKeys(context.Background(), []*store.KyberPreKey{key}); err != nil {
		t.Fatal(err)
	}
	return &pqPeer{jid: jid, device: device, kyber: kyber, preKey: preKey, key: key}
}

func (p *pqPeer) cipher(remote types.JID) *session.Cipher {
	builder := session.NewBuilderFromSignal(p.device, remote.SignalAddress(), pbSerializer)
	return session.NewCipher(builder, remote.SignalAddress())
}

func newPQChatClient(t *testing.T, oneToOne bool) (*Client, *memSignalStore, *memKyberStore) {
	t.Helper()
	ownPN := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	ownLID := types.JID{User: "100000000000000", Device: 7, Server: types.HiddenUserServer}
	device, mem, kyber := newPQTestDevice(ownPN, &store.NoopStore{})
	device.LID = ownLID
	cli := NewClient(device, waLog.Noop)
	cli.SynchronousAck = true
	cli.GetPQSignalGates = func() PQSignalGates {
		return PQSignalGates{KeysUpload: true, OneToOneMessages: oneToOne}
	}
	return cli, mem, kyber
}

func deliverPQTestMessage(t *testing.T, cli *Client, from types.JID, id, encType string, content []byte, sessionType string) {
	t.Helper()
	attrs := waBinary.Attrs{"type": encType, "v": "2"}
	if sessionType != "" {
		attrs["session_type"] = sessionType
	}
	node := &waBinary.Node{
		Tag:     "message",
		Attrs:   waBinary.Attrs{"from": from, "id": id, "t": "1700000000", "type": "text"},
		Content: []waBinary.Node{{Tag: "enc", Attrs: attrs, Content: content}},
	}
	info, err := cli.parseMessageInfo(node)
	if err != nil {
		t.Fatal(err)
	}
	cli.decryptMessages(context.Background(), info, node)
}

func marshalText(t *testing.T, text string) []byte {
	t.Helper()
	plaintext, err := proto.Marshal(&waE2E.Message{Conversation: proto.String(text)})
	if err != nil {
		t.Fatal(err)
	}
	return plaintext
}

// A 1:1 chat fanout fetches a pqsupport bundle, builds a PQXDH session in the
// _pq scope and marks the 0x44 ciphertext. The peer decrypts with its Kyber
// key and replies in v4; a classic fanout to the same device keeps X3DH.
func TestPQChatFanoutRoundTrip(t *testing.T) {
	ctx := context.Background()
	cli, mem, _ := newPQChatClient(t, true)
	peer := newPQPeer(t, types.JID{User: "200000000000000", Device: 3, Server: types.HiddenUserServer}, false)
	var fetches []*waBinary.Node
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if _, ok := node.GetOptionalChildByTag("key"); !ok {
			return iqResult(node)
		}
		fetches = append(fetches, node)
		return iqResult(node, waBinary.Node{Tag: "list", Content: []waBinary.Node{
			peerBundleNode(peer.jid, peer.device, peer.preKey, mustKyberNode(t, "pqkey", peer.key)),
		}})
	})
	var received []string
	cli.AddEventHandler(func(evt any) {
		if msg, ok := evt.(*events.Message); ok {
			received = append(received, msg.Message.GetConversation())
		}
	})

	participants, includeIdentity, err := cli.encryptMessageForDevices(withPQFanout(ctx), []types.JID{peer.jid}, "PQ1", marshalText(t, "hello pq"), nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	if len(fetches) != 1 || fetchPQSupport(fetches[0]) != "true" {
		t.Fatalf("PQ fanout fetch did not request pqsupport: %v", fetches)
	}
	if len(participants) != 1 || !includeIdentity {
		t.Fatalf("participants=%d includeIdentity=%v", len(participants), includeIdentity)
	}
	enc := participants[0].GetChildByTag("enc")
	content := enc.Content.([]byte)
	if enc.AttrGetter().String("type") != "pkmsg" || enc.AttrGetter().OptionalString("session_type") != "pq" || content[0] != 0x44 {
		t.Fatalf("enc attrs=%v version byte=%#x", enc.Attrs, content[0])
	}
	addr := peer.jid.SignalAddress().String()
	if sessions := mem.sessionAddresses(); !slices.Equal(sessions, []string{addr + "_pq"}) {
		t.Fatalf("stored sessions = %v, want only the PQ scope", sessions)
	}

	preKeyMsg, err := protocol.NewPreKeySignalMessageFromBytes(content, pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
	if err != nil {
		t.Fatal(err)
	}
	if preKeyMsg.KyberPreKeyID().Value != peer.key.KeyID || len(preKeyMsg.KyberCiphertext()) != 1568 {
		t.Fatal("pkmsg lacks the Kyber prekey ID or ciphertext")
	}
	peerCipher := peer.cipher(cli.getOwnLID())
	plaintext, err := peerCipher.DecryptMessage(ctx, preKeyMsg)
	if err != nil {
		t.Fatalf("peer could not decrypt the PQ pkmsg: %v", err)
	}
	if plaintext, err = unpadMessage(plaintext, 2); err != nil || string(plaintext) != string(marshalText(t, "hello pq")) {
		t.Fatalf("peer plaintext mismatch: %v", err)
	}
	if len(peer.kyber.ids()) != 0 {
		t.Fatal("peer kept the used one-time Kyber key")
	}

	reply, err := peerCipher.Encrypt(ctx, padMessage(marshalText(t, "pq reply")))
	if err != nil {
		t.Fatal(err)
	}
	if reply.Serialize()[0] != 0x44 {
		t.Fatalf("peer reply version byte = %#x", reply.Serialize()[0])
	}
	deliverPQTestMessage(t, cli, peer.jid, "PQR1", "msg", reply.Serialize(), "pq")
	if !slices.Equal(received, []string{"pq reply"}) {
		t.Fatalf("received = %v", received)
	}

	// The next PQ fanout reuses the PQ session without another fetch.
	participants, _, err = cli.encryptMessageForDevices(withPQFanout(ctx), []types.JID{peer.jid}, "PQ2", marshalText(t, "again"), nil, waBinary.Attrs{})
	if err != nil || len(fetches) != 1 {
		t.Fatalf("second PQ send: %v, fetches=%d", err, len(fetches))
	}
	enc = participants[0].GetChildByTag("enc")
	if enc.AttrGetter().String("type") != "msg" || enc.AttrGetter().OptionalString("session_type") != "pq" {
		t.Fatalf("second enc attrs = %v", enc.Attrs)
	}

	// A classic fanout (group SKDM, peer or status) never uses the PQ session.
	participants, _, err = cli.encryptMessageForDevices(ctx, []types.JID{peer.jid}, "C1", marshalText(t, "classic"), nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	if len(fetches) != 2 || fetchPQSupport(fetches[1]) != "" {
		t.Fatal("classic fanout requested a PQ bundle")
	}
	enc = participants[0].GetChildByTag("enc")
	if enc.AttrGetter().OptionalString("session_type") != "" || enc.Content.([]byte)[0] != 0x33 {
		t.Fatalf("classic enc attrs=%v version=%#x", enc.Attrs, enc.Content.([]byte)[0])
	}
	if sessions := mem.sessionAddresses(); !slices.Equal(sessions, []string{addr, addr + "_pq"}) {
		t.Fatalf("stored sessions = %v", sessions)
	}
}

// A PN-addressed device stays classic: WhatsApp Web keeps PQ sessions on
// LID addresses only.
func TestPQChatFanoutKeepsPNDevicesClassic(t *testing.T) {
	ctx := context.Background()
	cli, mem, _ := newPQChatClient(t, true)
	peer := newPQPeer(t, types.JID{User: "15551234567", Device: 2, Server: types.DefaultUserServer}, false)
	installIQResponder(t, cli, nil)
	builder := session.NewBuilderFromSignal(cli.Store, peer.jid.SignalAddress(), pbSerializer)
	if err := builder.ProcessBundle(ctx, signalTestBundle(t, peer.device, uint32(peer.jid.Device))); err != nil {
		t.Fatal(err)
	}
	participants, _, err := cli.encryptMessageForDevices(withPQFanout(ctx), []types.JID{peer.jid}, "PN1", marshalText(t, "pn"), nil, waBinary.Attrs{})
	if err != nil {
		t.Fatal(err)
	}
	enc := participants[0].GetChildByTag("enc")
	if enc.AttrGetter().OptionalString("session_type") != "" || enc.Content.([]byte)[0] != 0x33 {
		t.Fatalf("PN enc attrs=%v version=%#x", enc.Attrs, enc.Content.([]byte)[0])
	}
	if sessions := mem.sessionAddresses(); !slices.Equal(sessions, []string{peer.jid.SignalAddress().String()}) {
		t.Fatalf("stored sessions = %v", sessions)
	}
}

// A peer that fetched our uploaded Kyber key sends a v4 pkmsg; the companion
// decrypts it in the PQ scope, deletes a one-time key and keeps a last resort.
func TestPQIncomingPreKeyMessageConsumesOneTimeKyberKey(t *testing.T) {
	for _, lastResort := range []bool{false, true} {
		ctx := context.Background()
		cli, mem, kyber := newPQChatClient(t, false)
		installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })
		ourKey, err := cli.Store.GenerateKyberPreKey(41, lastResort)
		if err != nil {
			t.Fatal(err)
		}
		_ = kyber.PutKyberPreKeys(ctx, []*store.KyberPreKey{ourKey})
		bundle := signalTestBundle(t, cli.Store, uint32(cli.Store.LID.Device))
		pub, _ := ourKey.PublicKey()
		bundle.SetKyberPreKey(ourKey.KeyID, pub, ourKey.Signature[:])

		peer := newPQPeer(t, types.JID{User: "200000000000000", Device: 3, Server: types.HiddenUserServer}, false)
		builder := session.NewBuilderFromSignal(peer.device, cli.getOwnLID().SignalAddress(), pbSerializer)
		if err = builder.ProcessBundle(ctx, bundle); err != nil {
			t.Fatal(err)
		}
		ciphertext, err := session.NewCipher(builder, cli.getOwnLID().SignalAddress()).Encrypt(ctx, padMessage(marshalText(t, "to companion")))
		if err != nil {
			t.Fatal(err)
		}
		var received []string
		cli.AddEventHandler(func(evt any) {
			if msg, ok := evt.(*events.Message); ok {
				received = append(received, msg.Message.GetConversation())
			}
		})
		// 1:1 PQ sends are gated off here: decryption does not depend on the gate.
		deliverPQTestMessage(t, cli, peer.jid, "IN1", "pkmsg", ciphertext.Serialize(), "pq")
		if !slices.Equal(received, []string{"to companion"}) {
			t.Fatalf("lastResort=%v received = %v", lastResort, received)
		}
		if sessions := mem.sessionAddresses(); !slices.Equal(sessions, []string{peer.jid.SignalAddress().String() + "_pq"}) {
			t.Fatalf("stored sessions = %v", sessions)
		}
		if kept := len(kyber.ids()) == 1; kept != lastResort {
			t.Fatalf("lastResort=%v kept Kyber key=%v", lastResort, kept)
		}
	}
}

func retryReceiptKeys(t *testing.T, sent *sentNodes) []string {
	t.Helper()
	sent.mu.Lock()
	defer sent.mu.Unlock()
	for _, node := range sent.nodes {
		if node.Tag == "receipt" {
			return childTags(node.GetChildByTag("keys"))
		}
	}
	t.Fatal("no retry receipt sent")
	panic("unreachable")
}

// WAWebSendRetryReceiptJob adds <pqkey> before <device-identity> for a 1:1
// peer when PQ 1:1 messages are on and the device is PQ-migrated.
func TestRetryReceiptCarriesPQLastResortKey(t *testing.T) {
	ctx := context.Background()
	peerLID := types.JID{User: "200000000000000", Device: 3, Server: types.HiddenUserServer}
	ownLID := types.JID{User: "100000000000000", Device: 2, Server: types.HiddenUserServer}
	for _, tc := range []struct {
		name     string
		from     types.JID
		oneToOne bool
		migrated bool
		want     []string
	}{
		{"1:1 peer", peerLID, true, true, []string{"type", "identity", "key", "skey", "pqkey", "device-identity"}},
		{"gate off", peerLID, false, true, []string{"type", "identity", "key", "skey", "device-identity"}},
		{"not migrated", peerLID, true, false, []string{"type", "identity", "key", "skey", "device-identity"}},
		{"own device", ownLID, true, true, []string{"type", "identity", "key", "skey", "device-identity"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cli, _, kyber := newPQChatClient(t, tc.oneToOne)
			sent := installIQResponder(t, cli, nil)
			lastResort, err := cli.Store.GenerateKyberPreKey(55, true)
			if err != nil {
				t.Fatal(err)
			}
			lastResort.Uploaded = true
			_ = kyber.PutKyberPreKeys(ctx, []*store.KyberPreKey{lastResort})
			kyber.migrated = tc.migrated
			node := &waBinary.Node{
				Tag:   "message",
				Attrs: waBinary.Attrs{"from": tc.from, "id": "RETRY1", "t": "1700000000", "type": "text"},
				Content: []waBinary.Node{{
					Tag:   "enc",
					Attrs: waBinary.Attrs{"type": "msg", "v": "2", "count": "1"},
				}},
			}
			info, err := cli.parseMessageInfo(node)
			if err != nil {
				t.Fatal(err)
			}
			cli.sendRetryReceipt(ctx, node, info, false)
			if got := retryReceiptKeys(t, sent); !slices.Equal(got, tc.want) {
				t.Fatalf("keys children = %v, want %v", got, tc.want)
			}
			if tc.want[4] == "pqkey" {
				sent.mu.Lock()
				keysNode := sent.nodes[len(sent.nodes)-1].GetChildByTag("keys")
				sent.mu.Unlock()
				pqkey := keysNode.GetChildByTag("pqkey")
				if kyberNodeID(t, pqkey) != 55 {
					t.Fatal("pqkey is not the latest last-resort key")
				}
				verifyKyberNodeSignature(t, cli.Store, pqkey)
			}
		})
	}
}

// WAWebProcessRetryKeyBundle: a retry bundle rebuilds the classic session,
// replaces the PQ session from its Kyber key and the resend uses PQ; a bundle
// without one drops the PQ session.
func TestPQRetryBundleRebuildsSessions(t *testing.T) {
	ctx := context.Background()
	cli, mem, _ := newPQChatClient(t, true)
	peer := newPQPeer(t, types.JID{User: "200000000000000", Device: 3, Server: types.HiddenUserServer}, true)
	bundleFor := func(withKyber bool) *prekey.Bundle {
		preKey, _ := peer.device.PreKeys.GenOnePreKey(ctx)
		var kyberNode *waBinary.Node
		if withKyber {
			kyberNode = mustKyberNode(t, "pqkey", peer.key)
		}
		bundle, err := nodeToPreKeyBundle(3, peerBundleNode(peer.jid, peer.device, preKey, kyberNode))
		if err != nil {
			t.Fatal(err)
		}
		return bundle
	}
	addr := peer.jid.SignalAddress().String()

	retryCtx, bundle, err := cli.preparePQRetrySession(ctx, peer.jid, bundleFor(true), true)
	if err != nil || bundle != nil || !store.IsPQSession(retryCtx) {
		t.Fatalf("retry with Kyber: pq=%v bundle=%v err=%v", store.IsPQSession(retryCtx), bundle, err)
	}
	if sessions := mem.sessionAddresses(); !slices.Equal(sessions, []string{addr, addr + "_pq"}) {
		t.Fatalf("sessions after Kyber retry = %v", sessions)
	}
	enc, _, err := cli.encryptMessageForDevice(retryCtx, marshalText(t, "resend"), peer.jid, nil, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if enc.AttrGetter().OptionalString("session_type") != "pq" || enc.Content.([]byte)[0] != 0x44 {
		t.Fatalf("resend attrs = %v", enc.Attrs)
	}
	classic, _ := mem.GetSession(ctx, addr)
	if classic == nil {
		t.Fatal("classic session missing")
	}

	retryCtx, _, err = cli.preparePQRetrySession(ctx, peer.jid, bundleFor(false), true)
	if err != nil || store.IsPQSession(retryCtx) {
		t.Fatalf("retry without Kyber: pq=%v err=%v", store.IsPQSession(retryCtx), err)
	}
	if sessions := mem.sessionAddresses(); !slices.Equal(sessions, []string{addr}) {
		t.Fatalf("sessions after classic retry = %v", sessions)
	}
}

func TestPQSessionAttr(t *testing.T) {
	for b, want := range map[byte]bool{0x44: true, 0x43: true, 0x33: false, 0x34: false} {
		if pqSessionAttr([]byte{b, 0}) != want {
			t.Fatalf("pqSessionAttr(%#x) != %v", b, want)
		}
	}
	if pqSessionAttr(nil) {
		t.Fatal("empty ciphertext marked as PQ")
	}
}

func fetchPQSupport(iq *waBinary.Node) string {
	key := iq.GetChildByTag("key")
	return key.AttrGetter().OptionalString("pqsupport")
}
