// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/binary"
	"slices"
	"strconv"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/keys"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// digestStore adds the classic prekey upload to the in-memory stores, so a
// digest mismatch can be seen to upload.
type digestStore struct {
	pqMemStore
}

func (d digestStore) GetOrGenPreKeys(ctx context.Context, count uint32) ([]*keys.PreKey, error) {
	out := make([]*keys.PreKey, 0, count)
	for range count {
		key, err := d.GenOnePreKey(ctx)
		if err != nil {
			return nil, err
		}
		out = append(out, key)
	}
	return out, nil
}

func (d digestStore) MarkPreKeysAsUploaded(context.Context, uint32) error { return nil }

func newDigestClient(t *testing.T, gates PQSignalGates) (*Client, *memSignalStore, *memKyberStore) {
	t.Helper()
	id := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	device, mem, kyber := newPQTestDevice(id, &store.NoopStore{})
	device.SetAllStores(digestStore{pqMemStore{mem, kyber}})
	cli := NewClient(device, waLog.Noop)
	cli.GetPQSignalGates = func() PQSignalGates { return gates }
	return cli, mem, kyber
}

func digestIDNode(id uint32) waBinary.Node {
	var b [4]byte
	binary.BigEndian.PutUint32(b[:], id)
	return waBinary.Node{Tag: "id", Content: b[1:]}
}

type testDigest struct {
	preKeyIDs   []uint32
	pqPreKeyIDs []uint32
	lastResort  *uint32
	hash        []byte
}

func (d testDigest) node(cli *Client) waBinary.Node {
	var reg [4]byte
	binary.BigEndian.PutUint32(reg[:], cli.Store.RegistrationID)
	list := make([]waBinary.Node, len(d.preKeyIDs))
	for i, id := range d.preKeyIDs {
		list[i] = digestIDNode(id)
	}
	children := []waBinary.Node{
		{Tag: "registration", Content: reg[:]},
		{Tag: "type", Content: []byte{5}},
		{Tag: "identity", Content: cli.Store.IdentityKey.Pub[:]},
		{Tag: "list", Content: list},
		{Tag: "skey", Content: []waBinary.Node{digestIDNode(cli.Store.SignedPreKey.KeyID)}},
		{Tag: "hash", Content: d.hash},
	}
	if d.pqPreKeyIDs != nil {
		pq := make([]waBinary.Node, len(d.pqPreKeyIDs))
		for i, id := range d.pqPreKeyIDs {
			pq[i] = digestIDNode(id)
		}
		children = append(children, waBinary.Node{Tag: "pq_list", Content: pq})
	}
	if d.lastResort != nil {
		children = append(children, waBinary.Node{Tag: "pq_last_resort_key", Content: []waBinary.Node{digestIDNode(*d.lastResort)}})
	}
	return waBinary.Node{Tag: "digest", Content: children}
}

// expectedDigest computes the server's hash the way the test expects
// WARequestPreKeyDigestProtocol to: identity, signed prekey and signature,
// prekeys in list order, then for SHA-256 the last-resort Kyber key and
// signature and the Kyber prekeys sorted by ID.
func expectedDigest(t *testing.T, cli *Client, preKeyIDs, pqIDs []uint32, lastResort *uint32) []byte {
	t.Helper()
	ctx := context.Background()
	var buf []byte
	buf = append(buf, cli.Store.IdentityKey.Pub[:]...)
	buf = append(buf, cli.Store.SignedPreKey.Pub[:]...)
	buf = append(buf, cli.Store.SignedPreKey.Signature[:]...)
	for _, id := range preKeyIDs {
		key, _ := cli.Store.PreKeys.GetPreKey(ctx, id)
		buf = append(buf, key.Pub[:]...)
	}
	if pqIDs == nil && lastResort == nil {
		sum := sha1.Sum(buf)
		return sum[:]
	}
	if lastResort != nil {
		key, _ := cli.Store.KyberPreKeys.GetKyberPreKey(ctx, *lastResort)
		pub, err := key.PublicKey()
		if err != nil {
			t.Fatal(err)
		}
		buf = append(buf, pub...)
		buf = append(buf, key.Signature[:]...)
	}
	sorted := slices.Clone(pqIDs)
	slices.Sort(sorted)
	for _, id := range sorted {
		key, _ := cli.Store.KyberPreKeys.GetKyberPreKey(ctx, id)
		pub, err := key.PublicKey()
		if err != nil {
			t.Fatal(err)
		}
		buf = append(buf, pub...)
	}
	sum := sha256.Sum256(buf)
	return sum[:]
}

func respondWithDigest(digest func() waBinary.Node) iqResponder {
	return func(node *waBinary.Node) *waBinary.Node {
		if _, ok := node.GetOptionalChildByTag("digest"); ok {
			return iqResult(node, digest())
		}
		return iqResult(node)
	}
}

func uploadSETs(sent *sentNodes) int {
	n := 0
	for _, iq := range sent.iqs() {
		if _, ok := iq.GetOptionalChildByTag("list"); ok && iq.AttrGetter().String("type") == "set" {
			n++
		}
	}
	return n
}

func TestPreKeyDigestMatchesLegacyHash(t *testing.T) {
	ctx := context.Background()
	cli, _, _ := newDigestClient(t, PQSignalGates{})
	var ids []uint32
	for range 3 {
		key, err := cli.Store.PreKeys.GenOnePreKey(ctx)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, key.KeyID)
	}
	slices.Reverse(ids) // the hash keeps the server's list order
	d := testDigest{preKeyIDs: ids, hash: expectedDigest(t, cli, ids, nil, nil)}
	sent := installIQResponder(t, cli, respondWithDigest(func() waBinary.Node { return d.node(cli) }))
	result, err := cli.ValidatePreKeyDigest(ctx)
	if err != nil || result != PreKeyDigestOK {
		t.Fatalf("result %q, err %v", result, err)
	}
	iqs := sent.iqs()
	if len(iqs) != 1 {
		t.Fatalf("sent %d IQs, want only the digest request", len(iqs))
	}
	ag := iqs[0].AttrGetter()
	if ag.String("xmlns") != "encrypt" || ag.String("type") != "get" || ag.JID("to") != types.ServerJID ||
		!slices.Equal(childTags(*iqs[0]), []string{"digest"}) {
		t.Fatalf("digest request %v %v", iqs[0].Attrs, childTags(*iqs[0]))
	}
}

func TestPreKeyDigestMatchesPQHash(t *testing.T) {
	ctx := context.Background()
	gates := PQSignalGates{KeysUpload: true, BatchUploadSize: 3, MaxKeysOnServer: 4}
	cli, _, kyber := newDigestClient(t, gates)
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node { return iqResult(node) })
	if err := cli.EnsurePQPreKeys(ctx); err != nil {
		t.Fatal(err)
	}
	preKey, err := cli.Store.PreKeys.GenOnePreKey(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var oneTime []uint32
	var lastResort uint32
	for _, id := range kyber.ids() {
		key, _ := kyber.GetKyberPreKey(ctx, id)
		if key.LastResort {
			lastResort = id
		} else {
			oneTime = append(oneTime, id)
		}
	}
	slices.Reverse(oneTime) // the hash sorts Kyber prekeys by ID whatever the list order
	d := testDigest{preKeyIDs: []uint32{preKey.KeyID}, pqPreKeyIDs: oneTime, lastResort: &lastResort,
		hash: expectedDigest(t, cli, []uint32{preKey.KeyID}, oneTime, &lastResort)}
	sent := installIQResponder(t, cli, respondWithDigest(func() waBinary.Node { return d.node(cli) }))
	if result, err := cli.ValidatePreKeyDigest(ctx); err != nil || result != PreKeyDigestOK {
		t.Fatalf("result %q, err %v", result, err)
	}
	if n := uploadSETs(sent); n != 0 {
		t.Fatalf("matching digest uploaded %d times", n)
	}
}

func TestPreKeyDigestMismatchReuploads(t *testing.T) {
	ctx := context.Background()
	if _, err := (&Client{}).ValidatePreKeyDigest(ctx); err == nil {
		t.Fatal("digest ran without a store")
	}
	for name, tc := range map[string]struct {
		gates  PQSignalGates
		digest func(preKeyID uint32) testDigest
		want   PreKeyDigestResult
	}{
		"hash": {digest: func(preKeyID uint32) testDigest {
			return testDigest{preKeyIDs: []uint32{preKeyID}, hash: make([]byte, sha1.Size)}
		}, want: PreKeyDigestHashMismatch},
		"unknown prekey": {digest: func(preKeyID uint32) testDigest {
			return testDigest{preKeyIDs: []uint32{preKeyID, preKeyID + 99}, hash: make([]byte, sha1.Size)}
		}, want: PreKeyDigestUnknownPreKey},
		// WAGetKeysForUpload loads no Kyber keys while pq_keys_upload is off.
		"Kyber key with the gate off": {digest: func(preKeyID uint32) testDigest {
			return testDigest{preKeyIDs: []uint32{preKeyID}, pqPreKeyIDs: []uint32{1}, hash: make([]byte, sha256.Size)}
		}, want: PreKeyDigestUnknownPreKey},
	} {
		t.Run(name, func(t *testing.T) {
			cli, _, _ := newDigestClient(t, tc.gates)
			preKey, err := cli.Store.PreKeys.GenOnePreKey(ctx)
			if err != nil {
				t.Fatal(err)
			}
			d := tc.digest(preKey.KeyID)
			sent := installIQResponder(t, cli, respondWithDigest(func() waBinary.Node { return d.node(cli) }))
			result, err := cli.ValidatePreKeyDigest(ctx)
			if err != nil || result != tc.want {
				t.Fatalf("result %q, err %v; want %q", result, err, tc.want)
			}
			if n := uploadSETs(sent); n != 1 {
				t.Fatalf("mismatch uploaded %d times, want 1", n)
			}
		})
	}
}

// A recent upload and a full server count do not stop the repair upload: the
// count says nothing about a digest mismatch.
func TestPreKeyDigestMismatchUploadsDespiteRecentUpload(t *testing.T) {
	ctx := context.Background()
	cli, _, _ := newDigestClient(t, PQSignalGates{})
	preKey, err := cli.Store.PreKeys.GenOnePreKey(ctx)
	if err != nil {
		t.Fatal(err)
	}
	d := testDigest{preKeyIDs: []uint32{preKey.KeyID}, hash: make([]byte, sha1.Size)}
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if _, ok := node.GetOptionalChildByTag("digest"); ok {
			return iqResult(node, d.node(cli))
		}
		if _, ok := node.GetOptionalChildByTag("count"); ok {
			return iqResult(node, waBinary.Node{Tag: "count", Attrs: waBinary.Attrs{"value": strconv.Itoa(WantedPreKeyCount)}})
		}
		return iqResult(node)
	})
	cli.lastPreKeyUpload = time.Now()
	if result, err := cli.ValidatePreKeyDigest(ctx); err != nil || result != PreKeyDigestHashMismatch {
		t.Fatalf("result %q, err %v", result, err)
	}
	if n := uploadSETs(sent); n != 1 {
		t.Fatalf("repair uploaded %d times, want 1", n)
	}
	// An ordinary replenish still backs off in the same state.
	cli.lastPreKeyUpload = time.Now()
	cli.uploadPreKeys(ctx, false)
	if n := uploadSETs(sent); n != 1 {
		t.Fatalf("ordinary upload ignored the recent-upload check: %d SETs", n)
	}
}

func TestPreKeyDigestRegistrationMismatch(t *testing.T) {
	ctx := context.Background()
	cli, _, _ := newDigestClient(t, PQSignalGates{})
	d := testDigest{hash: make([]byte, sha1.Size)}
	installIQResponder(t, cli, respondWithDigest(func() waBinary.Node {
		node := d.node(cli)
		node.GetChildren()[0].Content = []byte{0, 0, 0, 1}
		return node
	}))
	if result, _ := cli.ValidatePreKeyDigest(ctx); result != PreKeyDigestRegIDMismatch {
		t.Fatalf("result %q", result)
	}
}

// WAReceiptUtils.makeRetryReceipt checks the digest from the third retry receipt.
func TestRetryReceiptChecksDigestFromThirdAttempt(t *testing.T) {
	ctx := context.Background()
	cli, _, _ := newDigestClient(t, PQSignalGates{})
	d := testDigest{hash: expectedDigest(t, cli, nil, nil, nil)}
	sent := installIQResponder(t, cli, respondWithDigest(func() waBinary.Node { return d.node(cli) }))
	cli.validatePreKeyDigestForRetry(ctx, 2)
	time.Sleep(20 * time.Millisecond)
	if n := len(sent.iqs()); n != 0 {
		t.Fatalf("second retry sent %d IQs", n)
	}
	cli.validatePreKeyDigestForRetry(ctx, 3)
	deadline := time.Now().Add(2 * time.Second)
	for len(sent.iqs()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("third retry did not request the digest")
		}
		time.Sleep(time.Millisecond)
	}
	// Wait for the check to finish and release the single-flight guard.
	for !cli.preKeyDigestLock.TryLock() {
		time.Sleep(time.Millisecond)
	}
	cli.preKeyDigestLock.Unlock()
	if n := len(sent.iqs()); n != 1 {
		t.Fatalf("sent %d IQs, want one digest request", n)
	}
}

func TestParsePreKeyDigestRejectsMalformedHash(t *testing.T) {
	cli, _, _ := newDigestClient(t, PQSignalGates{})
	node := testDigest{hash: make([]byte, 16)}.node(cli)
	if _, err := parsePreKeyDigest(node); err == nil {
		t.Fatal("16-byte hash accepted")
	}
	node = testDigest{hash: make([]byte, sha256.Size), pqPreKeyIDs: []uint32{1}}.node(cli)
	pqList := node.GetChildByTag("pq_list")
	pqList.GetChildren()[0].Content = []byte{1}
	d, err := parsePreKeyDigest(node)
	if err != nil || d.pqPreKeyIDs != nil {
		t.Fatalf("malformed <pq_list> should be absent: %+v %v", d, err)
	}
}
