// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/keys"
)

type memClassicPreKeyStore struct {
	mu       sync.Mutex
	nextID   uint32
	keys     map[uint32]*keys.PreKey
	uploaded map[uint32]bool
}

func newMemClassicPreKeyStore() *memClassicPreKeyStore {
	return &memClassicPreKeyStore{
		nextID:   1,
		keys:     make(map[uint32]*keys.PreKey),
		uploaded: make(map[uint32]bool),
	}
}

func (m *memClassicPreKeyStore) GetOrGenPreKeys(_ context.Context, count uint32) ([]*keys.PreKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*keys.PreKey, 0, count)
	for id := uint32(1); id < m.nextID && uint32(len(out)) < count; id++ {
		if k, ok := m.keys[id]; ok && !m.uploaded[id] {
			out = append(out, k)
		}
	}
	for uint32(len(out)) < count {
		k := keys.NewPreKey(m.nextID)
		m.keys[m.nextID] = k
		m.nextID++
		out = append(out, k)
	}
	return out, nil
}

func (m *memClassicPreKeyStore) GenOnePreKey(_ context.Context) (*keys.PreKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	k := keys.NewPreKey(m.nextID)
	m.keys[m.nextID] = k
	m.uploaded[m.nextID] = true
	m.nextID++
	return k, nil
}

func (m *memClassicPreKeyStore) GetPreKey(_ context.Context, id uint32) (*keys.PreKey, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.keys[id], nil
}

func (m *memClassicPreKeyStore) RemovePreKey(_ context.Context, id uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.keys, id)
	delete(m.uploaded, id)
	return nil
}

func (m *memClassicPreKeyStore) MarkPreKeysAsUploaded(_ context.Context, upToID uint32) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for id := range m.keys {
		if id <= upToID {
			m.uploaded[id] = true
		}
	}
	return nil
}

func (m *memClassicPreKeyStore) UploadedPreKeyCount(_ context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.uploaded), nil
}

func newPreKeyRefillTestClient(t *testing.T) (*Client, *memClassicPreKeyStore) {
	t.Helper()
	pkStore := newMemClassicPreKeyStore()
	idKey := keys.NewKeyPair()
	signedPreKey := idKey.CreateSignedPreKey(1)
	dev := &store.Device{
		RegistrationID: 1234,
		IdentityKey:    idKey,
		SignedPreKey:   signedPreKey,
		PreKeys:        pkStore,
	}
	cli := NewClient(dev, nil)
	return cli, pkStore
}

func preKeyTestOfflinePreviewNode() *waBinary.Node {
	return &waBinary.Node{
		Tag:   "ib",
		Attrs: waBinary.Attrs{"from": types.ServerJID},
		Content: []waBinary.Node{{
			Tag:   "offline_preview",
			Attrs: waBinary.Attrs{"count": "100", "message": "100", "receipt": "0", "notification": "0", "appdata": "0"},
		}},
	}
}

func preKeyTestOfflineCompleteNode() *waBinary.Node {
	return &waBinary.Node{
		Tag:   "ib",
		Attrs: waBinary.Attrs{"from": types.ServerJID},
		Content: []waBinary.Node{{
			Tag:   "offline",
			Attrs: waBinary.Attrs{"count": "100"},
		}},
	}
}

func encryptCountNotification(value string) *waBinary.Node {
	attrs := waBinary.Attrs{}
	if value != "" {
		attrs["value"] = value
	}
	return &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"from": types.ServerJID, "type": "encrypt", "id": "enc-1"},
		Content: []waBinary.Node{{
			Tag:   "count",
			Attrs: attrs,
		}},
	}
}

func TestPreKeyRefillUploads812OnAnyCountNotification(t *testing.T) {
	if WantedPreKeyCount != 812 {
		t.Fatalf("WantedPreKeyCount = %d, want 812", WantedPreKeyCount)
	}
	if MinPreKeyCount != 5 {
		t.Fatalf("MinPreKeyCount = %d, want 5", MinPreKeyCount)
	}

	for _, value := range []string{"0", "4", "5", "10", "30", ""} {
		t.Run("value="+value, func(t *testing.T) {
			cli, _ := newPreKeyRefillTestClient(t)
			var uploadedCount atomic.Int32
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				if list, ok := node.GetOptionalChildByTag("list"); ok {
					uploadedCount.Store(int32(len(list.GetChildren())))
				}
				return iqResult(node)
			})

			cli.handleEncryptNotification(context.Background(), encryptCountNotification(value))
			if got := uploadedCount.Load(); got != 812 {
				t.Fatalf("uploaded %d prekeys for <count value=%q>, want 812", got, value)
			}
		})
	}
}

func TestPreKeyRefillIgnoresEmptyEncryptNotification(t *testing.T) {
	cli, _ := newPreKeyRefillTestClient(t)
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node)
	})
	cli.handleEncryptNotification(context.Background(), &waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"from": types.ServerJID, "type": "encrypt", "id": "empty-1"},
	})
	if len(sent.iqs()) != 0 {
		t.Fatalf("sent %d IQs for empty encrypt notification, want 0", len(sent.iqs()))
	}
}

func TestPreKeyRefillRunsOneAtATime(t *testing.T) {
	cli, _ := newPreKeyRefillTestClient(t)
	inIQ := make(chan struct{}, 4)
	releaseIQ := make(chan struct{})
	var setCount atomic.Int32

	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if _, ok := node.GetOptionalChildByTag("list"); ok {
			setCount.Add(1)
			inIQ <- struct{}{}
			<-releaseIQ
		}
		return iqResult(node)
	})

	done1 := make(chan struct{})
	go func() {
		cli.handleEncryptNotification(context.Background(), encryptCountNotification("10"))
		close(done1)
	}()

	select {
	case <-inIQ:
	case <-time.After(time.Second):
		t.Fatal("first prekey refill did not start")
	}

	// Concurrent notification returns immediately without starting a second refill.
	done2 := make(chan struct{})
	go func() {
		cli.handleEncryptNotification(context.Background(), encryptCountNotification("9"))
		close(done2)
	}()
	select {
	case <-done2:
	case <-time.After(time.Second):
		t.Fatal("duplicate prekey refill blocked instead of skipping")
	}

	close(releaseIQ)
	<-done1

	if got := setCount.Load(); got != 1 {
		t.Fatalf("upload SET count = %d, want 1", got)
	}

	// Once finished, a later notification can refill again.
	cli.lastPreKeyUpload = time.Time{}
	cli.handleEncryptNotification(context.Background(), encryptCountNotification("8"))
	if got := setCount.Load(); got != 2 {
		t.Fatalf("upload SET count after second refill = %d, want 2", got)
	}
}

func TestPreKeyRefillWaitsForOfflineDeliveryEnd(t *testing.T) {
	cli, _ := newPreKeyRefillTestClient(t)
	uploaded := make(chan int, 4)
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if list, ok := node.GetOptionalChildByTag("list"); ok {
			uploaded <- len(list.GetChildren())
		}
		return iqResult(node)
	})

	cli.handleIB(context.Background(), preKeyTestOfflinePreviewNode())

	done1 := make(chan struct{})
	go func() {
		cli.handleEncryptNotification(context.Background(), encryptCountNotification("12"))
		close(done1)
	}()

	// A duplicate notification while waiting for offline delivery end is dropped.
	time.Sleep(20 * time.Millisecond)
	cli.handleEncryptNotification(context.Background(), encryptCountNotification("11"))

	select {
	case n := <-uploaded:
		t.Fatalf("uploaded %d prekeys before offline delivery ended", n)
	case <-time.After(50 * time.Millisecond):
	}

	cli.handleIB(context.Background(), preKeyTestOfflineCompleteNode())

	select {
	case n := <-uploaded:
		if n != 812 {
			t.Fatalf("uploaded %d prekeys after offline delivery ended, want 812", n)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for prekey upload after offline delivery ended")
	}
	<-done1

	select {
	case n := <-uploaded:
		t.Fatalf("unexpected second upload of %d prekeys", n)
	case <-time.After(40 * time.Millisecond):
	}
}

func TestPreKeyRefillProceedsAfterOfflineWaitTimeout(t *testing.T) {
	cli, _ := newPreKeyRefillTestClient(t)
	cli.offlineDeliveryTimeout = 30 * time.Millisecond
	uploaded := make(chan int, 1)
	installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		if list, ok := node.GetOptionalChildByTag("list"); ok {
			uploaded <- len(list.GetChildren())
		}
		return iqResult(node)
	})

	cli.handleIB(context.Background(), preKeyTestOfflinePreviewNode())
	cli.handleEncryptNotification(context.Background(), encryptCountNotification("10"))

	select {
	case n := <-uploaded:
		if n != 812 {
			t.Fatalf("uploaded %d prekeys after timeout, want 812", n)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for prekey upload after offline wait timeout")
	}
}

func TestPreKeyRefillAbortsOfflineWaitOnDisconnect(t *testing.T) {
	cli, _ := newPreKeyRefillTestClient(t)
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		return iqResult(node)
	})

	cli.handleIB(context.Background(), preKeyTestOfflinePreviewNode())
	done := make(chan struct{})
	go func() {
		cli.handleEncryptNotification(context.Background(), encryptCountNotification("10"))
		close(done)
	}()

	time.Sleep(20 * time.Millisecond)
	cli.abortOfflineDelivery()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("refill did not exit when offline delivery was aborted")
	}
	if len(sent.iqs()) != 0 {
		t.Fatalf("sent %d IQs after disconnect abort, want 0", len(sent.iqs()))
	}
	if cli.preKeyRefillInFlight.Load() {
		t.Fatal("preKeyRefillInFlight remained set after abort")
	}
}
