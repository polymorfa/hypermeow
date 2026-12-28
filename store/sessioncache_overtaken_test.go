// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package store

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/state/record"

	"github.com/polymorfa/hypermeow/types"
)

func (s *resetSessionStore) PutSession(_ context.Context, address string, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rows[address] = bytes.Clone(data)
	return nil
}

func (s *resetSessionStore) GetSession(_ context.Context, address string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return bytes.Clone(s.rows[address]), nil
}

func (s *resetSessionStore) deletePrefix(user string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	maps.DeleteFunc(s.rows, func(address string, _ []byte) bool { return strings.HasPrefix(address, user+":") })
}

func (s *resetSessionStore) DeleteAllSessions(_ context.Context, user string) error {
	s.deletePrefix(user)
	return nil
}

func (s *resetSessionStore) MigratePNToLID(_ context.Context, pn, lid types.JID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for address, row := range maps.Clone(s.rows) {
		if device, ok := strings.CutPrefix(address, pn.SignalAddressUser()+":"); ok {
			s.rows[lid.SignalAddressUser()+":"+device] = row
			delete(s.rows, address)
		}
	}
	return nil
}

func overtakenTestSession(counter uint32) *record.Session {
	sess := cacheTestSession()
	sess.SessionState().SetPreviousCounter(counter)
	return sess
}

func TestCachedSessionsOvertakenByAnotherUse(t *testing.T) {
	ctx := context.Background()
	used, unused, untouched := protocol.NewSignalAddress("1", 1), protocol.NewSignalAddress("2", 1), protocol.NewSignalAddress("3", 1)
	addresses := []string{used.String(), unused.String(), untouched.String()}
	setup := func(t *testing.T) (*Device, *resetSessionStore, context.Context) {
		t.Helper()
		backend := &resetSessionStore{rows: make(map[string][]byte)}
		for _, address := range addresses {
			backend.rows[address] = overtakenTestSession(1).Serialize()
		}
		device := &Device{Sessions: backend}
		_, cached, err := device.WithCachedSessions(ctx, addresses)
		if err != nil {
			t.Fatal(err)
		}
		for _, address := range []*protocol.SignalAddress{used, untouched} {
			if err = device.StoreSession(cached, address, overtakenTestSession(2)); err != nil {
				t.Fatal(err)
			}
		}
		for _, address := range []*protocol.SignalAddress{used, unused} {
			if err = device.StoreSession(ctx, address, overtakenTestSession(3)); err != nil {
				t.Fatal(err)
			}
		}
		// An unused copy is read again.
		sess, err := device.LoadSession(cached, unused)
		if err != nil || sess.SessionState().PreviousCounter() != 3 {
			t.Fatalf("cache kept an old copy: %v", err)
		}
		return device, backend, cached
	}
	counter := func(t *testing.T, device *Device, address *protocol.SignalAddress) uint32 {
		t.Helper()
		sess, err := device.LoadSession(ctx, address)
		if err != nil {
			t.Fatal(err)
		}
		return sess.SessionState().PreviousCounter()
	}

	t.Run("SaveCachedSessions", func(t *testing.T) {
		device, _, cached := setup(t)
		overtaken, err := device.SaveCachedSessions(cached)
		if err != nil || !slices.Equal(overtaken, []string{used.String()}) {
			t.Fatalf("overtaken = %v, %v", overtaken, err)
		}
		if got := []uint32{counter(t, device, used), counter(t, device, unused), counter(t, device, untouched)}; !slices.Equal(got, []uint32{3, 3, 2}) {
			t.Fatalf("stored counters = %v", got)
		}
	})
	t.Run("PutCachedSessions", func(t *testing.T) {
		device, _, cached := setup(t)
		if err := device.PutCachedSessions(cached); !errors.Is(err, ErrSessionCacheInvalidated) {
			t.Fatalf("overtaken session was not reported: %v", err)
		}
		if got := []uint32{counter(t, device, used), counter(t, device, unused), counter(t, device, untouched)}; !slices.Equal(got, []uint32{3, 3, 1}) {
			t.Fatalf("stored counters = %v", got)
		}
	})
	t.Run("two caches", func(t *testing.T) {
		device, _, first := setup(t)
		_, second, err := device.WithCachedSessions(ctx, addresses)
		if err != nil {
			t.Fatal(err)
		}
		if err = device.StoreSession(second, untouched, overtakenTestSession(4)); err != nil {
			t.Fatal(err)
		}
		if _, err = device.SaveCachedSessions(first); err != nil {
			t.Fatal(err)
		}
		if overtaken, err := device.SaveCachedSessions(second); err != nil || !slices.Equal(overtaken, []string{untouched.String()}) {
			t.Fatalf("overtaken = %v, %v", overtaken, err)
		}
		// A context stays usable after it was saved, and stays protected.
		if err = device.StoreSession(second, untouched, overtakenTestSession(5)); err != nil {
			t.Fatal(err)
		}
		if err = device.StoreSession(ctx, untouched, overtakenTestSession(6)); err != nil {
			t.Fatal(err)
		}
		if overtaken, err := device.SaveCachedSessions(second); err != nil || len(overtaken) != 1 {
			t.Fatalf("overtaken = %v, %v", overtaken, err)
		}
		if len(device.sessionCaches) != 0 {
			t.Fatalf("%d caches still open", len(device.sessionCaches))
		}
	})
}

func TestAbandonedSessionCachesAreForgotten(t *testing.T) {
	ctx := context.Background()
	device := &Device{Sessions: &resetSessionStore{rows: make(map[string][]byte)}}
	for range 100 {
		if _, _, err := device.WithCachedSessions(ctx, []string{"1:1"}); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	_, cached, err := device.WithCachedSessions(ctx, []string{"1:1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(device.sessionCaches) != 1 {
		t.Fatalf("%d caches still listed", len(device.sessionCaches))
	}
	if err = device.PutCachedSessions(cached); err != nil || len(device.sessionCaches) != 0 {
		t.Fatalf("stored cache still listed: %v", err)
	}
}

// Deleting or moving all sessions of a user reaches every scope of every open cache.
func TestCachedSessionsOfChangedUser(t *testing.T) {
	ctx := context.Background()
	pn := types.JID{User: "15550000002", Device: 1, Server: types.DefaultUserServer}
	lid := types.JID{User: "200000000000002", Device: 1, Server: types.HiddenUserServer}
	scopes := []string{"", statusSessionSuffix, pqSessionSuffix}
	other := protocol.NewSignalAddress("155500000022", 1)
	for name, change := range map[string]func(*Device) error{
		"deleted": func(device *Device) error {
			return device.DeleteUserIdentitiesAndSessions(ctx, pn.SignalAddressUser(), lid.SignalAddressUser())
		},
		"moved": func(device *Device) error { return device.MigratePNToLID(ctx, pn, lid) },
	} {
		t.Run(name, func(t *testing.T) {
			backend := &resetSessionStore{rows: make(map[string][]byte)}
			device := &Device{Sessions: backend, Identities: &NoopStore{}}
			addresses := []string{other.String()}
			for _, scope := range scopes {
				addresses = append(addresses, pn.SignalAddress().String()+scope, lid.SignalAddress().String()+scope)
			}
			for _, address := range addresses {
				backend.rows[address] = overtakenTestSession(1).Serialize()
			}
			_, unused, err := device.WithCachedSessions(ctx, addresses)
			if err != nil {
				t.Fatal(err)
			}
			_, used, err := device.WithCachedSessions(ctx, addresses)
			if err != nil {
				t.Fatal(err)
			}
			for _, address := range addresses {
				if !putCachedSession(used, device, address, overtakenTestSession(2)) {
					t.Fatal("session was not cached")
				}
			}
			if err = change(device); err != nil {
				t.Fatal(err)
			}
			after := maps.Clone(backend.rows)
			for _, cached := range []context.Context{unused, used} {
				for _, address := range addresses {
					if item, _ := getSessionCache(cached, device).Get(address); (item.Record != nil) != (address == other.String()) {
						t.Fatalf("%s is still cached (found: %v)", address, item.Found)
					}
				}
			}
			if overtaken, err := device.SaveCachedSessions(unused); err != nil || len(overtaken) != 0 {
				t.Fatalf("overtaken = %v, %v", overtaken, err)
			}
			overtaken, err := device.SaveCachedSessions(used)
			slices.Sort(overtaken)
			want := slices.Sorted(slices.Values(addresses[1:]))
			if err != nil || !slices.Equal(overtaken, want) {
				t.Fatalf("overtaken = %v, %v; want %v", overtaken, err, want)
			}
			after[other.String()] = overtakenTestSession(2).Serialize()
			if !maps.EqualFunc(backend.rows, after, bytes.Equal) {
				t.Fatalf("stored %v, want %v", slices.Collect(maps.Keys(backend.rows)), slices.Collect(maps.Keys(after)))
			}
		})
	}
}

// A session deleted through its own cache is not stored again.
func TestDeleteSessionInOwnCache(t *testing.T) {
	ctx := context.Background()
	address := protocol.NewSignalAddress("1", 1)
	for name, overtaken := range map[string]bool{"alone": false, "after another use": true} {
		t.Run(name, func(t *testing.T) {
			backend := &resetSessionStore{rows: map[string][]byte{address.String(): overtakenTestSession(1).Serialize()}}
			device := &Device{Sessions: backend}
			_, cached, err := device.WithCachedSessions(ctx, []string{address.String()})
			if err != nil {
				t.Fatal(err)
			}
			if err = device.StoreSession(cached, address, overtakenTestSession(2)); err != nil {
				t.Fatal(err)
			}
			if overtaken {
				if err = device.StoreSession(ctx, address, overtakenTestSession(3)); err != nil {
					t.Fatal(err)
				}
			}
			if err = device.DeleteSession(cached, address); err != nil {
				t.Fatal(err)
			}
			if found, err := device.ContainsSession(cached, address); err != nil || found {
				t.Fatalf("deleted session found = %v, %v", found, err)
			}
			// What was encrypted before the other use still has to be dropped.
			if err = device.PutCachedSessions(cached); errors.Is(err, ErrSessionCacheInvalidated) != overtaken {
				t.Fatalf("stored cache: %v", err)
			}
			if len(backend.rows) != 0 {
				t.Fatal("the deleted session came back")
			}
		})
	}
}

// A stored session that can not be read counts as missing, and can be replaced.
func TestUnreadableSessionIsNotPrefetched(t *testing.T) {
	ctx := context.Background()
	address := protocol.NewSignalAddress("1", 1)
	device := &Device{Sessions: &resetSessionStore{rows: map[string][]byte{address.String(): {0xff}}}}
	existing, cached, err := device.WithCachedSessions(ctx, []string{address.String()})
	if err != nil {
		t.Fatal(err)
	}
	if exists, known := existing[address.String()]; exists || !known {
		t.Fatalf("existing = %v", existing)
	}
	if found, err := device.ContainsSession(cached, address); err != nil || found {
		t.Fatalf("found = %v, %v", found, err)
	}
	if _, err = device.LoadSession(cached, address); err != nil {
		t.Fatal(err)
	}
}

// Only failures of the store are ErrSignalStorage.
func TestSignalStorageErrors(t *testing.T) {
	ctx := context.Background()
	address := protocol.NewSignalAddress("1", 1)
	broken := errors.New("database is closed")
	device := &Device{Sessions: &failingSessionStore{err: broken}}
	_, loadErr := device.LoadSession(ctx, address)
	_, containsErr := device.ContainsSession(ctx, address)
	for _, err := range []error{loadErr, containsErr, device.StoreSession(ctx, address, cacheTestSession())} {
		if !errors.Is(err, ErrSignalStorage) || !errors.Is(err, broken) {
			t.Fatalf("store error = %v", err)
		}
	}
	device.Sessions = &resetSessionStore{rows: map[string][]byte{address.String(): {0xff}}}
	if _, err := device.LoadSession(ctx, address); err == nil || errors.Is(err, ErrSignalStorage) {
		t.Fatalf("unreadable session = %v", err)
	}
}

type failingSessionStore struct {
	countingSessionStore
	err error
}

func (s *failingSessionStore) GetSession(context.Context, string) ([]byte, error) { return nil, s.err }
func (s *failingSessionStore) HasSession(context.Context, string) (bool, error)   { return false, s.err }
func (s *failingSessionStore) PutSession(context.Context, string, []byte) error   { return s.err }
