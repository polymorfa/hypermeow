// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package store

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/polymorfa/libsignal-protocol-go/protocol"

	"github.com/polymorfa/hypermeow/types"
)

// userResetStore is a session and identity store whose deletions can fail.
type userResetStore struct {
	resetSessionStore
	identities     map[string][32]byte
	failSessions   error
	failIdentities error
}

type userResetIdentities struct {
	*NoopStore
	*userResetStore
}

func (s *userResetStore) DeleteAllSessions(ctx context.Context, user string) error {
	if s.failSessions != nil {
		return s.failSessions
	}
	return s.resetSessionStore.DeleteAllSessions(ctx, user)
}

func (s *userResetStore) HasSession(ctx context.Context, address string) (bool, error) {
	row, err := s.GetSession(ctx, address)
	return row != nil, err
}

func (s userResetIdentities) DeleteAllIdentities(_ context.Context, user string) error {
	if s.failIdentities != nil {
		return s.failIdentities
	}
	maps.DeleteFunc(s.identities, func(address string, _ [32]byte) bool { return strings.HasPrefix(address, user+":") })
	return nil
}

var allSessionScopes = map[string]func(context.Context) context.Context{
	"classic": func(ctx context.Context) context.Context { return ctx },
	"status":  WithStatusSession,
	"pq":      WithPQSession,
}

func newUserResetDevice(addresses ...string) (*Device, *userResetStore) {
	backend := &userResetStore{resetSessionStore: resetSessionStore{rows: make(map[string][]byte)}, identities: make(map[string][32]byte)}
	for _, address := range addresses {
		backend.identities[address] = [32]byte{1}
		for _, key := range signalSessionScopeKeys(address) {
			backend.rows[key] = cacheTestSession().Serialize()
		}
	}
	return &Device{Sessions: backend, Identities: userResetIdentities{&NoopStore{}, backend}}, backend
}

// Sessions that survive the deletion of a user are not used, and neither is a
// new one stored over them, until the deletion was finished.
func TestFailedUserDeletionStaysPending(t *testing.T) {
	ctx := context.Background()
	broken := errors.New("database is locked")
	first, second, other := protocol.NewSignalAddress("1_1", 1), protocol.NewSignalAddress("1_1", 2), protocol.NewSignalAddress("1_12", 1)
	for name, fail := range map[string]func(*userResetStore, error){
		"sessions":   func(s *userResetStore, err error) { s.failSessions = err },
		"identities": func(s *userResetStore, err error) { s.failIdentities = err },
	} {
		for scope, scoped := range allSessionScopes {
			t.Run(name+" "+scope, func(t *testing.T) {
				ctx := scoped(ctx)
				device, backend := newUserResetDevice(first.String(), second.String(), other.String())
				fail(backend, broken)
				if err := device.DeleteUserIdentitiesAndSessions(ctx, "1_1"); !errors.Is(err, broken) || !errors.Is(err, ErrSignalStorage) {
					t.Fatalf("deletion returned %v", err)
				}
				for _, address := range []*protocol.SignalAddress{first, second} {
					key := SignalSessionAddress(ctx, address.String())
					_, loadErr := device.LoadSession(ctx, address)
					_, containsErr := device.ContainsSession(ctx, address)
					_, _, prefetchErr := device.WithCachedSessions(ctx, []string{key})
					for i, err := range []error{
						loadErr, containsErr, prefetchErr, device.StoreSession(ctx, address, cacheTestSession()),
						device.CheckCachedSession(ctx, key), device.PrepareIdentitySessions(ctx, address), device.ReconcileSessionResets(ctx),
					} {
						if !errors.Is(err, ErrSessionCacheInvalidated) {
							t.Fatalf("use %d of a session that should be gone: %v", i, err)
						}
					}
					if _, bound := backend.identities[address.String()]; !bound {
						t.Fatal("the identity was deleted before the sessions")
					}
				}
				if found, err := device.ContainsSession(ctx, other); err != nil || !found {
					t.Fatalf("session of another user = %v, %v", found, err)
				}
				fail(backend, nil)
				if err := device.StoreSession(ctx, second, cacheTestSession()); err != nil {
					t.Fatal(err)
				}
				if found, err := device.ContainsSession(ctx, first); err != nil || found {
					t.Fatalf("deleted session found = %v, %v", found, err)
				}
				want := append(signalSessionScopeKeys(other.String()), SignalSessionAddress(ctx, second.String()))
				slices.Sort(want)
				if got := slices.Sorted(maps.Keys(backend.rows)); !slices.Equal(got, want) {
					t.Fatalf("sessions = %v, want %v", got, want)
				}
				if got := slices.Collect(maps.Keys(backend.identities)); !slices.Equal(got, []string{other.String()}) || len(device.sessionResetPending) != 0 {
					t.Fatalf("identities = %v, %d deletions pending", got, len(device.sessionResetPending))
				}
			})
		}
	}
}

// Sessions whose deletion failed do not move to the LID, and a failed deletion
// under the LID does not delete the sessions that move there.
func TestMigrationSettlesPendingDeletions(t *testing.T) {
	ctx := context.Background()
	broken := errors.New("database is locked")
	pn := types.JID{User: "15550000002", Device: 1, Server: types.DefaultUserServer}
	lid := types.JID{User: "200000000000002", Device: 1, Server: types.HiddenUserServer}
	type pending struct {
		start func(*Device, *userResetStore) error // fails to delete
		of    types.JID
		moved int // scopes that reach the LID
	}
	tests := make(map[string]pending)
	for name, jid := range map[string]types.JID{"phone number": pn, "LID": lid} {
		moved := map[types.JID]int{pn: 0, lid: 3}[jid]
		tests[name+" user"] = pending{func(device *Device, backend *userResetStore) error {
			backend.failSessions = broken
			return device.DeleteUserIdentitiesAndSessions(ctx, jid.SignalAddressUser())
		}, jid, moved}
		for scope, scoped := range allSessionScopes {
			tests[name+" "+scope] = pending{func(device *Device, backend *userResetStore) error {
				backend.failDelete = SignalSessionAddress(scoped(ctx), jid.SignalAddress().String())
				return device.DeleteSessionsForIdentity(ctx, jid.SignalAddress())
			}, jid, moved}
		}
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			device, backend := newUserResetDevice(pn.SignalAddress().String(), lid.SignalAddress().String())
			if test.start(device, backend) == nil {
				t.Fatal("deletion did not fail")
			}
			before := slices.Sorted(maps.Keys(backend.rows))
			if err := device.MigratePNToLID(ctx, pn, lid); !errors.Is(err, ErrSignalStorage) {
				t.Fatalf("migration with a session that should be gone: %v", err)
			}
			if after := slices.Sorted(maps.Keys(backend.rows)); !slices.Equal(before, after) {
				t.Fatalf("sessions = %v, want %v", after, before)
			}
			backend.failSessions, backend.failDelete = nil, ""
			if test.of == pn {
				maps.DeleteFunc(backend.rows, func(address string, _ []byte) bool {
					return strings.HasPrefix(address, lid.SignalAddressUser()+":")
				})
			}
			if err := device.MigratePNToLID(ctx, pn, lid); err != nil {
				t.Fatal(err)
			}
			found := 0
			for _, scoped := range allSessionScopes {
				if has, err := device.ContainsSession(scoped(ctx), lid.SignalAddress()); err != nil {
					t.Fatal(err)
				} else if has {
					found++
				}
			}
			if found != test.moved || len(backend.rows) != test.moved || len(device.sessionResetPending) != 0 {
				t.Fatalf("%d sessions under the LID, want %d; stored: %v", found, test.moved, slices.Collect(maps.Keys(backend.rows)))
			}
		})
	}
}
