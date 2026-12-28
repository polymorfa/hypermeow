// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"weak"

	"github.com/polymorfa/libsignal-protocol-go/state/record"
	"github.com/rs/zerolog"

	"go.mau.fi/util/exsync"
)

type contextKey int

const (
	contextKeySessionCache contextKey = iota
	contextKeySessionStateLock
	contextKeySessionTransaction
)

// Bound completed reset history and outstanding deletion failures separately.
const maxSessionResetAddresses = 1024

// WithSessionTransaction marks work whose writes are not yet committed.
// Reconcile pending session deletions before entering this context. Custom
// transactional stores must mark their callbacks as well.
func WithSessionTransaction(ctx context.Context) context.Context {
	if SessionTransactionActive(ctx) {
		return ctx
	}
	return context.WithValue(ctx, contextKeySessionTransaction, true)
}

// SessionTransactionActive reports the session-state transaction marker.
func SessionTransactionActive(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	active, _ := ctx.Value(contextKeySessionTransaction).(bool)
	return active
}

func (device *Device) sessionTransactionActive(ctx context.Context) bool {
	if SessionTransactionActive(ctx) {
		return true
	}
	backend, ok := device.Sessions.(SessionTransactionState)
	return ok && backend.SessionTransactionActive(ctx)
}

// ErrSessionCacheInvalidated means an identity reset or another use of a session
// overtook the cache. Ciphertexts made with the cache must not be sent.
var ErrSessionCacheInvalidated = errors.New("session cache was invalidated")

// ErrSessionTransaction means that a change of all sessions of a user was
// refused because the context belongs to a store transaction.
var ErrSessionTransaction = errors.New("sessions of a user can not be changed in a transaction")

type sessionCacheEntry struct {
	Generation uint64
	Dirty      bool
	Found      bool
	// Overtaken marks an entry whose stored session changed after it was used.
	Overtaken bool
	Record    *record.Session // nil to read it again
}

type sessionCache struct {
	*exsync.Map[string, sessionCacheEntry]
	epoch uint64
	owner *Device
	open  bool
	// resetUsers holds the sessionUserKey of users deleted while the cache was
	// open and had one of their addresses. It has its own lock, because a
	// transaction may ask for it while session work waits for its store locks.
	resetUsers map[string]struct{}
	resetLock  sync.Mutex
}

// openSessionCache lists cache in device.sessionCaches until it is stored. The
// references are weak because a caller may drop its context without storing it.
// The caller holds sessionStateLock.
func (device *Device) openSessionCache(cache *sessionCache) {
	if cache.open {
		return
	}
	cache.open = true
	device.sessionCaches = append(slices.DeleteFunc(device.sessionCaches, func(ref weak.Pointer[sessionCache]) bool {
		return ref.Value() == nil
	}), weak.Make(cache))
}

func (device *Device) closeSessionCache(cache *sessionCache) {
	cache.open = false
	cache.resetLock.Lock()
	cache.resetUsers = nil
	cache.resetLock.Unlock()
	device.sessionCaches = slices.DeleteFunc(device.sessionCaches, func(ref weak.Pointer[sessionCache]) bool {
		return ref.Value() == cache
	})
}

// sessionChanging tells the other open caches that the stored session at address
// is about to change. They read an unused copy again; a used one is overtaken.
// The caller holds sessionStateLock from reading the session to storing it.
func (device *Device) sessionChanging(ctx context.Context, address string) {
	if len(device.sessionCaches) == 0 {
		return
	}
	own := getSessionCache(ctx, device)
	for _, ref := range device.sessionCaches {
		if cache := ref.Value(); cache != nil && cache != own {
			cache.overtake(address)
		}
	}
}

// sessionUserKey returns the start of all session addresses of a Signal user.
func sessionUserKey(address string) string {
	return address[:strings.IndexByte(address, ':')+1]
}

// userSessionsChanging tells every open cache, that of ctx too, that all stored
// sessions of a Signal user are about to change, in every scope, and with reset
// that the user is deleted.
// The caller holds sessionStateLock from here to the end of the change.
func (device *Device) userSessionsChanging(userKey string, reset bool) {
	for _, ref := range device.sessionCaches {
		cache := ref.Value()
		if cache == nil {
			continue
		}
		var addresses []string
		for address := range cache.Iter() {
			if strings.HasPrefix(address, userKey) {
				addresses = append(addresses, address)
			}
		}
		for _, address := range addresses {
			cache.overtake(address)
		}
		if reset && len(addresses) > 0 {
			cache.resetLock.Lock()
			if cache.resetUsers == nil {
				cache.resetUsers = make(map[string]struct{})
			}
			cache.resetUsers[userKey] = struct{}{}
			cache.resetLock.Unlock()
		}
	}
}

// UserWasReset returns whether DeleteUserIdentitiesAndSessions was called for
// the user of a session address after WithCachedSessions returned ctx. A prekey
// bundle requested before that may hold the old identity and must not be used.
// The address must be one of those given to WithCachedSessions.
func (device *Device) UserWasReset(ctx context.Context, address string) bool {
	cache := getSessionCache(ctx, device)
	if cache == nil {
		return false
	}
	cache.resetLock.Lock()
	defer cache.resetLock.Unlock()
	_, reset := cache.resetUsers[sessionUserKey(address)]
	return reset
}

// overtake drops the copy of the session at address, and remembers if it was used.
func (cache *sessionCache) overtake(address string) {
	if item, ok := cache.Get(address); ok {
		cache.Set(address, sessionCacheEntry{Generation: item.Generation, Overtaken: item.Dirty || item.Overtaken})
	}
}

// forget records that the owner of the cache deleted the session at address.
func (cache *sessionCache) forget(address string, generation uint64) {
	previous, _ := cache.Get(address)
	cache.Set(address, sessionCacheEntry{
		Generation: generation,
		Overtaken:  previous.Overtaken,
		Record:     record.NewSession(SignalProtobufSerializer.Session, SignalProtobufSerializer.State),
	})
}

type sessionStateGuard struct {
	device *Device
	parent *sessionStateGuard
}

// WithSessionStateLock orders local session mutations before database transactions.
// The callback context permits nested operations and must not escape the callback.
// Callers nesting different devices must use a consistent order across goroutines.
func (device *Device) WithSessionStateLock(ctx context.Context, fn func(context.Context) error) error {
	held, _ := ctx.Value(contextKeySessionStateLock).(*sessionStateGuard)
	for current := held; current != nil; current = current.parent {
		if current.device == device {
			return fn(ctx)
		}
	}
	device.sessionStateLock.Lock()
	defer device.sessionStateLock.Unlock()
	return fn(context.WithValue(ctx, contextKeySessionStateLock, &sessionStateGuard{device: device, parent: held}))
}

type sessionIterator interface {
	IterateSessions(context.Context, []string, func(string, []byte) error) error
}

type sessionLoader interface {
	IterateSession(context.Context, string, func([]byte) error) (bool, error)
}

func getSessionCache(ctx context.Context, device *Device) *sessionCache {
	if ctx == nil {
		return nil
	}
	val := ctx.Value(contextKeySessionCache)
	if val == nil {
		return nil
	}
	if cache, ok := val.(*sessionCache); ok && cache.owner == device {
		return cache
	}
	return nil
}

// newCacheEntry returns the entry for a stored session, or for none if raw is
// nil. One that can not be read counts as missing, and a new session replaces it.
func newCacheEntry(ctx context.Context, addr string, raw []byte, generation uint64) sessionCacheEntry {
	if raw != nil {
		sess, err := record.NewSessionFromBytes(raw, SignalProtobufSerializer.Session, SignalProtobufSerializer.State)
		if err == nil {
			return sessionCacheEntry{Generation: generation, Found: true, Record: sess}
		}
		zerolog.Ctx(ctx).Err(err).
			Str("address", addr).
			Msg("Failed to deserialize session")
	}
	return sessionCacheEntry{
		Generation: generation,
		Record:     record.NewSession(SignalProtobufSerializer.Session, SignalProtobufSerializer.State),
	}
}

// cachedSession returns the entry of cache at addr. It reads the session from
// the store if the cache does not have it, or not anymore after another use.
func (device *Device) cachedSession(ctx context.Context, cache *sessionCache, addr string) (sessionCacheEntry, error) {
	previous, ok := cache.Get(addr)
	if previous.Record != nil {
		return previous, nil
	} else if !ok {
		previous.Generation = cache.epoch
	}
	item := newCacheEntry(ctx, addr, nil, previous.Generation)
	err := device.readSession(ctx, addr, func(raw []byte) error {
		item = newCacheEntry(ctx, addr, raw, previous.Generation)
		return nil
	})
	if err != nil {
		return sessionCacheEntry{}, err
	}
	item.Overtaken = previous.Overtaken
	device.openSessionCache(cache)
	cache.Set(addr, item)
	return item, nil
}

func putCachedSession(ctx context.Context, device *Device, addr string, record *record.Session) bool {
	cache := getSessionCache(ctx, device)
	if cache == nil {
		return false
	}
	device.openSessionCache(cache)
	generation, overtaken := cache.epoch, false
	if previous, ok := cache.Get(addr); ok {
		generation, overtaken = previous.Generation, previous.Overtaken
	}
	cache.Set(addr, sessionCacheEntry{
		Generation: generation,
		Dirty:      true,
		Found:      true,
		Overtaken:  overtaken,
		Record:     record,
	})
	return true
}

// CheckCachedSession rejects stale or incompletely reset state before local crypto.
func (device *Device) CheckCachedSession(ctx context.Context, address string) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		return device.checkCachedSession(ctx, address)
	})
}

// The caller holds sessionStateLock across validation and local state use.
func (device *Device) checkCachedSession(ctx context.Context, address string) error {
	if cache := getSessionCache(ctx, device); cache != nil {
		generation := cache.epoch
		if item, ok := cache.Get(address); ok {
			generation = item.Generation
		}
		if generation < device.sessionResetFloor || device.sessionResetAddresses[address] > generation {
			return ErrSessionCacheInvalidated
		}
	}
	return device.reconcilePendingSession(ctx, address)
}

// WithCachedSessions loads the sessions at addresses once and returns a context
// whose session changes stay in memory until PutCachedSessions or
// SaveCachedSessions stores them.
func (device *Device) WithCachedSessions(ctx context.Context, addresses []string) (map[string]bool, context.Context, error) {
	if len(addresses) == 0 {
		return nil, ctx, nil
	}
	var found map[string]bool
	var cached context.Context
	err := device.WithSessionStateLock(ctx, func(locked context.Context) (err error) {
		found, cached, err = device.withCachedSessions(locked, addresses)
		return
	})
	if err != nil {
		return nil, ctx, err
	}
	return found, context.WithValue(ctx, contextKeySessionCache, getSessionCache(cached, device)), nil
}

func (device *Device) withCachedSessions(ctx context.Context, addresses []string) (map[string]bool, context.Context, error) {
	if len(addresses) == 0 {
		return nil, ctx, nil
	}

	for _, address := range addresses {
		// A new prefetch must not bless a row whose deletion failed. The
		// previous context may be stale, so validate pending state alone.
		if err := device.reconcilePendingSession(ctx, address); err != nil {
			return nil, ctx, err
		}
	}

	wrapped := make(map[string]sessionCacheEntry, len(addresses))
	existingSessions := make(map[string]bool, len(addresses))
	for _, addr := range addresses {
		wrapped[addr] = newCacheEntry(ctx, addr, nil, device.sessionResetEpoch)
		existingSessions[addr] = false
	}
	loadSession := func(addr string, rawSess []byte) error {
		item := newCacheEntry(ctx, addr, rawSess, device.sessionResetEpoch)
		wrapped[addr], existingSessions[addr] = item, item.Found
		return nil
	}
	if iterator, ok := device.Sessions.(sessionIterator); ok {
		if err := iterator.IterateSessions(ctx, addresses, loadSession); err != nil {
			return nil, ctx, fmt.Errorf("%w: failed to prefetch sessions: %w", ErrSignalStorage, err)
		}
	} else {
		sessions, err := device.Sessions.GetManySessions(ctx, addresses)
		if err != nil {
			return nil, ctx, fmt.Errorf("%w: failed to prefetch sessions: %w", ErrSignalStorage, err)
		}
		for addr, rawSess := range sessions {
			if rawSess != nil {
				_ = loadSession(addr, rawSess)
			}
		}
	}

	cache := &sessionCache{Map: exsync.NewMapWithData(wrapped), epoch: device.sessionResetEpoch, owner: device}
	device.openSessionCache(cache)
	return existingSessions, context.WithValue(ctx, contextKeySessionCache, cache), nil
}

// WithoutCachedSessions returns a context that reads and stores sessions
// directly, also when ctx comes from WithCachedSessions. A message that is sent
// right after it was encrypted needs it: its session must be stored first.
func WithoutCachedSessions(ctx context.Context) context.Context {
	if ctx.Value(contextKeySessionCache) == nil {
		return ctx
	}
	return context.WithValue(ctx, contextKeySessionCache, nil)
}

// PutCachedSessions stores every session changed in the cache of ctx. It stores
// none and returns ErrSessionCacheInvalidated if one of them was overtaken.
func (device *Device) PutCachedSessions(ctx context.Context) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		_, err := device.putCachedSessions(ctx, false)
		return err
	})
}

// SaveCachedSessions is PutCachedSessions, but it stores the other sessions when
// some were overtaken by another use, and returns the addresses of those. The
// caller must drop the ciphertexts it made with them and encrypt again.
func (device *Device) SaveCachedSessions(ctx context.Context) (overtaken []string, err error) {
	err = device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		overtaken, err = device.putCachedSessions(ctx, true)
		return err
	})
	return
}

func (device *Device) putCachedSessions(ctx context.Context, partial bool) (overtaken []string, err error) {
	cache := getSessionCache(ctx, device)
	if cache == nil {
		return nil, nil
	}
	dirtySessions := make(map[string][]byte)
	invalid := false
	for addr, item := range cache.Iter() {
		if item.Dirty || item.Overtaken {
			if device.checkCachedSession(ctx, addr) != nil {
				invalid = true
				break
			}
			if item.Overtaken {
				overtaken = append(overtaken, addr)
				continue
			}
			dirtySessions[addr] = item.Record.Serialize()
		}
	}
	if invalid || !partial && len(overtaken) > 0 {
		cache.Clear()
		device.closeSessionCache(cache)
		return nil, ErrSessionCacheInvalidated
	}
	if len(dirtySessions) > 0 {
		if len(device.sessionCaches) > 1 {
			for addr := range dirtySessions {
				device.sessionChanging(ctx, addr)
			}
		}
		err = device.Sessions.PutManySessions(ctx, dirtySessions)
		if err != nil {
			return nil, fmt.Errorf("%w: failed to store cached sessions: %w", ErrSignalStorage, err)
		}
	}
	cache.Clear()
	device.closeSessionCache(cache)
	return overtaken, nil
}
