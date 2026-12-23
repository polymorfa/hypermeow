// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package sqlstore contains an SQL-backed implementation of the interfaces in the store package.
package sqlstore

import (
	"cmp"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/exslices"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/util/keys"
)

// ErrInvalidLength is returned by some database getters if the database returned a byte array with an unexpected length.
// This should be impossible, as the database schema contains CHECK()s for all the relevant columns.
var ErrInvalidLength = errors.New("database returned byte array with illegal length")

// PostgresArrayWrapper is a function to wrap array values before passing them to the sql package.
//
// When using github.com/lib/pq, you should set
//
//	whatsmeow.PostgresArrayWrapper = pq.Array
var PostgresArrayWrapper func(any) interface {
	driver.Valuer
	sql.Scanner
}

func wrapPostgresArray(db *dbutil.Database, value any) (any, bool) {
	if db.Dialect != dbutil.Postgres {
		return nil, false
	}
	if PostgresArrayWrapper != nil {
		return PostgresArrayWrapper(value), true
	}
	if isNativePostgresArrayDriver(db) {
		return value, true
	}
	return nil, false
}

func isNativePostgresArrayDriver(db *dbutil.Database) bool {
	if db.Dialect != dbutil.Postgres {
		return false
	}
	driverType := reflect.TypeOf(db.RawDB.Driver())
	if driverType.Kind() == reflect.Pointer {
		driverType = driverType.Elem()
	}
	return driverType.PkgPath() == "github.com/jackc/pgx/v5/stdlib"
}

type SQLStore struct {
	*Container
	JID string

	preKeyLock sync.Mutex

	contactCache     map[types.JID]*types.ContactInfo
	contactCacheLock sync.Mutex
	// The contacts that may have a deleted username, loaded on first use. Protected by contactCacheLock.
	deletedUsernames map[types.JID]struct{}

	identityCache     map[string]identityCacheEntry
	identityCacheLock sync.RWMutex
	identityDeleteGen uint64

	migratedPNSessionsCache     map[string]struct{}
	emptyPNMigrationCache       map[string]time.Time
	migratingPNSessions         map[string]struct{}
	migratedPNSessionsCacheLock sync.Mutex
}

type identityCacheEntry struct {
	Key     [32]byte
	Present bool
}

const (
	maxContactCacheEntries  = 256
	maxIdentityCacheEntries = 2048
	maxMigratedPNEntries    = 1024
	emptyPNMigrationTTL     = time.Minute
)

func setBoundedCacheEntry[K comparable, V any](cache map[K]V, key K, value V, limit int) {
	if _, exists := cache[key]; !exists && len(cache) >= limit {
		for oldKey := range cache {
			delete(cache, oldKey)
			break
		}
	}
	cache[key] = value
}

func (s *SQLStore) setCachedIdentityLocked(address string, entry identityCacheEntry) {
	if s.identityCache == nil {
		s.identityCache = make(map[string]identityCacheEntry)
	}
	setBoundedCacheEntry(s.identityCache, address, entry, maxIdentityCacheEntries)
}

func (s *SQLStore) setCachedContactLocked(user types.JID, info *types.ContactInfo) {
	if s.contactCache == nil {
		s.contactCache = make(map[types.JID]*types.ContactInfo)
	}
	setBoundedCacheEntry(s.contactCache, user, info, maxContactCacheEntries)
}

// NewSQLStore creates a new SQLStore with the given database container and user JID.
// It contains implementations of all the different stores in the store package.
//
// In general, you should use Container.NewDevice or Container.GetDevice instead of this.
func NewSQLStore(c *Container, jid types.JID) *SQLStore {
	return &SQLStore{
		Container: c,
		JID:       jid.String(),
	}
}

var _ store.AllSessionSpecificStores = (*SQLStore)(nil)
var _ store.ContactUsernameBatchStore = (*SQLStore)(nil)
var _ store.ContactUsernameRemovalStore = (*SQLStore)(nil)

const (
	putIdentityQuery = `
		INSERT INTO whatsmeow_identity_keys (our_jid, their_id, identity) VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, their_id) DO UPDATE SET identity=excluded.identity
	`
	ensureIdentityQuery = `
		INSERT INTO whatsmeow_identity_keys (our_jid, their_id, identity) VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, their_id) DO NOTHING
	`
	deleteAllIdentitiesQuery     = `DELETE FROM whatsmeow_identity_keys WHERE our_jid=$1 AND their_id >= $2 AND their_id < $3`
	deleteIdentityQuery          = `DELETE FROM whatsmeow_identity_keys WHERE our_jid=$1 AND their_id=$2`
	getIdentityQuery             = `SELECT identity FROM whatsmeow_identity_keys WHERE our_jid=$1 AND their_id=$2`
	getManyIdentityQueryPostgres = `SELECT their_id, identity FROM whatsmeow_identity_keys WHERE our_jid=$1 AND their_id = ANY($2)`
	getManyIdentityQueryGeneric  = `SELECT their_id, identity FROM whatsmeow_identity_keys WHERE our_jid=$1 AND their_id IN (%s)`
)

func (s *SQLStore) PutIdentity(ctx context.Context, address string, key [32]byte) error {
	unlock, err := s.lockIdentityCache(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	if cached, ok := s.identityCache[address]; ok && cached.Present && cached.Key == key {
		return nil
	}
	_, err = s.db.Exec(ctx, putIdentityQuery, s.JID, address, key[:])
	if err == nil {
		s.setCachedIdentityLocked(address, identityCacheEntry{Key: key, Present: true})
	}
	return err
}

func (s *SQLStore) DeleteAllIdentities(ctx context.Context, phone string) error {
	unlock, err := s.lockIdentityCache(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	lower, upper := signalAddressRange(phone)
	_, err = s.db.Exec(ctx, deleteAllIdentitiesQuery, s.JID, lower, upper)
	if err == nil {
		s.identityDeleteGen++
		for address := range s.identityCache {
			if strings.HasPrefix(address, phone+":") {
				s.setCachedIdentityLocked(address, identityCacheEntry{})
			}
		}
	}
	return err
}

func (s *SQLStore) DeleteIdentity(ctx context.Context, address string) error {
	unlock, err := s.lockIdentityCache(ctx)
	if err != nil {
		return err
	}
	defer unlock()
	_, err = s.db.Exec(ctx, deleteIdentityQuery, s.JID, address)
	if err == nil {
		s.identityDeleteGen++
		s.setCachedIdentityLocked(address, identityCacheEntry{})
	}
	return err
}

func (s *SQLStore) IsTrustedIdentity(ctx context.Context, address string, key [32]byte) (bool, error) {
	unlock, err := s.lockIdentityCache(ctx)
	if err != nil {
		return false, err
	}
	defer unlock()
	if cached, ok := s.identityCache[address]; ok {
		return !cached.Present || cached.Key == key, nil
	}
	var existingIdentity []byte
	err = s.db.QueryRow(ctx, getIdentityQuery, s.JID, address).Scan(&existingIdentity)
	if errors.Is(err, sql.ErrNoRows) {
		s.setCachedIdentityLocked(address, identityCacheEntry{})
		// Trust if not known, it'll be saved automatically later
		return true, nil
	} else if err != nil {
		return false, err
	} else if len(existingIdentity) != 32 {
		return false, ErrInvalidLength
	}
	existingKey := *(*[32]byte)(existingIdentity)
	s.setCachedIdentityLocked(address, identityCacheEntry{Key: existingKey, Present: true})
	return existingKey == key, nil
}

func (s *SQLStore) EnsureIdentity(ctx context.Context, address string, key [32]byte, deleteGeneration uint64) (bool, error) {
	unlock, err := s.lockIdentityCache(ctx)
	if err != nil {
		return false, err
	}
	defer unlock()
	if deleteGeneration != s.identityDeleteGen {
		return false, nil
	}
	if cached, ok := s.identityCache[address]; ok && cached.Present {
		return cached.Key == key, nil
	}
	if _, err := s.db.Exec(ctx, ensureIdentityQuery, s.JID, address, key[:]); err != nil {
		return false, err
	}
	var existingIdentity []byte
	if err := s.db.QueryRow(ctx, getIdentityQuery, s.JID, address).Scan(&existingIdentity); err != nil {
		return false, err
	}
	if len(existingIdentity) != 32 {
		return false, ErrInvalidLength
	}
	existingKey := *(*[32]byte)(existingIdentity)
	s.setCachedIdentityLocked(address, identityCacheEntry{Key: existingKey, Present: true})
	return existingKey == key, nil
}

type addressIdentityTuple struct {
	Address  string
	Identity []byte
}

var identityScanner = dbutil.ConvertRowFn[addressIdentityTuple](func(row dbutil.Scannable) (out addressIdentityTuple, err error) {
	err = row.Scan(&out.Address, &out.Identity)
	return
})

func (s *SQLStore) queryManyIdentities(ctx context.Context, addresses []string) (dbutil.Rows, error) {
	if wrapped, ok := wrapPostgresArray(s.db, addresses); ok {
		return s.db.Query(ctx, getManyIdentityQueryPostgres, s.JID, wrapped)
	}
	args := make([]any, len(addresses)+1)
	placeholders := make([]string, len(addresses))
	args[0] = s.JID
	for i, address := range addresses {
		args[i+1] = address
		placeholders[i] = fmt.Sprintf("$%d", i+2)
	}
	return s.db.Query(ctx, fmt.Sprintf(getManyIdentityQueryGeneric, strings.Join(placeholders, ",")), args...)
}

func (s *SQLStore) GetManyIdentities(ctx context.Context, addresses []string) (map[string][32]byte, uint64, error) {
	unlock, err := s.lockIdentityCache(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer unlock()
	if len(addresses) == 0 {
		return nil, s.identityDeleteGen, nil
	}
	result := make(map[string][32]byte, len(addresses))
	missing := make([]string, 0, len(addresses))
	seen := make(map[string]struct{}, len(addresses))
	generation := s.identityDeleteGen
	for _, address := range addresses {
		if _, duplicate := seen[address]; duplicate {
			continue
		}
		seen[address] = struct{}{}
		if cached, ok := s.identityCache[address]; ok {
			if cached.Present {
				result[address] = cached.Key
			}
		} else {
			missing = append(missing, address)
		}
	}
	if len(missing) == 0 {
		return result, generation, nil
	}

	rows, err := s.queryManyIdentities(ctx, missing)
	fetched := make(map[string]identityCacheEntry, len(missing))
	for _, address := range missing {
		fetched[address] = identityCacheEntry{}
	}
	err = identityScanner.NewRowIter(rows, err).Iter(func(tuple addressIdentityTuple) (bool, error) {
		if len(tuple.Identity) != 32 {
			return false, ErrInvalidLength
		}
		key := *(*[32]byte)(tuple.Identity)
		fetched[tuple.Address] = identityCacheEntry{Key: key, Present: true}
		result[tuple.Address] = key
		return true, nil
	})
	if err != nil {
		return nil, 0, err
	}
	s.cacheFetchedIdentitiesLocked(result, fetched)
	return result, generation, nil
}

func (s *SQLStore) cacheFetchedIdentities(result map[string][32]byte, fetched map[string]identityCacheEntry) {
	s.identityCacheLock.Lock()
	defer s.identityCacheLock.Unlock()
	s.cacheFetchedIdentitiesLocked(result, fetched)
}

func (s *SQLStore) cacheFetchedIdentitiesLocked(result map[string][32]byte, fetched map[string]identityCacheEntry) {
	for address, entry := range fetched {
		if current, ok := s.identityCache[address]; ok {
			if current.Present {
				result[address] = current.Key
			} else {
				delete(result, address)
			}
			continue
		}
		s.setCachedIdentityLocked(address, entry)
	}
}

const (
	getSessionQuery             = `SELECT session FROM whatsmeow_sessions WHERE our_jid=$1 AND their_id=$2`
	hasSessionQuery             = `SELECT true FROM whatsmeow_sessions WHERE our_jid=$1 AND their_id=$2`
	getManySessionQueryPostgres = `SELECT their_id, session FROM whatsmeow_sessions WHERE our_jid=$1 AND their_id = ANY($2)`
	getManySessionQueryGeneric  = `SELECT their_id, session FROM whatsmeow_sessions WHERE our_jid=$1 AND their_id IN (%s)`
	putSessionQuery             = `
		INSERT INTO whatsmeow_sessions (our_jid, their_id, session) VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, their_id) DO UPDATE SET session=excluded.session
	`
	putManySessionsPrefix   = `INSERT INTO whatsmeow_sessions (our_jid, their_id, session) VALUES `
	putManySessionsSuffix   = ` ON CONFLICT (our_jid, their_id) DO UPDATE SET session=excluded.session`
	putManySessionsPostgres = `
		INSERT INTO whatsmeow_sessions (our_jid, their_id, session)
		SELECT $1, batch.their_id, batch.session
		FROM UNNEST($2::text[], $3::bytea[]) AS batch(their_id, session)
		ON CONFLICT (our_jid, their_id) DO UPDATE SET session=excluded.session
	`
	deleteAllSessionsQuery = `DELETE FROM whatsmeow_sessions WHERE our_jid=$1 AND their_id >= $2 AND their_id < $3`
	deleteSessionQuery     = `DELETE FROM whatsmeow_sessions WHERE our_jid=$1 AND their_id=$2`

	migratePNToLIDSessionsQuery = `
		INSERT INTO whatsmeow_sessions (our_jid, their_id, session)
		SELECT our_jid, replace(their_id, $2, $3), session
		FROM whatsmeow_sessions
		WHERE our_jid=$1 AND their_id >= $4 AND their_id < $5
		ON CONFLICT (our_jid, their_id) DO UPDATE SET session=excluded.session
	`
	deleteAllIdentityKeysQuery      = `DELETE FROM whatsmeow_identity_keys WHERE our_jid=$1 AND their_id >= $2 AND their_id < $3`
	migratePNToLIDIdentityKeysQuery = `
		INSERT INTO whatsmeow_identity_keys (our_jid, their_id, identity)
		SELECT our_jid, replace(their_id, $2, $3), identity
		FROM whatsmeow_identity_keys
		WHERE our_jid=$1 AND their_id >= $4 AND their_id < $5
		ON CONFLICT (our_jid, their_id) DO UPDATE SET identity=excluded.identity
	`
	deleteAllSenderKeysQuery      = `DELETE FROM whatsmeow_sender_keys WHERE our_jid=$1 AND sender_id >= $2 AND sender_id < $3`
	migratePNToLIDSenderKeysQuery = `
		INSERT INTO whatsmeow_sender_keys (our_jid, chat_id, sender_id, sender_key)
		SELECT our_jid, chat_id, replace(sender_id, $2, $3), sender_key
		FROM whatsmeow_sender_keys
		WHERE our_jid=$1 AND sender_id >= $4 AND sender_id < $5
		ON CONFLICT (our_jid, chat_id, sender_id) DO UPDATE SET sender_key=excluded.sender_key
	`
	hasPNRowsToMigrateQuery = `
		SELECT EXISTS(SELECT 1 FROM whatsmeow_sessions WHERE our_jid=$1 AND their_id >= $2 AND their_id < $3)
			OR EXISTS(SELECT 1 FROM whatsmeow_identity_keys WHERE our_jid=$1 AND their_id >= $2 AND their_id < $3)
			OR EXISTS(SELECT 1 FROM whatsmeow_sender_keys WHERE our_jid=$1 AND sender_id >= $2 AND sender_id < $3)
	`
)

func (s *SQLStore) GetSession(ctx context.Context, address string) (session []byte, err error) {
	err = s.db.QueryRow(ctx, getSessionQuery, s.JID, address).Scan(&session)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

func (s *SQLStore) IterateSession(ctx context.Context, address string, callback func([]byte) error) (bool, error) {
	rows, err := s.db.Query(ctx, getSessionQuery, s.JID, address)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return false, rows.Err()
	}
	var session sql.RawBytes
	if err = rows.Scan(&session); err != nil {
		return false, err
	}
	if err = callback(session); err != nil {
		return false, err
	}
	return true, rows.Err()
}

func (s *SQLStore) HasSession(ctx context.Context, address string) (has bool, err error) {
	err = s.db.QueryRow(ctx, hasSessionQuery, s.JID, address).Scan(&has)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

type addressSessionTuple struct {
	Address string
	Session []byte
}

var sessionScanner = dbutil.ConvertRowFn[addressSessionTuple](func(row dbutil.Scannable) (out addressSessionTuple, err error) {
	err = row.Scan(&out.Address, &out.Session)
	return
})

func (s *SQLStore) queryManySessions(ctx context.Context, addresses []string) (dbutil.Rows, error) {
	if wrapped, ok := wrapPostgresArray(s.db, addresses); ok {
		return s.db.Query(ctx, getManySessionQueryPostgres, s.JID, wrapped)
	}
	args := make([]any, len(addresses)+1)
	placeholders := make([]string, len(addresses))
	args[0] = s.JID
	for i, addr := range addresses {
		args[i+1] = addr
		placeholders[i] = fmt.Sprintf("$%d", i+2)
	}
	return s.db.Query(ctx, fmt.Sprintf(getManySessionQueryGeneric, strings.Join(placeholders, ",")), args...)
}

func (s *SQLStore) GetManySessions(ctx context.Context, addresses []string) (map[string][]byte, error) {
	if len(addresses) == 0 {
		return nil, nil
	}

	rows, err := s.queryManySessions(ctx, addresses)
	result := make(map[string][]byte, len(addresses))
	for _, addr := range addresses {
		result[addr] = nil
	}
	err = sessionScanner.NewRowIter(rows, err).Iter(func(tuple addressSessionTuple) (bool, error) {
		result[tuple.Address] = tuple.Session
		return true, nil
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

type rawAddressSessionTuple struct {
	Address string
	Session sql.RawBytes
}

var rawSessionScanner = dbutil.ConvertRowFn[rawAddressSessionTuple](func(row dbutil.Scannable) (out rawAddressSessionTuple, err error) {
	err = row.Scan(&out.Address, &out.Session)
	return
})

func (s *SQLStore) IterateSessions(ctx context.Context, addresses []string, callback func(string, []byte) error) error {
	if len(addresses) == 0 {
		return nil
	}
	rows, err := s.queryManySessions(ctx, addresses)
	return rawSessionScanner.NewRowIter(rows, err).Iter(func(tuple rawAddressSessionTuple) (bool, error) {
		return true, callback(tuple.Address, tuple.Session)
	})
}

func (s *SQLStore) PutManySessions(ctx context.Context, sessions map[string][]byte) error {
	if len(sessions) == 0 {
		return nil
	}
	addresses := make([]string, 0, len(sessions))
	for address := range sessions {
		addresses = append(addresses, address)
	}
	slices.Sort(addresses)
	if len(addresses) == 1 {
		return s.PutSession(ctx, addresses[0], sessions[addresses[0]])
	}
	if isNativePostgresArrayDriver(s.db) {
		serialized := make([][]byte, len(addresses))
		for i, address := range addresses {
			serialized[i] = sessions[address]
		}
		_, err := s.db.Exec(ctx, putManySessionsPostgres, s.JID, addresses, serialized)
		return err
	}
	if len(addresses) <= 1000 {
		return s.putManySessionsChunk(ctx, addresses, sessions)
	}
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for start := 0; start < len(addresses); start += 1000 {
			end := min(start+1000, len(addresses))
			if err := s.putManySessionsChunk(ctx, addresses[start:end], sessions); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *SQLStore) putManySessionsChunk(ctx context.Context, addresses []string, sessions map[string][]byte) error {
	args := make([]any, 1, 1+len(addresses)*2)
	args[0] = s.JID
	for _, address := range addresses {
		args = append(args, address, sessions[address])
	}
	query := buildSharedMassInsertQuery(putManySessionsPrefix, putManySessionsSuffix, len(addresses), 2)
	_, err := s.db.Exec(ctx, query, args...)
	return err
}

func buildSharedMassInsertQuery(prefix, suffix string, rows, valuesPerRow int) string {
	var query strings.Builder
	query.Grow(len(prefix) + len(suffix) + rows*(valuesPerRow*6+6))
	query.WriteString(prefix)
	placeholder := 2
	for row := range rows {
		if row > 0 {
			query.WriteByte(',')
		}
		query.WriteString("($1")
		for range valuesPerRow {
			fmt.Fprintf(&query, ",$%d", placeholder)
			placeholder++
		}
		query.WriteByte(')')
	}
	query.WriteString(suffix)
	return query.String()
}

func (s *SQLStore) PutSession(ctx context.Context, address string, session []byte) error {
	_, err := s.db.Exec(ctx, putSessionQuery, s.JID, address, session)
	return err
}

func (s *SQLStore) DeleteAllSessions(ctx context.Context, phone string) error {
	return s.deleteAllSessions(ctx, phone)
}

func (s *SQLStore) deleteAllSessions(ctx context.Context, phone string) error {
	lower, upper := signalAddressRange(phone)
	_, err := s.db.Exec(ctx, deleteAllSessionsQuery, s.JID, lower, upper)
	return err
}

func signalAddressRange(user string) (string, string) {
	return user + ":", user + ";"
}

func (s *SQLStore) deleteAllSenderKeys(ctx context.Context, phone string) error {
	_, err := s.db.Exec(ctx, deleteAllSenderKeysQuery, s.JID, phone+":", phone+";")
	return err
}

func (s *SQLStore) deleteAllIdentityKeys(ctx context.Context, phone string) error {
	_, err := s.db.Exec(ctx, deleteAllIdentityKeysQuery, s.JID, phone+":", phone+";")
	return err
}

func (s *SQLStore) DeleteSession(ctx context.Context, address string) error {
	_, err := s.db.Exec(ctx, deleteSessionQuery, s.JID, address)
	return err
}

func (s *SQLStore) MigratePNToLID(ctx context.Context, pn, lid types.JID) error {
	// Migration also owns its commit boundary and completion cache. It cannot
	// report completion from a nested callback before the outer commit occurs.
	if s.SessionTransactionActive(ctx) {
		return ErrUnmanagedIdentityTransaction
	}
	pnSignal := pn.SignalAddressUser()
	s.migratedPNSessionsCacheLock.Lock()
	_, migrated := s.migratedPNSessionsCache[pnSignal]
	_, migrating := s.migratingPNSessions[pnSignal]
	emptyUntil, empty := s.emptyPNMigrationCache[pnSignal]
	if empty && !time.Now().Before(emptyUntil) {
		delete(s.emptyPNMigrationCache, pnSignal)
		empty = false
	}
	if !migrated && !migrating && !empty {
		if s.migratingPNSessions == nil {
			s.migratingPNSessions = make(map[string]struct{})
		}
		s.migratingPNSessions[pnSignal] = struct{}{}
	}
	s.migratedPNSessionsCacheLock.Unlock()
	if migrated || migrating || empty {
		return nil
	}
	s.identityCacheLock.Lock()
	defer s.identityCacheLock.Unlock()
	defer func() { s.identityCache = nil; s.identityDeleteGen++ }()
	var hasPNRows bool
	var err error
	lower, upper := signalAddressRange(pnSignal)
	err = s.db.QueryRow(ctx, hasPNRowsToMigrateQuery, s.JID, lower, upper).Scan(&hasPNRows)
	if err != nil {
		s.log.Warnf("Failed to check for PN rows to migrate from %s: %v", pnSignal, err)
	} else if !hasPNRows {
		s.finishEmptyPNMigration(pnSignal)
		return nil
	}
	var sessionsUpdated, identityKeysUpdated, senderKeysUpdated int64
	lidSignal := lid.SignalAddressUser()
	err = s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		res, err := s.db.Exec(ctx, migratePNToLIDSessionsQuery, s.JID, pnSignal, lidSignal, lower, upper)
		if err != nil {
			return fmt.Errorf("failed to migrate sessions: %w", err)
		}
		sessionsUpdated, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("failed to get rows affected for sessions: %w", err)
		}
		err = s.deleteAllSessions(ctx, pnSignal)
		if err != nil {
			return fmt.Errorf("failed to delete extra sessions: %w", err)
		}

		res, err = s.db.Exec(ctx, migratePNToLIDIdentityKeysQuery, s.JID, pnSignal, lidSignal, lower, upper)
		if err != nil {
			return fmt.Errorf("failed to migrate identity keys: %w", err)
		}
		identityKeysUpdated, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("failed to get rows affected for identity keys: %w", err)
		}
		err = s.deleteAllIdentityKeys(ctx, pnSignal)
		if err != nil {
			return fmt.Errorf("failed to delete extra identity keys: %w", err)
		}

		res, err = s.db.Exec(ctx, migratePNToLIDSenderKeysQuery, s.JID, pnSignal, lidSignal, lower, upper)
		if err != nil {
			return fmt.Errorf("failed to migrate sender keys: %w", err)
		}
		senderKeysUpdated, err = res.RowsAffected()
		if err != nil {
			return fmt.Errorf("failed to get rows affected for sender keys: %w", err)
		}
		err = s.deleteAllSenderKeys(ctx, pnSignal)
		if err != nil {
			return fmt.Errorf("failed to delete extra sender keys: %w", err)
		}
		return nil
	})
	s.finishPNMigration(pnSignal, err == nil)
	if err != nil {
		return err
	}
	if sessionsUpdated > 0 || senderKeysUpdated > 0 || identityKeysUpdated > 0 {
		s.log.Infof("Migrated %d sessions, %d identity keys and %d sender keys from %s to %s", sessionsUpdated, identityKeysUpdated, senderKeysUpdated, pnSignal, lidSignal)
	} else {
		s.log.Debugf("No sessions or sender keys found to migrate from %s to %s", pnSignal, lidSignal)
	}
	return nil
}

func (s *SQLStore) finishPNMigration(pnSignal string, markMigrated bool) {
	s.migratedPNSessionsCacheLock.Lock()
	defer s.migratedPNSessionsCacheLock.Unlock()
	delete(s.migratingPNSessions, pnSignal)
	delete(s.emptyPNMigrationCache, pnSignal)
	if markMigrated {
		if s.migratedPNSessionsCache == nil {
			s.migratedPNSessionsCache = make(map[string]struct{})
		}
		setBoundedCacheEntry(s.migratedPNSessionsCache, pnSignal, struct{}{}, maxMigratedPNEntries)
	}
}

func (s *SQLStore) finishEmptyPNMigration(pnSignal string) {
	s.migratedPNSessionsCacheLock.Lock()
	defer s.migratedPNSessionsCacheLock.Unlock()
	delete(s.migratingPNSessions, pnSignal)
	if s.emptyPNMigrationCache == nil {
		s.emptyPNMigrationCache = make(map[string]time.Time)
	}
	setBoundedCacheEntry(s.emptyPNMigrationCache, pnSignal, time.Now().Add(emptyPNMigrationTTL), maxMigratedPNEntries)
}

const (
	getLastPreKeyIDQuery        = `SELECT MAX(key_id) FROM whatsmeow_pre_keys WHERE jid=$1`
	insertPreKeyQuery           = `INSERT INTO whatsmeow_pre_keys (jid, key_id, key, uploaded) VALUES ($1, $2, $3, $4)`
	getUnuploadedPreKeysQuery   = `SELECT key_id, key FROM whatsmeow_pre_keys WHERE jid=$1 AND uploaded=false ORDER BY key_id LIMIT $2`
	getPreKeyQuery              = `SELECT key_id, key FROM whatsmeow_pre_keys WHERE jid=$1 AND key_id=$2`
	deletePreKeyQuery           = `DELETE FROM whatsmeow_pre_keys WHERE jid=$1 AND key_id=$2`
	markPreKeysAsUploadedQuery  = `UPDATE whatsmeow_pre_keys SET uploaded=true WHERE jid=$1 AND key_id<=$2`
	getUploadedPreKeyCountQuery = `SELECT COUNT(*) FROM whatsmeow_pre_keys WHERE jid=$1 AND uploaded=true`
)

func (s *SQLStore) genOnePreKey(ctx context.Context, id uint32, markUploaded bool) (*keys.PreKey, error) {
	key := keys.NewPreKey(id)
	_, err := s.db.Exec(ctx, insertPreKeyQuery, s.JID, key.KeyID, key.Priv[:], markUploaded)
	return key, err
}

func (s *SQLStore) getNextPreKeyID(ctx context.Context) (uint32, error) {
	var lastKeyID sql.NullInt32
	err := s.db.QueryRow(ctx, getLastPreKeyIDQuery, s.JID).Scan(&lastKeyID)
	if err != nil {
		return 0, fmt.Errorf("failed to query next prekey ID: %w", err)
	}
	return uint32(lastKeyID.Int32) + 1, nil
}

func (s *SQLStore) GenOnePreKey(ctx context.Context) (*keys.PreKey, error) {
	s.preKeyLock.Lock()
	defer s.preKeyLock.Unlock()
	nextKeyID, err := s.getNextPreKeyID(ctx)
	if err != nil {
		return nil, err
	}
	return s.genOnePreKey(ctx, nextKeyID, true)
}

func (s *SQLStore) GetOrGenPreKeys(ctx context.Context, count uint32) ([]*keys.PreKey, error) {
	s.preKeyLock.Lock()
	defer s.preKeyLock.Unlock()

	newKeys, err := scanPreKey.NewRowIter(s.db.Query(ctx, getUnuploadedPreKeysQuery, s.JID, count)).AsList()
	if err != nil {
		return nil, fmt.Errorf("failed to query existing prekeys: %w", err)
	}

	alreadyGeneratedCount := uint32(len(newKeys))
	if count > alreadyGeneratedCount {
		var nextKeyID uint32
		nextKeyID, err = s.getNextPreKeyID(ctx)
		if err != nil {
			return nil, err
		}
		newKeys = slices.Grow(newKeys, int(count)-len(newKeys))[:count]
		for i := alreadyGeneratedCount; i < count; i++ {
			newKeys[i], err = s.genOnePreKey(ctx, nextKeyID, false)
			if err != nil {
				return nil, fmt.Errorf("failed to generate prekey: %w", err)
			}
			nextKeyID++
		}
	}

	return newKeys, nil
}

var scanPreKey = dbutil.ConvertRowFn[*keys.PreKey](func(row dbutil.Scannable) (*keys.PreKey, error) {
	var priv []byte
	var id uint32
	err := row.Scan(&id, &priv)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else if len(priv) != 32 {
		return nil, ErrInvalidLength
	}
	return &keys.PreKey{
		KeyPair: *keys.NewKeyPairFromPrivateKey(*(*[32]byte)(priv)),
		KeyID:   id,
	}, nil
})

func (s *SQLStore) GetPreKey(ctx context.Context, id uint32) (*keys.PreKey, error) {
	return scanPreKey(s.db.QueryRow(ctx, getPreKeyQuery, s.JID, id))
}

func (s *SQLStore) RemovePreKey(ctx context.Context, id uint32) error {
	_, err := s.db.Exec(ctx, deletePreKeyQuery, s.JID, id)
	return err
}

func (s *SQLStore) MarkPreKeysAsUploaded(ctx context.Context, upToID uint32) error {
	_, err := s.db.Exec(ctx, markPreKeysAsUploadedQuery, s.JID, upToID)
	return err
}

func (s *SQLStore) UploadedPreKeyCount(ctx context.Context) (count int, err error) {
	err = s.db.QueryRow(ctx, getUploadedPreKeyCountQuery, s.JID).Scan(&count)
	return
}

const (
	getSenderKeyQuery = `SELECT sender_key FROM whatsmeow_sender_keys WHERE our_jid=$1 AND chat_id=$2 AND sender_id=$3`
	putSenderKeyQuery = `
		INSERT INTO whatsmeow_sender_keys (our_jid, chat_id, sender_id, sender_key) VALUES ($1, $2, $3, $4)
		ON CONFLICT (our_jid, chat_id, sender_id) DO UPDATE SET sender_key=excluded.sender_key
	`
)

func (s *SQLStore) PutSenderKey(ctx context.Context, group, user string, session []byte) error {
	_, err := s.db.Exec(ctx, putSenderKeyQuery, s.JID, group, user, session)
	return err
}

func (s *SQLStore) GetSenderKey(ctx context.Context, group, user string) (key []byte, err error) {
	err = s.db.QueryRow(ctx, getSenderKeyQuery, s.JID, group, user).Scan(&key)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

const (
	putAppStateSyncKeyQuery = `
		INSERT INTO whatsmeow_app_state_sync_keys (jid, key_id, key_data, timestamp, fingerprint) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (jid, key_id) DO UPDATE
			SET key_data=excluded.key_data, timestamp=excluded.timestamp, fingerprint=excluded.fingerprint
			WHERE excluded.timestamp > whatsmeow_app_state_sync_keys.timestamp
	`
	getAllAppStateSyncKeysQuery     = `SELECT key_data, timestamp, fingerprint FROM whatsmeow_app_state_sync_keys WHERE jid=$1 ORDER BY timestamp DESC`
	getAppStateSyncKeyQuery         = `SELECT key_data, timestamp, fingerprint FROM whatsmeow_app_state_sync_keys WHERE jid=$1 AND key_id=$2`
	getLatestAppStateSyncKeyIDQuery = `SELECT key_id FROM whatsmeow_app_state_sync_keys WHERE jid=$1 ORDER BY timestamp DESC LIMIT 1`
)

func (s *SQLStore) PutAppStateSyncKey(ctx context.Context, id []byte, key store.AppStateSyncKey) error {
	_, err := s.db.Exec(ctx, putAppStateSyncKeyQuery, s.JID, id, key.Data, key.Timestamp, key.Fingerprint)
	return err
}

var convertAppStateSyncKeyRow = dbutil.ConvertRowFn[*store.AppStateSyncKey](func(rows dbutil.Scannable) (*store.AppStateSyncKey, error) {
	var item store.AppStateSyncKey
	err := rows.Scan(&item.Data, &item.Timestamp, &item.Fingerprint)
	if err != nil {
		return nil, err
	}
	return &item, nil
})

func (s *SQLStore) GetAllAppStateSyncKeys(ctx context.Context) ([]*store.AppStateSyncKey, error) {
	return convertAppStateSyncKeyRow.NewRowIter(s.db.Query(ctx, getAllAppStateSyncKeysQuery, s.JID)).AsList()
}

func (s *SQLStore) GetAppStateSyncKey(ctx context.Context, id []byte) (*store.AppStateSyncKey, error) {
	key, err := convertAppStateSyncKeyRow(s.db.QueryRow(ctx, getAppStateSyncKeyQuery, s.JID, id))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return key, err
}

func (s *SQLStore) GetLatestAppStateSyncKeyID(ctx context.Context) ([]byte, error) {
	var keyID []byte
	err := s.db.QueryRow(ctx, getLatestAppStateSyncKeyIDQuery, s.JID).Scan(&keyID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return keyID, err
}

const (
	putAppStateVersionQuery = `
		INSERT INTO whatsmeow_app_state_version (jid, name, version, hash) VALUES ($1, $2, $3, $4)
		ON CONFLICT (jid, name) DO UPDATE SET version=excluded.version, hash=excluded.hash
	`
	getAppStateVersionQuery                 = `SELECT version, hash FROM whatsmeow_app_state_version WHERE jid=$1 AND name=$2`
	deleteAppStateVersionQuery              = `DELETE FROM whatsmeow_app_state_version WHERE jid=$1 AND name=$2`
	putAppStateMutationMACsQuery            = `INSERT INTO whatsmeow_app_state_mutation_macs (jid, name, version, index_mac, value_mac) VALUES `
	deleteAppStateMutationMACsQueryPostgres = `DELETE FROM whatsmeow_app_state_mutation_macs WHERE jid=$1 AND name=$2 AND index_mac=ANY($3::bytea[])`
	deleteAppStateMutationMACsQueryGeneric  = `DELETE FROM whatsmeow_app_state_mutation_macs WHERE jid=$1 AND name=$2 AND index_mac IN `
	getAppStateMutationMACQuery             = `SELECT value_mac FROM whatsmeow_app_state_mutation_macs WHERE jid=$1 AND name=$2 AND index_mac=$3 ORDER BY version DESC LIMIT 1`
)

func (s *SQLStore) PutAppStateVersion(ctx context.Context, name string, version uint64, hash [128]byte) error {
	_, err := s.db.Exec(ctx, putAppStateVersionQuery, s.JID, name, version, hash[:])
	return err
}

func (s *SQLStore) GetAppStateVersion(ctx context.Context, name string) (version uint64, hash [128]byte, err error) {
	var uncheckedHash []byte
	err = s.db.QueryRow(ctx, getAppStateVersionQuery, s.JID, name).Scan(&version, &uncheckedHash)
	if errors.Is(err, sql.ErrNoRows) {
		// version will be 0 and hash will be an empty array, which is the correct initial state
		err = nil
	} else if err != nil {
		// There's an error, just return it
	} else if len(uncheckedHash) != 128 {
		// This shouldn't happen
		err = ErrInvalidLength
	} else if version == 0 {
		err = fmt.Errorf("invalid saved app state version 0 for name %s (hash %x)", name, uncheckedHash)
	} else {
		// No errors, convert hash slice to array
		hash = *(*[128]byte)(uncheckedHash)
	}
	return
}

func (s *SQLStore) DeleteAppStateVersion(ctx context.Context, name string) error {
	_, err := s.db.Exec(ctx, deleteAppStateVersionQuery, s.JID, name)
	return err
}

func (s *SQLStore) putAppStateMutationMACs(ctx context.Context, name string, version uint64, mutations []store.AppStateMutationMAC) error {
	values := make([]any, 3+len(mutations)*2)
	queryParts := make([]string, len(mutations))
	values[0] = s.JID
	values[1] = name
	values[2] = version
	placeholderSyntax := "($1, $2, $3, $%d, $%d)"
	if s.db.Dialect == dbutil.SQLite {
		placeholderSyntax = "(?1, ?2, ?3, ?%d, ?%d)"
	}
	for i, mutation := range mutations {
		baseIndex := 3 + i*2
		values[baseIndex] = mutation.IndexMAC
		values[baseIndex+1] = mutation.ValueMAC
		queryParts[i] = fmt.Sprintf(placeholderSyntax, baseIndex+1, baseIndex+2)
	}
	_, err := s.db.Exec(ctx, putAppStateMutationMACsQuery+strings.Join(queryParts, ","), values...)
	return err
}

const mutationBatchSize = 400

func (s *SQLStore) PutAppStateMutationMACs(ctx context.Context, name string, version uint64, mutations []store.AppStateMutationMAC) error {
	if len(mutations) == 0 {
		return nil
	}
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for slice := range slices.Chunk(mutations, mutationBatchSize) {
			err := s.putAppStateMutationMACs(ctx, name, version, slice)
			if err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *SQLStore) DeleteAppStateMutationMACs(ctx context.Context, name string, indexMACs [][]byte) (err error) {
	if len(indexMACs) == 0 {
		return
	}
	if wrapped, ok := wrapPostgresArray(s.db, indexMACs); ok {
		_, err = s.db.Exec(ctx, deleteAppStateMutationMACsQueryPostgres, s.JID, name, wrapped)
	} else {
		args := make([]any, 2+len(indexMACs))
		args[0] = s.JID
		args[1] = name
		queryParts := make([]string, len(indexMACs))
		for i, item := range indexMACs {
			args[2+i] = item
			queryParts[i] = fmt.Sprintf("$%d", i+3)
		}
		_, err = s.db.Exec(ctx, deleteAppStateMutationMACsQueryGeneric+"("+strings.Join(queryParts, ",")+")", args...)
	}
	return
}

func (s *SQLStore) GetAppStateMutationMAC(ctx context.Context, name string, indexMAC []byte) (valueMAC []byte, err error) {
	err = s.db.QueryRow(ctx, getAppStateMutationMACQuery, s.JID, name, indexMAC).Scan(&valueMAC)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

const (
	putContactNameQuery = `
		INSERT INTO whatsmeow_contacts (our_jid, their_jid, first_name, full_name) VALUES ($1, $2, $3, $4)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET first_name=excluded.first_name, full_name=excluded.full_name
	`
	putContactNamesQuery = `
		INSERT INTO whatsmeow_contacts (our_jid, their_jid, first_name, full_name, username) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET first_name=excluded.first_name, full_name=excluded.full_name, username=excluded.username,
			deleted_username=CASE WHEN excluded.username<>'' THEN NULL ELSE whatsmeow_contacts.deleted_username END
	`
	putContactNamesWithoutUsernameQuery = `
		INSERT INTO whatsmeow_contacts (our_jid, their_jid, first_name, full_name) VALUES ($1, $2, $3, $4)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET first_name=excluded.first_name, full_name=excluded.full_name
	`
	putContactUsernameQuery = `
		INSERT INTO whatsmeow_contacts (our_jid, their_jid, username) VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET username=excluded.username,
			deleted_username=CASE WHEN excluded.username<>'' THEN NULL ELSE whatsmeow_contacts.deleted_username END
	`
	removeContactUsernameQuery = `
		UPDATE whatsmeow_contacts SET username=NULL, deleted_username=$3 WHERE our_jid=$1 AND their_jid=$2
	`
	getDeletedUsernamesQuery = `
		SELECT their_jid FROM whatsmeow_contacts WHERE our_jid=$1 AND deleted_username IS NOT NULL
	`
	putRedactedPhoneQuery = `
		INSERT INTO whatsmeow_contacts (our_jid, their_jid, redacted_phone)
		VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET redacted_phone=excluded.redacted_phone
	`
	putPushNameQuery = `
		INSERT INTO whatsmeow_contacts (our_jid, their_jid, push_name) VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET push_name=excluded.push_name
	`
	putBusinessNameQuery = `
		INSERT INTO whatsmeow_contacts (our_jid, their_jid, business_name) VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET business_name=excluded.business_name
	`
	getContactQuery = `
		SELECT first_name, full_name, push_name, business_name, redacted_phone, username, deleted_username FROM whatsmeow_contacts WHERE our_jid=$1 AND their_jid=$2
	`
	getContactUsernamesQuery = `
		SELECT their_jid, username FROM whatsmeow_contacts WHERE our_jid=$1 AND username IS NOT NULL AND their_jid IN (%s)
	`
	getAllContactsQuery = `
		SELECT their_jid, first_name, full_name, push_name, business_name, redacted_phone, username, deleted_username FROM whatsmeow_contacts WHERE our_jid=$1
	`
)

var putContactNamesMassInsertBuilder = dbutil.NewMassInsertBuilder[store.ContactEntry, [1]any](
	putContactNamesQuery, "($1, $%d, $%d, $%d, $%d)",
)

type contactNameEntryWithoutUsername store.ContactEntry

func (entry contactNameEntryWithoutUsername) GetMassInsertValues() [3]any {
	return [...]any{entry.JID.String(), entry.FirstName, entry.FullName}
}

var putContactNamesWithoutUsernameMassInsertBuilder = dbutil.NewMassInsertBuilder[contactNameEntryWithoutUsername, [1]any](
	putContactNamesWithoutUsernameQuery, "($1, $%d, $%d, $%d)",
)

func splitContactNameEntries(contacts []store.ContactEntry) ([]store.ContactEntry, []contactNameEntryWithoutUsername) {
	withUsername := make([]store.ContactEntry, 0, len(contacts))
	withoutUsername := make([]contactNameEntryWithoutUsername, 0, len(contacts))
	for _, contact := range contacts {
		if contact.UsernameSet || contact.Username != "" {
			withUsername = append(withUsername, contact)
		} else {
			withoutUsername = append(withoutUsername, contactNameEntryWithoutUsername(contact))
		}
	}
	return withUsername, withoutUsername
}

var putContactUsernamesMassInsertBuilder = dbutil.NewMassInsertBuilder[store.ContactUsernameEntry, [1]any](
	putContactUsernameQuery, "($1, $%d, $%d)",
)

var putRedactedPhonesMassInsertBuilder = dbutil.NewMassInsertBuilder[store.RedactedPhoneEntry, [1]any](
	putRedactedPhoneQuery, "($1, $%d, $%d)",
)

func (s *SQLStore) PutPushName(ctx context.Context, user types.JID, pushName string) (bool, string, error) {
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()

	cached, err := s.getContact(ctx, user)
	if err != nil {
		return false, "", err
	}
	if cached.PushName != pushName {
		_, err = s.db.Exec(ctx, putPushNameQuery, s.JID, user, pushName)
		if err != nil {
			return false, "", err
		}
		previousName := cached.PushName
		cached.PushName = pushName
		cached.Found = true
		return true, previousName, nil
	}
	return false, "", nil
}

func (s *SQLStore) PutBusinessName(ctx context.Context, user types.JID, businessName string) (bool, string, error) {
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()

	cached, err := s.getContact(ctx, user)
	if err != nil {
		return false, "", err
	}
	if cached.BusinessName != businessName {
		_, err = s.db.Exec(ctx, putBusinessNameQuery, s.JID, user, businessName)
		if err != nil {
			return false, "", err
		}
		previousName := cached.BusinessName
		cached.BusinessName = businessName
		cached.Found = true
		return true, previousName, nil
	}
	return false, "", nil
}

func (s *SQLStore) PutContactName(ctx context.Context, user types.JID, firstName, fullName string) error {
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()

	cached, err := s.getContact(ctx, user)
	if err != nil {
		return err
	}
	if cached.FirstName != firstName || cached.FullName != fullName {
		_, err = s.db.Exec(ctx, putContactNameQuery, s.JID, user, firstName, fullName)
		if err != nil {
			return err
		}
		cached.FirstName = firstName
		cached.FullName = fullName
		cached.Found = true
	}
	return nil
}

func (s *SQLStore) PutContactUsername(ctx context.Context, user types.JID, username string) error {
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()

	cached, err := s.getContact(ctx, user)
	if err != nil {
		return err
	}
	if cached.Username != username {
		if _, err = s.db.Exec(ctx, putContactUsernameQuery, s.JID, user, username); err != nil {
			return err
		}
		cached.Username = username
		if username != "" {
			cached.DeletedUsername = ""
		}
		cached.Found = true
	}
	return nil
}

func (s *SQLStore) RemoveContactUsername(ctx context.Context, user types.JID, keep bool) (string, error) {
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()

	cached, err := s.getContact(ctx, user)
	if err != nil {
		return "", err
	}
	var deletedUsername string
	if keep {
		deletedUsername = cmp.Or(cached.Username, cached.DeletedUsername)
	}
	if cached.Username == "" && cached.DeletedUsername == deletedUsername {
		return "", nil
	}
	if deletedUsername != "" {
		// Added before the write, because extra entries are harmless but missing ones aren't.
		if err = s.loadDeletedUsernamesLocked(ctx); err != nil {
			return "", err
		}
		s.deletedUsernames[user] = struct{}{}
	}
	_, err = s.db.Exec(ctx, removeContactUsernameQuery, s.JID, user, sql.NullString{String: deletedUsername, Valid: deletedUsername != ""})
	if err != nil {
		return "", err
	}
	removed := cached.Username
	cached.Username = ""
	cached.DeletedUsername = deletedUsername
	return removed, nil
}

func (s *SQLStore) loadDeletedUsernamesLocked(ctx context.Context) error {
	if s.deletedUsernames != nil {
		return nil
	}
	users, err := dbutil.ConvertRowFn[types.JID](dbutil.ScanSingleColumn[types.JID]).
		NewRowIter(s.db.Query(ctx, getDeletedUsernamesQuery, s.JID)).AsList()
	if err != nil {
		return err
	}
	s.deletedUsernames = make(map[types.JID]struct{}, len(users))
	for _, user := range users {
		s.deletedUsernames[user] = struct{}{}
	}
	return nil
}

func (s *SQLStore) ClearDeletedUsernames(ctx context.Context, users []types.JID) error {
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()
	if err := s.loadDeletedUsernamesLocked(ctx); err != nil {
		return err
	}
	for _, user := range users {
		if _, ok := s.deletedUsernames[user]; !ok {
			continue
		}
		cached, err := s.getContact(ctx, user)
		if err != nil {
			return err
		}
		if cached.DeletedUsername != "" {
			if _, err = s.db.Exec(ctx, removeContactUsernameQuery, s.JID, user, nil); err != nil {
				return err
			}
			cached.DeletedUsername = ""
		}
		delete(s.deletedUsernames, user)
	}
	return nil
}

func (s *SQLStore) PutManyContactUsernames(ctx context.Context, entries []store.ContactUsernameEntry) error {
	if len(entries) == 0 {
		return nil
	}
	entries = deduplicateContactUsernamesLastWriteWins(entries)
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()
	entries, err := s.filterUnchangedUsernamesLocked(ctx, entries)
	if err != nil {
		return err
	} else if len(entries) == 0 {
		return nil
	}
	if err := s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for batch := range slices.Chunk(entries, contactBatchSize) {
			query, vars := putContactUsernamesMassInsertBuilder.Build([1]any{s.JID}, batch)
			if _, err := s.db.Exec(ctx, query, vars...); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	for _, entry := range entries {
		if cached, ok := s.contactCache[entry.JID]; ok {
			cached.Username = entry.Username
			if entry.Username != "" {
				cached.DeletedUsername = ""
			}
			cached.Found = true
		}
	}
	return nil
}

// filterUnchangedUsernamesLocked drops the entries whose username is already stored.
func (s *SQLStore) filterUnchangedUsernamesLocked(ctx context.Context, entries []store.ContactUsernameEntry) ([]store.ContactUsernameEntry, error) {
	if len(entries) == 1 {
		// Load the whole contact into the cache, as the same user will probably send more messages.
		if _, err := s.getContact(ctx, entries[0].JID); err != nil {
			return nil, err
		}
	}
	stored := make(map[types.JID]string, len(entries))
	missing := make([]string, 0, len(entries))
	for _, entry := range entries {
		if cached, ok := s.contactCache[entry.JID]; ok {
			stored[entry.JID] = cached.Username
		} else {
			missing = append(missing, entry.JID.String())
		}
	}
	for users := range slices.Chunk(missing, contactBatchSize) {
		placeholders := make([]string, len(users))
		args := make([]any, len(users)+1)
		args[0] = s.JID
		for i, user := range users {
			placeholders[i] = fmt.Sprintf("$%d", i+2)
			args[i+1] = user
		}
		err := convertUsernameRow.NewRowIter(s.db.Query(ctx, fmt.Sprintf(getContactUsernamesQuery, strings.Join(placeholders, ",")), args...)).
			Iter(func(entry store.ContactUsernameEntry) (bool, error) {
				stored[entry.JID] = entry.Username
				return true, nil
			})
		if err != nil {
			return nil, err
		}
	}
	return slices.DeleteFunc(entries, func(entry store.ContactUsernameEntry) bool {
		return stored[entry.JID] == entry.Username
	}), nil
}

var convertUsernameRow = dbutil.ConvertRowFn[store.ContactUsernameEntry](func(rows dbutil.Scannable) (entry store.ContactUsernameEntry, err error) {
	err = rows.Scan(&entry.JID, &entry.Username)
	return
})

func deduplicateContactUsernamesLastWriteWins(entries []store.ContactUsernameEntry) []store.ContactUsernameEntry {
	positions := make(map[types.JID]int, len(entries))
	out := entries[:0]
	for _, entry := range entries {
		if position, ok := positions[entry.JID]; ok {
			out[position] = entry
		} else {
			positions[entry.JID] = len(out)
			out = append(out, entry)
		}
	}
	clear(entries[len(out):])
	return out
}

const contactBatchSize = 300

func (s *SQLStore) PutAllContactNames(ctx context.Context, contacts []store.ContactEntry) error {
	if len(contacts) == 0 {
		return nil
	}
	origLen := len(contacts)
	// Deduplication keeps the first entry, but the last one is the newest
	slices.Reverse(contacts)
	contacts = exslices.DeduplicateUnsortedOverwriteFunc(contacts, func(t store.ContactEntry) types.JID {
		return t.JID
	})
	if origLen != len(contacts) {
		s.log.Warnf("%d duplicate contacts found in PutAllContactNames", origLen-len(contacts))
	}
	withUsername, withoutUsername := splitContactNameEntries(contacts)
	err := s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for slice := range slices.Chunk(withUsername, contactBatchSize) {
			query, vars := putContactNamesMassInsertBuilder.Build([1]any{s.JID}, slice)
			_, err := s.db.Exec(ctx, query, vars...)
			if err != nil {
				return err
			}
		}
		for slice := range slices.Chunk(withoutUsername, contactBatchSize) {
			query, vars := putContactNamesWithoutUsernameMassInsertBuilder.Build([1]any{s.JID}, slice)
			if _, err := s.db.Exec(ctx, query, vars...); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.contactCacheLock.Lock()
	// Just clear the cache, fetching pushnames and business names would be too much effort
	s.contactCache = nil
	s.contactCacheLock.Unlock()
	return nil
}

func (s *SQLStore) PutManyRedactedPhones(ctx context.Context, entries []store.RedactedPhoneEntry) error {
	if len(entries) == 0 {
		return nil
	}
	origLen := len(entries)
	entries = exslices.DeduplicateUnsortedOverwriteFunc(entries, func(t store.RedactedPhoneEntry) types.JID {
		return t.JID
	})
	if origLen != len(entries) {
		s.log.Warnf("%d duplicate contacts found in PutManyRedactedPhones", origLen-len(entries))
	}
	err := s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for slice := range slices.Chunk(entries, contactBatchSize) {
			query, vars := putRedactedPhonesMassInsertBuilder.Build([1]any{s.JID}, slice)
			_, err := s.db.Exec(ctx, query, vars...)
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	s.contactCacheLock.Lock()
	for _, entry := range entries {
		if cached, ok := s.contactCache[entry.JID]; ok && cached.RedactedPhone == entry.RedactedPhone {
			continue
		}
		delete(s.contactCache, entry.JID)
	}
	s.contactCacheLock.Unlock()
	return nil
}

func (s *SQLStore) getContact(ctx context.Context, user types.JID) (*types.ContactInfo, error) {
	cached, ok := s.contactCache[user]
	if ok {
		return cached, nil
	}

	var first, full, push, business, redactedPhone, username, deletedUsername sql.NullString
	err := s.db.QueryRow(ctx, getContactQuery, s.JID, user).Scan(&first, &full, &push, &business, &redactedPhone, &username, &deletedUsername)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, err
	}
	info := &types.ContactInfo{
		Found:         err == nil,
		FirstName:     first.String,
		FullName:      full.String,
		PushName:      push.String,
		BusinessName:  business.String,
		RedactedPhone: redactedPhone.String,
		Username:      username.String,
	}
	if info.Username == "" {
		info.DeletedUsername = deletedUsername.String
	}
	s.setCachedContactLocked(user, info)
	return info, nil
}

func (s *SQLStore) GetContact(ctx context.Context, user types.JID) (types.ContactInfo, error) {
	s.contactCacheLock.Lock()
	info, err := s.getContact(ctx, user)
	s.contactCacheLock.Unlock()
	if err != nil {
		return types.ContactInfo{}, err
	}
	return *info, nil
}

type contactTuple struct {
	JID  types.JID
	Info *types.ContactInfo
}

var convertContactRow = dbutil.ConvertRowFn[*contactTuple](func(rows dbutil.Scannable) (*contactTuple, error) {
	var jid types.JID
	var first, full, push, business, redactedPhone, username, deletedUsername sql.NullString
	err := rows.Scan(&jid, &first, &full, &push, &business, &redactedPhone, &username, &deletedUsername)
	if err != nil {
		return nil, fmt.Errorf("error scanning row: %w", err)
	}
	if username.String != "" {
		deletedUsername.String = ""
	}
	return &contactTuple{
		JID: jid,
		Info: &types.ContactInfo{
			Found:         true,
			FirstName:     first.String,
			FullName:      full.String,
			PushName:      push.String,
			BusinessName:  business.String,
			RedactedPhone: redactedPhone.String,
			Username:      username.String,

			DeletedUsername: deletedUsername.String,
		},
	}, nil
})

func (s *SQLStore) GetAllContacts(ctx context.Context) (map[types.JID]types.ContactInfo, error) {
	s.contactCacheLock.Lock()
	defer s.contactCacheLock.Unlock()
	output := make(map[types.JID]types.ContactInfo, len(s.contactCache))
	err := convertContactRow.NewRowIter(s.db.Query(ctx, getAllContactsQuery, s.JID)).Iter(func(tuple *contactTuple) (bool, error) {
		output[tuple.JID] = *tuple.Info
		s.setCachedContactLocked(tuple.JID, tuple.Info)
		return true, nil
	})
	return output, err
}

const (
	putChatSettingQuery = `
		INSERT INTO whatsmeow_chat_settings (our_jid, chat_jid, %[1]s) VALUES ($1, $2, $3)
		ON CONFLICT (our_jid, chat_jid) DO UPDATE SET %[1]s=excluded.%[1]s
	`
	getChatSettingsQuery = `
		SELECT muted_until, pinned, archived FROM whatsmeow_chat_settings WHERE our_jid=$1 AND chat_jid=$2
	`
)

func (s *SQLStore) PutMutedUntil(ctx context.Context, chat types.JID, mutedUntil time.Time) error {
	var val int64
	if mutedUntil == store.MutedForever {
		val = -1
	} else if !mutedUntil.IsZero() {
		val = mutedUntil.Unix()
	}
	_, err := s.db.Exec(ctx, fmt.Sprintf(putChatSettingQuery, "muted_until"), s.JID, chat, val)
	return err
}

func (s *SQLStore) PutPinned(ctx context.Context, chat types.JID, pinned bool) error {
	_, err := s.db.Exec(ctx, fmt.Sprintf(putChatSettingQuery, "pinned"), s.JID, chat, pinned)
	return err
}

func (s *SQLStore) PutArchived(ctx context.Context, chat types.JID, archived bool) error {
	_, err := s.db.Exec(ctx, fmt.Sprintf(putChatSettingQuery, "archived"), s.JID, chat, archived)
	return err
}

func (s *SQLStore) PutWASARootSecretID(ctx context.Context, chat types.JID, id types.MessageID) error {
	_, err := s.db.Exec(ctx, fmt.Sprintf(putChatSettingQuery, "wasa_root_secret_id"), s.JID, chat, id)
	return err
}

func (s *SQLStore) GetWASARootSecretID(ctx context.Context, chat types.JID) (id types.MessageID, err error) {
	err = s.db.QueryRow(ctx, `SELECT wasa_root_secret_id FROM whatsmeow_chat_settings WHERE our_jid=$1 AND chat_jid=$2`, s.JID, chat).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

func (s *SQLStore) GetChatSettings(ctx context.Context, chat types.JID) (settings types.LocalChatSettings, err error) {
	var mutedUntil int64
	err = s.db.QueryRow(ctx, getChatSettingsQuery, s.JID, chat).Scan(&mutedUntil, &settings.Pinned, &settings.Archived)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	} else if err != nil {
		return
	} else {
		settings.Found = true
	}
	if mutedUntil < 0 {
		settings.MutedUntil = store.MutedForever
	} else if mutedUntil > 0 {
		settings.MutedUntil = time.Unix(mutedUntil, 0)
	}
	return
}

const (
	putMsgSecret = `
		INSERT INTO whatsmeow_message_secrets (our_jid, chat_jid, sender_jid, message_id, key)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (our_jid, chat_jid, sender_jid, message_id) DO NOTHING
	`
	putMsgSecretsPrefix = `INSERT INTO whatsmeow_message_secrets (our_jid, chat_jid, sender_jid, message_id, key) VALUES `
	putMsgSecretsSuffix = ` ON CONFLICT (our_jid, chat_jid, sender_jid, message_id) DO NOTHING`
	getMsgSecret        = `
		SELECT key, sender_jid
		FROM whatsmeow_message_secrets
		WHERE our_jid=$1 AND (chat_jid=$2 OR chat_jid=(
			CASE
				WHEN $2 LIKE '%@lid'
					THEN (SELECT pn || '@s.whatsapp.net' FROM whatsmeow_lid_map WHERE lid=replace($2, '@lid', ''))
				WHEN $2 LIKE '%@s.whatsapp.net'
					THEN (SELECT lid || '@lid' FROM whatsmeow_lid_map WHERE pn=replace($2, '@s.whatsapp.net', ''))
			END
		)) AND message_id=$4 AND (sender_jid=$3 OR sender_jid=(
			CASE
				WHEN $3 LIKE '%@lid'
					THEN (SELECT pn || '@s.whatsapp.net' FROM whatsmeow_lid_map WHERE lid=replace($3, '@lid', ''))
				WHEN $3 LIKE '%@s.whatsapp.net'
					THEN (SELECT lid || '@lid' FROM whatsmeow_lid_map WHERE pn=replace($3, '@s.whatsapp.net', ''))
			END
		))
	`
)

func (s *SQLStore) PutMessageSecrets(ctx context.Context, inserts []store.MessageSecretInsert) (err error) {
	inserts = slices.DeleteFunc(slices.Clone(inserts), func(insert store.MessageSecretInsert) bool {
		return insert.Chat.IsEmpty() || insert.Sender.IsEmpty() || insert.ID == "" || len(insert.Secret) == 0
	})
	if len(inserts) == 0 {
		return nil
	}
	if len(inserts) <= 500 {
		return s.putMessageSecretsChunk(ctx, inserts)
	}
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for start := 0; start < len(inserts); start += 500 {
			end := min(start+500, len(inserts))
			if err = s.putMessageSecretsChunk(ctx, inserts[start:end]); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *SQLStore) putMessageSecretsChunk(ctx context.Context, inserts []store.MessageSecretInsert) error {
	args := make([]any, 1, 1+len(inserts)*4)
	args[0] = s.JID
	for _, insert := range inserts {
		args = append(args, insert.Chat.ToNonAD(), insert.Sender.ToNonAD(), insert.ID, insert.Secret)
	}
	query := buildSharedMassInsertQuery(putMsgSecretsPrefix, putMsgSecretsSuffix, len(inserts), 4)
	_, err := s.db.Exec(ctx, query, args...)
	return err
}

func (s *SQLStore) PutMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID, secret []byte) (err error) {
	_, err = s.db.Exec(ctx, putMsgSecret, s.JID, chat.ToNonAD(), sender.ToNonAD(), id, secret)
	return
}

func (s *SQLStore) GetMessageSecret(ctx context.Context, chat, sender types.JID, id types.MessageID) (secret []byte, realSender types.JID, err error) {
	err = s.db.QueryRow(ctx, getMsgSecret, s.JID, chat.ToNonAD(), sender.ToNonAD(), id).Scan(&secret, &realSender)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}

const (
	putPrivacyTokens = `
		INSERT INTO whatsmeow_privacy_tokens (our_jid, their_jid, token, timestamp, sender_timestamp)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (our_jid, their_jid) DO UPDATE SET
			token=EXCLUDED.token,
			timestamp=EXCLUDED.timestamp,
			sender_timestamp=COALESCE(EXCLUDED.sender_timestamp, whatsmeow_privacy_tokens.sender_timestamp)
		WHERE EXCLUDED.timestamp >= whatsmeow_privacy_tokens.timestamp
	`
	getPrivacyToken = `
		SELECT token, timestamp, sender_timestamp FROM whatsmeow_privacy_tokens WHERE our_jid=$1 AND (their_jid=$2 OR their_jid=(
			CASE
				WHEN $2 LIKE '%@lid'
					THEN (SELECT pn || '@s.whatsapp.net' FROM whatsmeow_lid_map WHERE lid=replace($2, '@lid', ''))
				WHEN $2 LIKE '%@s.whatsapp.net'
					THEN (SELECT lid || '@lid' FROM whatsmeow_lid_map WHERE pn=replace($2, '@s.whatsapp.net', ''))
				ELSE $2
			END
		))
		ORDER BY timestamp DESC LIMIT 1
	`
	deleteExpiredPrivacyTokens = `
		DELETE FROM whatsmeow_privacy_tokens
		WHERE our_jid=$1 AND timestamp < $2
	`
)

const (
	putNCTSaltQuery = `
		INSERT INTO whatsmeow_nct_salt (our_jid, salt) VALUES ($1, $2)
		ON CONFLICT (our_jid) DO UPDATE SET salt=excluded.salt
	`
	getNCTSaltQuery    = `SELECT salt FROM whatsmeow_nct_salt WHERE our_jid=$1`
	deleteNCTSaltQuery = `DELETE FROM whatsmeow_nct_salt WHERE our_jid=$1`
)

func (s *SQLStore) PutPrivacyTokens(ctx context.Context, tokens ...store.PrivacyToken) error {
	args := make([]any, 1+len(tokens)*4)
	placeholders := make([]string, len(tokens))
	args[0] = s.JID
	for i, token := range tokens {
		args[i*4+1] = token.User.ToNonAD().String()
		args[i*4+2] = token.Token
		args[i*4+3] = token.Timestamp.Unix()
		if token.SenderTimestamp.IsZero() {
			args[i*4+4] = nil
		} else {
			args[i*4+4] = token.SenderTimestamp.Unix()
		}
		placeholders[i] = fmt.Sprintf("($1, $%d, $%d, $%d, $%d)", i*4+2, i*4+3, i*4+4, i*4+5)
	}
	query := strings.ReplaceAll(putPrivacyTokens, "($1, $2, $3, $4, $5)", strings.Join(placeholders, ","))
	_, err := s.db.Exec(ctx, query, args...)
	return err
}

func (s *SQLStore) GetPrivacyToken(ctx context.Context, user types.JID) (*store.PrivacyToken, error) {
	var token store.PrivacyToken
	token.User = user.ToNonAD()
	var ts int64
	var senderTS sql.NullInt64
	err := s.db.QueryRow(ctx, getPrivacyToken, s.JID, token.User).Scan(&token.Token, &ts, &senderTS)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	} else {
		token.Timestamp = time.Unix(ts, 0)
		if senderTS.Valid {
			token.SenderTimestamp = time.Unix(senderTS.Int64, 0)
		}
		return &token, nil
	}
}

func (s *SQLStore) PutNCTSalt(ctx context.Context, salt []byte) error {
	_, err := s.db.Exec(ctx, putNCTSaltQuery, s.JID, salt)
	return err
}

func (s *SQLStore) GetNCTSalt(ctx context.Context) ([]byte, error) {
	var salt []byte
	err := s.db.QueryRow(ctx, getNCTSaltQuery, s.JID).Scan(&salt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	return salt, nil
}

func (s *SQLStore) DeleteNCTSalt(ctx context.Context) error {
	_, err := s.db.Exec(ctx, deleteNCTSaltQuery, s.JID)
	return err
}

func (s *SQLStore) DeleteExpiredPrivacyTokens(ctx context.Context, cutoff time.Time) (int64, error) {
	res, err := s.db.Exec(ctx, deleteExpiredPrivacyTokens, s.JID, cutoff.Unix())
	if err != nil {
		return 0, err
	}
	deleted, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return deleted, nil
}

const (
	getBufferedEventQuery = `
		SELECT plaintext, server_timestamp, insert_timestamp, group_status FROM whatsmeow_event_buffer WHERE our_jid = $1 AND ciphertext_hash = $2
	`
	putBufferedEventQuery = `
		INSERT INTO whatsmeow_event_buffer (our_jid, ciphertext_hash, plaintext, server_timestamp, insert_timestamp)
		VALUES ($1, $2, $3, $4, $5)
	`
	clearBufferedEventPlaintextQuery = `
		UPDATE whatsmeow_event_buffer SET plaintext = NULL WHERE our_jid = $1 AND ciphertext_hash = $2
	`
	deleteOldBufferedHashesQuery = `
		DELETE FROM whatsmeow_event_buffer WHERE insert_timestamp < $1
	`
)

func (s *SQLStore) GetBufferedEvent(ctx context.Context, ciphertextHash [32]byte) (*store.BufferedEvent, error) {
	var insertTimeMS, serverTimeSeconds int64
	var buf store.BufferedEvent
	err := s.db.QueryRow(ctx, getBufferedEventQuery, s.JID, ciphertextHash[:]).Scan(&buf.Plaintext, &serverTimeSeconds, &insertTimeMS, &buf.GroupStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	buf.ServerTime = time.Unix(serverTimeSeconds, 0)
	buf.InsertTime = time.UnixMilli(insertTimeMS)
	return &buf, nil
}

func (s *SQLStore) PutBufferedEvent(ctx context.Context, ciphertextHash [32]byte, plaintext []byte, serverTimestamp time.Time) error {
	_, err := s.db.Exec(ctx, putBufferedEventQuery, s.JID, ciphertextHash[:], plaintext, serverTimestamp.Unix(), time.Now().UnixMilli())
	return err
}

// SessionTransactionActive also detects transactions opened outside the event
// buffer wrapper, so pending-reset recovery cannot treat them as durable writes.
func (s *SQLStore) SessionTransactionActive(ctx context.Context) bool {
	_, active := s.db.Execable(ctx).(dbutil.Transaction)
	return active
}

// ErrUnmanagedIdentityTransaction rejects identity access in a transaction whose
// commit/rollback lifecycle is not owned by this SQLStore. Use DoDecryptionTxn.
var ErrUnmanagedIdentityTransaction = errors.New("identity access requires SQLStore.DoDecryptionTxn")

type identityTransactionKey struct{ owner *SQLStore }
type identityTransaction struct {
	lock   sync.Mutex
	active bool
}

func (s *SQLStore) lockIdentityCache(ctx context.Context) (func(), error) {
	if tx, ok := ctx.Value(identityTransactionKey{s}).(*identityTransaction); ok {
		tx.lock.Lock()
		if !tx.active {
			tx.lock.Unlock()
			return nil, ErrUnmanagedIdentityTransaction
		}
		return tx.lock.Unlock, nil
	}
	if s.Container != nil && s.SessionTransactionActive(ctx) {
		return nil, ErrUnmanagedIdentityTransaction
	}
	s.identityCacheLock.Lock()
	return s.identityCacheLock.Unlock, nil
}

func (s *SQLStore) DoDecryptionTxn(ctx context.Context, fn func(context.Context) error) error {
	if tx, ok := ctx.Value(identityTransactionKey{s}).(*identityTransaction); ok {
		tx.lock.Lock()
		active := tx.active
		tx.lock.Unlock()
		if !active {
			return ErrUnmanagedIdentityTransaction
		}
		return fn(ctx)
	}
	// dbutil nests by calling fn directly. An outer transaction would outlive
	// this cache guard, so fail before running the callback in that case.
	if s.SessionTransactionActive(ctx) {
		return ErrUnmanagedIdentityTransaction
	}
	// Acquire before BeginTx, never after a transaction might hold row locks.
	// This excludes concurrent identity readers/writers until commit or rollback.
	s.identityCacheLock.Lock()
	defer s.identityCacheLock.Unlock()
	tx := &identityTransaction{active: true}
	defer func() {
		tx.lock.Lock()
		defer tx.lock.Unlock()
		tx.active = false
		// Neither successful nor rolled-back transaction cache entries escape.
		s.identityCache = nil
		// Invalidate identity fetch tokens even on rollback or commit failure.
		s.identityDeleteGen++
	}()
	ctx = context.WithValue(ctx, identityTransactionKey{s}, tx)
	ctx = context.WithValue(ctx, dbutil.ContextKeyDoTxnCallerSkip, 2)
	return s.db.DoTxn(ctx, nil, func(tx context.Context) error {
		return fn(store.WithSessionTransaction(tx))
	})
}

func (s *SQLStore) ClearBufferedEventPlaintext(ctx context.Context, ciphertextHash [32]byte) error {
	_, err := s.db.Exec(ctx, clearBufferedEventPlaintextQuery, s.JID, ciphertextHash[:])
	return err
}

func (s *SQLStore) ClearBufferedEventWithPublication(ctx context.Context, ciphertextHash [32]byte, groupStatus bool) error {
	_, err := s.db.Exec(ctx, `UPDATE whatsmeow_event_buffer SET plaintext = NULL, group_status = $3 WHERE our_jid = $1 AND ciphertext_hash = $2`, s.JID, ciphertextHash[:], groupStatus)
	return err
}

func (s *SQLStore) DeleteOldBufferedHashes(ctx context.Context) error {
	// The WhatsApp servers only buffer events for 14 days,
	// so we can safely delete anything older than that.
	_, err := s.db.Exec(ctx, deleteOldBufferedHashesQuery, time.Now().Add(-14*24*time.Hour).UnixMilli())
	return err
}

const (
	getOutgoingEventQuery = `
		SELECT format, plaintext FROM whatsmeow_retry_buffer WHERE our_jid=$1 AND (chat_jid=$2 OR chat_jid=$3) AND message_id=$4
	`
	addOutgoingEventQuery = `
		INSERT INTO whatsmeow_retry_buffer (our_jid, chat_jid, message_id, format, plaintext, timestamp)
		VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (our_jid, chat_jid, message_id) DO UPDATE
			SET format=excluded.format, plaintext=excluded.plaintext, timestamp=excluded.timestamp
	`
	deleteOldOutgoingEventsQuery = `
		DELETE FROM whatsmeow_retry_buffer WHERE our_jid=$1 AND timestamp < $2
	`
)

func (s *SQLStore) GetOutgoingEvent(ctx context.Context, chatJID, altChatJID types.JID, id types.MessageID) (format string, result []byte, err error) {
	err = s.db.QueryRow(ctx, getOutgoingEventQuery, s.JID, chatJID, altChatJID, id).Scan(&format, &result)
	return
}

func (s *SQLStore) AddOutgoingEvent(ctx context.Context, chatJID types.JID, id types.MessageID, format string, plaintext []byte) error {
	_, err := s.db.Exec(ctx, addOutgoingEventQuery, s.JID, chatJID, id, format, plaintext, time.Now().UnixMilli())
	return err
}

func (s *SQLStore) DeleteOldOutgoingEvents(ctx context.Context) error {
	_, err := s.db.Exec(ctx, deleteOldOutgoingEventsQuery, s.JID, time.Now().Add(-7*24*time.Hour).UnixMilli())
	return err
}
