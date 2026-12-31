// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

// Package sqlstore contains an SQL-backed implementation of the interfaces in the store package.
package sqlstore

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

// CachedLIDMap stores the LID<->phone number mappings of one account. The most
// recent report wins, whatever its source.
type CachedLIDMap struct {
	db     *dbutil.Database
	ourJID string

	// writeLock serializes writers. lidCacheLock is never held during a query.
	writeLock    sync.Mutex
	lidCacheLock sync.Mutex
	cache        lidPairCache
	cacheVersion uint64 // counts writes, so that older query results aren't cached
}

const (
	// maxLIDCacheEntries bounds each direction of one account's cache.
	maxLIDCacheEntries = 2048
	lidQueryBatchSize  = 300

	pnToLID = 0
	lidToPN = 1
)

var lidDirections = [2]struct {
	column, server, otherServer string
}{
	pnToLID: {"pn", types.DefaultUserServer, types.HiddenUserServer},
	lidToPN: {"lid", types.HiddenUserServer, types.DefaultUserServer},
}

// An empty target remembers that the account has no mapping.
type lidPairCache [2]map[string]string

func (c lidPairCache) set(dir int, source, target string) {
	fwd, rev := c[dir], c[1-dir]
	if old := fwd[source]; old != "" && old != target && rev[old] == source {
		delete(rev, old)
	}
	if _, exists := fwd[source]; !exists && len(fwd) >= maxLIDCacheEntries {
		for k, v := range fwd {
			delete(fwd, k)
			if v != "" && rev[v] == k {
				delete(rev, v)
			}
			break
		}
	}
	fwd[source] = target
}

func (c lidPairCache) put(lid, pn string) {
	c.set(pnToLID, pn, lid)
	c.set(lidToPN, lid, pn)
}

func (c lidPairCache) putMiss(dir int, source string) {
	if _, exists := c[dir][source]; !exists {
		c.set(dir, source, "")
	}
}

var _ store.LIDStore = (*CachedLIDMap)(nil)
var _ store.LIDBatchReverseStore = (*CachedLIDMap)(nil)

func NewCachedLIDMap(db *dbutil.Database, ourJID types.JID) *CachedLIDMap {
	return &CachedLIDMap{
		db:     db,
		ourJID: ourJID.String(),
		cache:  lidPairCache{make(map[string]string), make(map[string]string)},
	}
}

const (
	getLIDMappingsQuery    = `SELECT lid, pn FROM whatsmeow_account_lid_map WHERE our_jid=$1 AND `
	deleteLIDMappingsQuery = `DELETE FROM whatsmeow_account_lid_map WHERE our_jid=$1 AND `
	putLIDMappingsPrefix   = `INSERT INTO whatsmeow_account_lid_map (our_jid, lid, pn) VALUES `
	putLIDMappingsSuffix   = ` ON CONFLICT (our_jid, lid) DO UPDATE SET pn=excluded.pn`
)

type lidRow struct{ lid, pn string }

func (r lidRow) pair(dir int) (source, target string) {
	if dir == lidToPN {
		return r.lid, r.pn
	}
	return r.pn, r.lid
}

var convertLIDRow = dbutil.ConvertRowFn[lidRow](func(rows dbutil.Scannable) (row lidRow, err error) {
	err = rows.Scan(&row.lid, &row.pn)
	return
})

func (s *CachedLIDMap) load(ctx context.Context, column string, users []string) (rows []lidRow, err error) {
	for chunk := range slices.Chunk(users, lidQueryBatchSize) {
		condition, args := matchValues(s.db, column, "", []any{s.ourJID}, chunk)
		found, err := convertLIDRow.NewRowIter(s.db.Query(ctx, getLIDMappingsQuery+condition, args...)).AsList()
		if err != nil {
			return nil, err
		}
		rows = append(rows, found...)
	}
	return rows, nil
}

func (s *CachedLIDMap) getMany(ctx context.Context, jids []types.JID, dir int) (map[types.JID]types.JID, error) {
	if len(jids) == 0 {
		return nil, nil
	}
	d := lidDirections[dir]

	others := make(map[string]string, len(jids))
	var missing []string
	s.lidCacheLock.Lock()
	version := s.cacheVersion
	for _, jid := range jids {
		if _, seen := others[jid.User]; seen || jid.Server != d.server {
			continue
		}
		other, cached := s.cache[dir][jid.User]
		others[jid.User] = other
		if !cached {
			missing = append(missing, jid.User)
		}
	}
	s.lidCacheLock.Unlock()
	if len(missing) > 0 {
		rows, err := s.load(ctx, d.column, missing)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			source, target := row.pair(dir)
			others[source] = target
		}
		s.lidCacheLock.Lock()
		if s.cacheVersion == version {
			for _, row := range rows {
				s.cache.put(row.lid, row.pn)
			}
			for _, user := range missing {
				if others[user] == "" {
					s.cache.putMiss(dir, user)
				}
			}
		}
		s.lidCacheLock.Unlock()
	}

	result := make(map[types.JID]types.JID, len(jids))
	for _, jid := range jids {
		if other := others[jid.User]; other != "" && jid.Server == d.server {
			result[jid] = types.JID{User: other, Device: jid.Device, Server: d.otherServer}
		}
	}
	return result, nil
}

func (s *CachedLIDMap) GetLIDForPN(ctx context.Context, pn types.JID) (types.JID, error) {
	if pn.Server != types.DefaultUserServer {
		return types.JID{}, fmt.Errorf("invalid GetLIDForPN call with non-PN JID %s", pn)
	}
	found, err := s.GetManyLIDsForPNs(ctx, []types.JID{pn})
	return found[pn], err
}

func (s *CachedLIDMap) GetPNForLID(ctx context.Context, lid types.JID) (types.JID, error) {
	if lid.Server != types.HiddenUserServer {
		return types.JID{}, fmt.Errorf("invalid GetPNForLID call with non-LID JID %s", lid)
	}
	found, err := s.GetManyPNsForLIDs(ctx, []types.JID{lid})
	return found[lid], err
}

func (s *CachedLIDMap) GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	return s.getMany(ctx, pns, pnToLID)
}

func (s *CachedLIDMap) GetManyPNsForLIDs(ctx context.Context, lids []types.JID) (map[types.JID]types.JID, error) {
	return s.getMany(ctx, lids, lidToPN)
}

func (s *CachedLIDMap) PutLIDMapping(ctx context.Context, lid, pn types.JID) error {
	if lid.Server != types.HiddenUserServer || pn.Server != types.DefaultUserServer {
		return fmt.Errorf("invalid PutLIDMapping call %s/%s", lid, pn)
	}
	return s.PutManyLIDMappings(ctx, []store.LIDMapping{{LID: lid, PN: pn}})
}

// PutManyLIDMappings writes only the mappings that are new or changed.
func (s *CachedLIDMap) PutManyLIDMappings(ctx context.Context, mappings []store.LIDMapping) error {
	pns := deduplicateLIDMappings(ctx, mappings)
	if s.allCached(pns) {
		return nil
	}

	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	changed, err := s.dropUnchanged(ctx, pns)
	if err != nil || len(changed) == 0 {
		return err
	}
	if err = s.writeMappings(ctx, changed, pns); err != nil {
		return err
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	s.cacheVersion++
	for _, lid := range changed {
		s.cache.put(lid, pns[lid])
	}
	return nil
}

// Keep the last report for each LID and each phone number.
func deduplicateLIDMappings(ctx context.Context, mappings []store.LIDMapping) map[string]string {
	pns := make(map[string]string, len(mappings))
	lids := make(map[string]string, len(mappings))
	for _, mapping := range mappings {
		if mapping.LID.Server != types.HiddenUserServer || mapping.PN.Server != types.DefaultUserServer {
			zerolog.Ctx(ctx).Debug().
				Stringer("entry_lid", mapping.LID).
				Stringer("entry_pn", mapping.PN).
				Msg("Ignoring invalid entry in PutManyLIDMappings")
			continue
		}
		lid, pn := mapping.LID.User, mapping.PN.User
		if old, ok := lids[pn]; ok {
			delete(pns, old)
		}
		if old, ok := pns[lid]; ok {
			delete(lids, old)
		}
		pns[lid], lids[pn] = pn, lid
	}
	return pns
}

func (s *CachedLIDMap) allCached(pns map[string]string) bool {
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	for lid, pn := range pns {
		if s.cache[lidToPN][lid] != pn {
			return false
		}
	}
	return true
}

// dropUnchanged must be called with writeLock held, so that its answer stays
// true until the mappings are written.
func (s *CachedLIDMap) dropUnchanged(ctx context.Context, pns map[string]string) ([]string, error) {
	var uncached []string
	s.lidCacheLock.Lock()
	for lid, pn := range pns {
		if cached := s.cache[lidToPN][lid]; cached == pn {
			delete(pns, lid)
		} else if cached == "" {
			uncached = append(uncached, lid)
		}
	}
	s.lidCacheLock.Unlock()
	rows, err := s.load(ctx, "lid", uncached)
	if err != nil {
		return nil, err
	}
	s.lidCacheLock.Lock()
	for _, row := range rows {
		s.cache.put(row.lid, row.pn)
		if pns[row.lid] == row.pn {
			delete(pns, row.lid)
		}
	}
	s.lidCacheLock.Unlock()
	return slices.Sorted(maps.Keys(pns)), nil
}

func (s *CachedLIDMap) writeMappings(ctx context.Context, changed []string, pns map[string]string) error {
	return s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for chunk := range slices.Chunk(changed, lidQueryBatchSize) {
			taken := make([]string, len(chunk))
			values := make([]any, 1, 1+2*len(chunk))
			values[0] = s.ourJID
			for i, lid := range chunk {
				taken[i] = pns[lid]
				values = append(values, lid, pns[lid])
			}
			condition, args := matchValues(s.db, "pn", "", []any{s.ourJID}, taken)
			if _, err := s.db.Exec(ctx, deleteLIDMappingsQuery+condition, args...); err != nil {
				return err
			}
			query := buildSharedMassInsertQuery(putLIDMappingsPrefix, putLIDMappingsSuffix, len(chunk), 2)
			if _, err := s.db.Exec(ctx, query, values...); err != nil {
				return err
			}
		}
		return nil
	})
}
