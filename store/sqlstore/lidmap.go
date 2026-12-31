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

	cache        lidPairCache
	lidCacheLock sync.Mutex
}

// maxLIDCacheEntries bounds each direction of one account's cache.
const maxLIDCacheEntries = 2048

const lidQueryBatchSize = 300

const (
	pnToLID = iota
	lidToPN
)

var lidDirections = [2]struct {
	column, server, otherServer string
}{
	pnToLID: {"pn", types.DefaultUserServer, types.HiddenUserServer},
	lidToPN: {"lid", types.HiddenUserServer, types.DefaultUserServer},
}

// lidPairCache holds bounded two-way mappings. An empty target remembers a miss.
type lidPairCache struct {
	by [2]map[string]string
}

func newLIDPairCache() lidPairCache {
	return lidPairCache{by: [2]map[string]string{
		make(map[string]string),
		make(map[string]string),
	}}
}

func (c *lidPairCache) get(dir int, key string) (string, bool) {
	val, ok := c.by[dir][key]
	return val, ok
}

func (c *lidPairCache) evict(dir int) {
	fwd, rev := c.by[dir], c.by[1-dir]
	for source, target := range fwd {
		delete(fwd, source)
		if target != "" && rev[target] == source {
			delete(rev, target)
		}
		return
	}
}

func (c *lidPairCache) putMiss(dir int, source string) {
	if _, exists := c.by[dir][source]; exists {
		return
	}
	if len(c.by[dir]) >= maxLIDCacheEntries {
		c.evict(dir)
	}
	c.by[dir][source] = ""
}

func (c *lidPairCache) put(lid, pn string) {
	pair := [2]string{pn, lid}
	for dir := range 2 {
		src, dst := pair[dir], pair[1-dir]
		if old := c.by[dir][src]; old != "" && old != dst && c.by[1-dir][old] == src {
			delete(c.by[1-dir], old)
		}
	}
	for dir := range 2 {
		if _, exists := c.by[dir][pair[dir]]; !exists && len(c.by[dir]) >= maxLIDCacheEntries {
			c.evict(dir)
		}
	}
	c.by[pnToLID][pn] = lid
	c.by[lidToPN][lid] = pn
}

var _ store.LIDStore = (*CachedLIDMap)(nil)
var _ store.LIDBatchReverseStore = (*CachedLIDMap)(nil)

func NewCachedLIDMap(db *dbutil.Database, ourJID types.JID) *CachedLIDMap {
	return &CachedLIDMap{
		db:     db,
		ourJID: ourJID.String(),
		cache:  newLIDPairCache(),
	}
}

const (
	getLIDMappingsQuery    = `SELECT lid, pn FROM whatsmeow_account_lid_map WHERE our_jid=$1 AND `
	deleteLIDMappingsQuery = `DELETE FROM whatsmeow_account_lid_map WHERE our_jid=$1 AND `
	putLIDMappingsPrefix   = `INSERT INTO whatsmeow_account_lid_map (our_jid, lid, pn) VALUES `
	putLIDMappingsSuffix   = ` ON CONFLICT (our_jid, lid) DO UPDATE SET pn=excluded.pn`
)

type lidRow struct{ lid, pn string }

var convertLIDRow = dbutil.ConvertRowFn[lidRow](func(rows dbutil.Scannable) (row lidRow, err error) {
	err = rows.Scan(&row.lid, &row.pn)
	return
})

func (s *CachedLIDMap) loadLocked(ctx context.Context, column string, users []string, found func(lidRow)) error {
	for chunk := range slices.Chunk(users, lidQueryBatchSize) {
		condition, args := matchValues(s.db, column, "", []any{s.ourJID}, chunk)
		res := convertLIDRow.NewRowIter(s.db.Query(ctx, getLIDMappingsQuery+condition, args...))
		err := res.Iter(func(row lidRow) (bool, error) {
			s.cache.put(row.lid, row.pn)
			found(row)
			return true, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *CachedLIDMap) getMany(ctx context.Context, jids []types.JID, dir int) (map[types.JID]types.JID, error) {
	if len(jids) == 0 {
		return nil, nil
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	d := lidDirections[dir]

	others := make(map[string]string, len(jids))
	var missing []string
	for _, jid := range jids {
		if _, seen := others[jid.User]; seen || jid.Server != d.server {
			continue
		}
		other, cached := s.cache.get(dir, jid.User)
		others[jid.User] = other
		if !cached {
			missing = append(missing, jid.User)
		}
	}
	err := s.loadLocked(ctx, d.column, missing, func(row lidRow) {
		pair := [2]string{row.pn, row.lid}
		others[pair[dir]] = pair[1-dir]
	})
	if err != nil {
		return nil, err
	}
	for _, user := range missing {
		if others[user] == "" {
			s.cache.putMiss(dir, user)
		}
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
	if len(pns) == 0 {
		return nil
	}

	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()

	changed, err := s.dropUnchangedLocked(ctx, pns)
	if err != nil || len(changed) == 0 {
		return err
	}
	if err = s.writeMappings(ctx, changed, pns); err != nil {
		return err
	}
	for _, lid := range changed {
		s.cache.put(lid, pns[lid])
	}
	return nil
}

// deduplicateLIDMappings keeps the last valid report for each LID and phone number.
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

func (s *CachedLIDMap) dropUnchangedLocked(ctx context.Context, pns map[string]string) ([]string, error) {
	var uncached []string
	for lid, pn := range pns {
		if cached, _ := s.cache.get(lidToPN, lid); cached == pn {
			delete(pns, lid)
		} else if cached == "" {
			uncached = append(uncached, lid)
		}
	}
	err := s.loadLocked(ctx, "lid", uncached, func(row lidRow) {
		if pns[row.lid] == row.pn {
			delete(pns, row.lid)
		}
	})
	if err != nil || len(pns) == 0 {
		return nil, err
	}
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
