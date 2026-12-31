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
	"strings"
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

	// An empty target remembers that the account has no mapping.
	pnToLIDCache map[string]string
	lidToPNCache map[string]string
	lidCacheLock sync.Mutex
}

// maxLIDCacheEntries bounds each direction of one account's cache.
const maxLIDCacheEntries = 2048

const lidQueryBatchSize = 300

var _ store.LIDStore = (*CachedLIDMap)(nil)
var _ store.LIDBatchReverseStore = (*CachedLIDMap)(nil)

func NewCachedLIDMap(db *dbutil.Database, ourJID types.JID) *CachedLIDMap {
	return &CachedLIDMap{
		db:     db,
		ourJID: ourJID.String(),

		pnToLIDCache: make(map[string]string),
		lidToPNCache: make(map[string]string),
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

func evictLIDCacheEntry(cache, reverse map[string]string) {
	for source, target := range cache {
		delete(cache, source)
		if target != "" && reverse[target] == source {
			delete(reverse, target)
		}
		return
	}
}

func (s *CachedLIDMap) cacheMissLocked(cache, reverse map[string]string, source string) {
	if _, exists := cache[source]; exists {
		return
	}
	if len(cache) >= maxLIDCacheEntries {
		evictLIDCacheEntry(cache, reverse)
	}
	cache[source] = ""
}

func (s *CachedLIDMap) cacheMappingLocked(lid, pn string) {
	if oldLID := s.pnToLIDCache[pn]; oldLID != "" && oldLID != lid && s.lidToPNCache[oldLID] == pn {
		delete(s.lidToPNCache, oldLID)
	}
	if oldPN := s.lidToPNCache[lid]; oldPN != "" && oldPN != pn && s.pnToLIDCache[oldPN] == lid {
		delete(s.pnToLIDCache, oldPN)
	}
	if _, exists := s.pnToLIDCache[pn]; !exists && len(s.pnToLIDCache) >= maxLIDCacheEntries {
		evictLIDCacheEntry(s.pnToLIDCache, s.lidToPNCache)
	}
	if _, exists := s.lidToPNCache[lid]; !exists && len(s.lidToPNCache) >= maxLIDCacheEntries {
		evictLIDCacheEntry(s.lidToPNCache, s.pnToLIDCache)
	}
	s.pnToLIDCache[pn] = lid
	s.lidToPNCache[lid] = pn
}

// matchUsers returns the end of a query on this account's rows and its arguments.
func (s *CachedLIDMap) matchUsers(column string, users []string) (string, []any) {
	if wrapped, ok := wrapPostgresArray(s.db, users); ok {
		return column + "=ANY($2)", []any{s.ourJID, wrapped}
	}
	args := make([]any, 1, 1+len(users))
	args[0] = s.ourJID
	placeholders := make([]string, len(users))
	for i, user := range users {
		placeholders[i] = fmt.Sprintf("$%d", i+2)
		args = append(args, user)
	}
	return column + " IN (" + strings.Join(placeholders, ",") + ")", args
}

func (s *CachedLIDMap) loadLocked(ctx context.Context, column string, users []string, found func(lidRow)) error {
	for chunk := range slices.Chunk(users, lidQueryBatchSize) {
		condition, args := s.matchUsers(column, chunk)
		res := convertLIDRow.NewRowIter(s.db.Query(ctx, getLIDMappingsQuery+condition, args...))
		err := res.Iter(func(row lidRow) (bool, error) {
			s.cacheMappingLocked(row.lid, row.pn)
			found(row)
			return true, nil
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// getMany returns the other address of each JID on the given server.
func (s *CachedLIDMap) getMany(ctx context.Context, jids []types.JID, server string) (map[types.JID]types.JID, error) {
	if len(jids) == 0 {
		return nil, nil
	}
	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	column, otherServer, cache, reverse := "pn", types.HiddenUserServer, s.pnToLIDCache, s.lidToPNCache
	if server == types.HiddenUserServer {
		column, otherServer, cache, reverse = "lid", types.DefaultUserServer, s.lidToPNCache, s.pnToLIDCache
	}

	others := make(map[string]string, len(jids))
	var missing []string
	for _, jid := range jids {
		if _, seen := others[jid.User]; seen || jid.Server != server {
			continue
		}
		other, cached := cache[jid.User]
		others[jid.User] = other
		if !cached {
			missing = append(missing, jid.User)
		}
	}
	err := s.loadLocked(ctx, column, missing, func(row lidRow) {
		if server == types.HiddenUserServer {
			others[row.lid] = row.pn
		} else {
			others[row.pn] = row.lid
		}
	})
	if err != nil {
		return nil, err
	}
	for _, user := range missing {
		if others[user] == "" {
			s.cacheMissLocked(cache, reverse, user)
		}
	}

	result := make(map[types.JID]types.JID, len(jids))
	for _, jid := range jids {
		if other := others[jid.User]; other != "" && jid.Server == server {
			result[jid] = types.JID{User: other, Device: jid.Device, Server: otherServer}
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
	return s.getMany(ctx, pns, types.DefaultUserServer)
}

func (s *CachedLIDMap) GetManyPNsForLIDs(ctx context.Context, lids []types.JID) (map[types.JID]types.JID, error) {
	return s.getMany(ctx, lids, types.HiddenUserServer)
}

func (s *CachedLIDMap) PutLIDMapping(ctx context.Context, lid, pn types.JID) error {
	if lid.Server != types.HiddenUserServer || pn.Server != types.DefaultUserServer {
		return fmt.Errorf("invalid PutLIDMapping call %s/%s", lid, pn)
	}
	return s.PutManyLIDMappings(ctx, []store.LIDMapping{{LID: lid, PN: pn}})
}

// PutManyLIDMappings writes only the mappings that are new or changed.
func (s *CachedLIDMap) PutManyLIDMappings(ctx context.Context, mappings []store.LIDMapping) error {
	// Keep the last report for each LID and each phone number.
	pns, lids := make(map[string]string, len(mappings)), make(map[string]string, len(mappings))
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

	s.lidCacheLock.Lock()
	defer s.lidCacheLock.Unlock()
	var uncached []string
	for lid, pn := range pns {
		if cached := s.lidToPNCache[lid]; cached == pn {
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
		return err
	}
	changed := slices.Sorted(maps.Keys(pns))
	err = s.db.DoTxn(ctx, nil, func(ctx context.Context) error {
		for chunk := range slices.Chunk(changed, lidQueryBatchSize) {
			taken := make([]string, len(chunk))
			values := make([]any, 1, 1+2*len(chunk))
			values[0] = s.ourJID
			for i, lid := range chunk {
				taken[i] = pns[lid]
				values = append(values, lid, pns[lid])
			}
			condition, args := s.matchUsers("pn", taken)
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
	if err != nil {
		return err
	}
	for _, lid := range changed {
		s.cacheMappingLocked(lid, pns[lid])
	}
	return nil
}
