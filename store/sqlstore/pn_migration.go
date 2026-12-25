// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"go.mau.fi/util/dbutil"

	groupRecord "github.com/polymorfa/libsignal-protocol-go/groups/state/record"
	"github.com/polymorfa/libsignal-protocol-go/state/record"

	"github.com/polymorfa/hypermeow/store"
)

// Rows of a phone number that also exist under the LID. MigratePNToLID replaces
// those of the LID, although they can be the newer ones.
const (
	conflictingSessionsQuery = `
		SELECT pn_row.their_id, '', pn_row.session, lid_row.session
		FROM whatsmeow_sessions AS pn_row
		INNER JOIN whatsmeow_sessions AS lid_row
			ON lid_row.our_jid=pn_row.our_jid AND lid_row.their_id=replace(pn_row.their_id, $2, $3)
		WHERE pn_row.our_jid=$1 AND pn_row.their_id >= $4 AND pn_row.their_id < $5
	`
	conflictingSenderKeysQuery = `
		SELECT pn_row.sender_id, pn_row.chat_id, pn_row.sender_key, lid_row.sender_key
		FROM whatsmeow_sender_keys AS pn_row
		INNER JOIN whatsmeow_sender_keys AS lid_row
			ON lid_row.our_jid=pn_row.our_jid AND lid_row.chat_id=pn_row.chat_id AND lid_row.sender_id=replace(pn_row.sender_id, $2, $3)
		WHERE pn_row.our_jid=$1 AND pn_row.sender_id >= $4 AND pn_row.sender_id < $5
	`
)

const (
	maxMergedSessionStates   = 41 // libsignal keeps the current and 40 previous states
	maxMergedSenderKeyStates = 5
)

type pnMigrationConflict struct {
	Address, Chat string
	PN, LID       []byte
}

var pnMigrationConflictScanner = dbutil.ConvertRowFn[pnMigrationConflict](func(row dbutil.Scannable) (conflict pnMigrationConflict, err error) {
	err = row.Scan(&conflict.Address, &conflict.Chat, &conflict.PN, &conflict.LID)
	return
})

// keepReplacedStates adds the states that the migration is about to replace
// under the LID to the rows of the phone number. They come last, so that they
// are only used to read messages that need them.
func (s *SQLStore) keepReplacedStates(ctx context.Context, pnSignal, lidSignal, lower, upper string) error {
	merge := func(query string, save func(pnMigrationConflict) error) error {
		rows, err := s.db.Query(ctx, query, s.JID, pnSignal, lidSignal, lower, upper)
		conflicts, err := pnMigrationConflictScanner.NewRowIter(rows, err).AsList()
		if err != nil {
			return err
		}
		for _, conflict := range conflicts {
			if err = save(conflict); err != nil {
				return err
			}
		}
		return nil
	}
	err := merge(conflictingSessionsQuery, func(conflict pnMigrationConflict) error {
		return s.PutSession(ctx, conflict.Address, mergeSessions(conflict.PN, conflict.LID))
	})
	if err != nil {
		return fmt.Errorf("failed to merge sessions: %w", err)
	}
	err = merge(conflictingSenderKeysQuery, func(conflict pnMigrationConflict) error {
		return s.PutSenderKey(ctx, conflict.Chat, conflict.Address, mergeSenderKeys(conflict.PN, conflict.LID))
	})
	if err != nil {
		return fmt.Errorf("failed to merge sender keys: %w", err)
	}
	return nil
}

// readable returns whether load can read a record. Libsignal panics on some
// incomplete ones.
func readable(load func() error) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	return load() == nil
}

var errEmptyRecord = errors.New("record has no state")

// mergeSessions adds the states of other to a session record. If only one of
// them can be read, it returns that one.
func mergeSessions(raw, other []byte) []byte {
	serializer := store.SignalProtobufSerializer
	states := func(raw []byte) (states []*record.StateStructure) {
		if !readable(func() error {
			session, err := serializer.Session.Deserialize(raw)
			if err != nil {
				return err
			} else if _, err = record.NewSessionFromStructure(session, serializer.Session, serializer.State); err != nil {
				return err
			}
			states = append([]*record.StateStructure{session.SessionState}, session.PreviousStates...)
			return nil
		}) {
			return nil
		}
		return states
	}
	first, second := states(raw), states(other)
	if len(second) == 0 {
		return raw
	} else if len(first) == 0 {
		return other
	}
	merged := slices.Concat(first, second)
	if len(merged) > maxMergedSessionStates {
		merged = merged[:max(len(first), maxMergedSessionStates)]
	}
	return serializer.Session.Serialize(&record.SessionStructure{SessionState: merged[0], PreviousStates: merged[1:]})
}

// mergeSenderKeys is mergeSessions for sender key records. Libsignal only uses
// the first state with a key ID, so it keeps that of raw.
func mergeSenderKeys(raw, other []byte) []byte {
	serializer := store.SignalProtobufSerializer
	states := func(raw []byte) (states []*groupRecord.SenderKeyStateStructure) {
		if !readable(func() error {
			key, err := serializer.SenderKeyRecord.Deserialize(raw)
			if err != nil {
				return err
			} else if _, err = groupRecord.NewSenderKeyFromStruct(key, serializer.SenderKeyRecord, serializer.SenderKeyState); err != nil {
				return err
			} else if len(key.SenderKeyStates) == 0 {
				return errEmptyRecord
			}
			states = key.SenderKeyStates
			return nil
		}) {
			return nil
		}
		return states
	}
	merged, second := states(raw), states(other)
	if len(second) == 0 {
		return raw
	} else if len(merged) == 0 {
		return other
	}
	for _, state := range second {
		if len(merged) < maxMergedSenderKeyStates && !slices.ContainsFunc(merged, func(kept *groupRecord.SenderKeyStateStructure) bool {
			return kept.KeyID == state.KeyID
		}) {
			merged = append(merged, state)
		}
	}
	return serializer.SenderKeyRecord.Serialize(&groupRecord.SenderKeyStructure{SenderKeyStates: merged})
}
