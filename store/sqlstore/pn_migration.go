// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package sqlstore

import (
	"context"
	"fmt"

	"go.mau.fi/util/dbutil"

	groupRecord "github.com/polymorfa/libsignal-protocol-go/groups/state/record"
	"github.com/polymorfa/libsignal-protocol-go/state/record"

	"github.com/polymorfa/hypermeow/store"
)

// Rows that exist under both the phone number and the LID. Nothing tells which
// one is newer, so MigratePNToLID keeps the states of both.
const (
	conflictingSessionsQuery = `
		SELECT lid_row.their_id, '', lid_row.session, pn_row.session
		FROM whatsmeow_sessions AS pn_row
		INNER JOIN whatsmeow_sessions AS lid_row
			ON lid_row.our_jid=pn_row.our_jid AND lid_row.their_id=replace(pn_row.their_id, $2, $3)
		WHERE pn_row.our_jid=$1 AND pn_row.their_id >= $4 AND pn_row.their_id < $5
	`
	conflictingSenderKeysQuery = `
		SELECT lid_row.sender_id, lid_row.chat_id, lid_row.sender_key, pn_row.sender_key
		FROM whatsmeow_sender_keys AS pn_row
		INNER JOIN whatsmeow_sender_keys AS lid_row
			ON lid_row.our_jid=pn_row.our_jid AND lid_row.chat_id=pn_row.chat_id AND lid_row.sender_id=replace(pn_row.sender_id, $2, $3)
		WHERE pn_row.our_jid=$1 AND pn_row.sender_id >= $4 AND pn_row.sender_id < $5
	`
	// An identity that differs is forgotten under both. The next message sets it.
	deleteConflictingIdentityKeysQuery = `
		DELETE FROM whatsmeow_identity_keys
		WHERE our_jid=$1 AND their_id IN (
			SELECT pn_row.their_id
			FROM whatsmeow_identity_keys AS pn_row
			INNER JOIN whatsmeow_identity_keys AS lid_row
				ON lid_row.our_jid=pn_row.our_jid AND lid_row.their_id=replace(pn_row.their_id, $2, $3)
			WHERE pn_row.our_jid=$1 AND pn_row.their_id >= $4 AND pn_row.their_id < $5 AND pn_row.identity<>lid_row.identity
			UNION
			SELECT lid_row.their_id
			FROM whatsmeow_identity_keys AS pn_row
			INNER JOIN whatsmeow_identity_keys AS lid_row
				ON lid_row.our_jid=pn_row.our_jid AND lid_row.their_id=replace(pn_row.their_id, $2, $3)
			WHERE pn_row.our_jid=$1 AND pn_row.their_id >= $4 AND pn_row.their_id < $5 AND pn_row.identity<>lid_row.identity
		)
	`
)

const (
	maxMergedSessionStates   = 41 // libsignal keeps the current and 40 previous states
	maxMergedSenderKeyStates = 5
)

type pnMigrationConflict struct {
	Address, Chat string
	LID, PN       []byte
}

var pnMigrationConflictScanner = dbutil.ConvertRowFn[pnMigrationConflict](func(row dbutil.Scannable) (conflict pnMigrationConflict, err error) {
	err = row.Scan(&conflict.Address, &conflict.Chat, &conflict.LID, &conflict.PN)
	return
})

// mergeMigrationConflicts stores the states of both rows under the LID wherever
// the migration would find one there. The state of the LID stays the current one.
func (s *SQLStore) mergeMigrationConflicts(ctx context.Context, pnSignal, lidSignal, lower, upper string) error {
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
		return s.PutSession(ctx, conflict.Address, mergeSessions(conflict.LID, conflict.PN))
	})
	if err != nil {
		return fmt.Errorf("failed to merge sessions: %w", err)
	}
	err = merge(conflictingSenderKeysQuery, func(conflict pnMigrationConflict) error {
		return s.PutSenderKey(ctx, conflict.Chat, conflict.Address, mergeSenderKeys(conflict.LID, conflict.PN))
	})
	if err != nil {
		return fmt.Errorf("failed to merge sender keys: %w", err)
	}
	if _, err = s.db.Exec(ctx, deleteConflictingIdentityKeysQuery, s.JID, pnSignal, lidSignal, lower, upper); err != nil {
		return fmt.Errorf("failed to delete conflicting identity keys: %w", err)
	}
	return nil
}

// mergeSessions returns a session record that can read the messages of both.
func mergeSessions(first, second []byte) []byte {
	serializer := store.SignalProtobufSerializer.Session
	states := func(raw []byte) []*record.StateStructure {
		session, err := serializer.Deserialize(raw)
		if err != nil || session == nil || session.SessionState == nil {
			return nil
		}
		return append([]*record.StateStructure{session.SessionState}, session.PreviousStates...)
	}
	firstStates, secondStates := states(first), states(second)
	if len(firstStates) == 0 {
		return second
	} else if len(secondStates) == 0 {
		return first
	}
	merged := alternate(firstStates, secondStates, maxMergedSessionStates)
	return serializer.Serialize(&record.SessionStructure{SessionState: merged[0], PreviousStates: merged[1:]})
}

// mergeSenderKeys returns a sender key record that can read the messages of both.
func mergeSenderKeys(first, second []byte) []byte {
	serializer := store.SignalProtobufSerializer.SenderKeyRecord
	states := func(raw []byte) []*groupRecord.SenderKeyStateStructure {
		key, err := serializer.Deserialize(raw)
		if err != nil || key == nil {
			return nil
		}
		return key.SenderKeyStates
	}
	firstStates, secondStates := states(first), states(second)
	if len(firstStates) == 0 {
		return second
	} else if len(secondStates) == 0 {
		return first
	}
	return serializer.Serialize(&groupRecord.SenderKeyStructure{
		SenderKeyStates: alternate(firstStates, secondStates, maxMergedSenderKeyStates),
	})
}

// alternate returns up to limit items of first and second in turn.
func alternate[T any](first, second []T, limit int) []T {
	merged := make([]T, 0, min(limit, len(first)+len(second)))
	for i := 0; i < max(len(first), len(second)); i++ {
		for _, list := range [][]T{first, second} {
			if i < len(list) && len(merged) < limit {
				merged = append(merged, list[i])
			}
		}
	}
	return merged
}
