// Copyright (c) 2022 Tulir Asokan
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

	"github.com/polymorfa/libsignal-protocol-go/ecc"
	groupRecord "github.com/polymorfa/libsignal-protocol-go/groups/state/record"
	"github.com/polymorfa/libsignal-protocol-go/keys/identity"
	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/serialize"
	"github.com/polymorfa/libsignal-protocol-go/state/record"
	"github.com/polymorfa/libsignal-protocol-go/state/store"

	"github.com/polymorfa/hypermeow/types"
)

var SignalProtobufSerializer = serialize.NewProtoBufSerializer()

var ErrUnsupportedSignalStoreOperation = errors.New("signal store operation is not supported by the WhatsApp device store")

// ErrSignalStorage means the session or identity store failed, as opposed to a
// session that is missing or can not be used.
var ErrSignalStorage = errors.New("signal store failed")

var _ store.SignalProtocol = (*Device)(nil)

// errRemoteKeys explains a local Signal operation reached on a device whose
// private keys are remote. Reaching it is a programming error.
const errRemoteKeys = "whatsmeow: local Signal operation on a device with remote keys"

func (device *Device) GetIdentityKeyPair() *identity.KeyPair {
	if device.RemoteKeys {
		panic(errRemoteKeys + ": identity key")
	}
	return identity.NewKeyPair(
		identity.NewKey(ecc.NewDjbECPublicKey(*device.IdentityKey.Pub)),
		ecc.NewDjbECPrivateKey(*device.IdentityKey.Priv),
	)
}

func (device *Device) GetLocalRegistrationID() uint32 {
	return device.RegistrationID
}

func (device *Device) SaveIdentity(ctx context.Context, address *protocol.SignalAddress, identityKey *identity.Key) error {
	addrString := address.String()
	err := device.Identities.PutIdentity(ctx, addrString, identityKey.PublicKey().PublicKey())
	if err != nil {
		return fmt.Errorf("%w: failed to save identity of %s: %w", ErrSignalStorage, addrString, err)
	}
	return nil
}

func (device *Device) IsTrustedIdentity(ctx context.Context, address *protocol.SignalAddress, identityKey *identity.Key) (bool, error) {
	addrString := address.String()
	isTrusted, err := device.Identities.IsTrustedIdentity(ctx, addrString, identityKey.PublicKey().PublicKey())
	if err != nil {
		return false, fmt.Errorf("%w: failed to check if %s's identity is trusted: %w", ErrSignalStorage, addrString, err)
	}
	return isTrusted, nil
}

func (device *Device) LoadPreKey(ctx context.Context, id uint32) (*record.PreKey, error) {
	preKey, err := device.PreKeys.GetPreKey(ctx, id)
	if err != nil {
		return nil, fmt.Errorf("failed to load prekey %d: %w", id, err)
	}
	if preKey == nil {
		return nil, nil
	}
	return record.NewPreKey(preKey.KeyID, ecc.NewECKeyPair(
		ecc.NewDjbECPublicKey(*preKey.Pub),
		ecc.NewDjbECPrivateKey(*preKey.Priv),
	), nil), nil
}

func (device *Device) RemovePreKey(ctx context.Context, id uint32) error {
	err := device.PreKeys.RemovePreKey(ctx, id)
	if err != nil {
		return fmt.Errorf("failed to remove prekey %d: %w", id, err)
	}
	return nil
}

func (device *Device) StorePreKey(ctx context.Context, preKeyID uint32, preKeyRecord *record.PreKey) error {
	return fmt.Errorf("StorePreKey: %w", ErrUnsupportedSignalStoreOperation)
}

func (device *Device) ContainsPreKey(ctx context.Context, preKeyID uint32) (bool, error) {
	preKey, err := device.PreKeys.GetPreKey(ctx, preKeyID)
	if err != nil {
		return false, fmt.Errorf("failed to check prekey %d: %w", preKeyID, err)
	}
	return preKey != nil, nil
}

func (device *Device) LoadSession(ctx context.Context, address *protocol.SignalAddress) (*record.Session, error) {
	var sess *record.Session
	err := device.WithSessionStateLock(ctx, func(ctx context.Context) (err error) {
		sess, err = device.loadSession(ctx, address)
		return
	})
	return sess, err
}

func (device *Device) loadSession(ctx context.Context, address *protocol.SignalAddress) (*record.Session, error) {
	addrString := SignalSessionAddress(ctx, address.String())
	if err := device.checkCachedSession(ctx, addrString); err != nil {
		return nil, err
	}
	if cache := getSessionCache(ctx, device); cache != nil {
		item, err := device.cachedSession(ctx, cache, addrString)
		return item.Record, err
	}

	var sess *record.Session
	var invalid error
	err := device.readSession(ctx, addrString, func(rawSess []byte) error {
		sess, invalid = record.NewSessionFromBytes(rawSess, SignalProtobufSerializer.Session, SignalProtobufSerializer.State)
		return nil
	})
	if err != nil {
		return nil, err
	} else if invalid != nil {
		return nil, fmt.Errorf("failed to deserialize session with %s: %w", addrString, invalid)
	} else if sess == nil {
		return record.NewSession(SignalProtobufSerializer.Session, SignalProtobufSerializer.State), nil
	}
	return sess, nil
}

// readSession calls load with the session stored at address, if there is one.
func (device *Device) readSession(ctx context.Context, address string, load func([]byte) error) (err error) {
	if loader, ok := device.Sessions.(sessionLoader); ok {
		_, err = loader.IterateSession(ctx, address, load)
	} else {
		var rawSess []byte
		if rawSess, err = device.Sessions.GetSession(ctx, address); err == nil && rawSess != nil {
			err = load(rawSess)
		}
	}
	if err != nil {
		return fmt.Errorf("%w: failed to load session with %s: %w", ErrSignalStorage, address, err)
	}
	return nil
}

func (device *Device) GetSubDeviceSessions(ctx context.Context, name string) ([]uint32, error) {
	return nil, fmt.Errorf("GetSubDeviceSessions: %w", ErrUnsupportedSignalStoreOperation)
}

func (device *Device) StoreSession(ctx context.Context, address *protocol.SignalAddress, record *record.Session) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		return device.storeSession(ctx, address, record)
	})
}

func (device *Device) storeSession(ctx context.Context, address *protocol.SignalAddress, record *record.Session) error {
	addrString := SignalSessionAddress(ctx, address.String())
	if err := device.checkCachedSession(ctx, addrString); err != nil {
		return err
	}
	if putCachedSession(ctx, device, addrString, record) {
		return nil
	}

	device.sessionChanging(ctx, addrString)
	err := device.Sessions.PutSession(ctx, addrString, record.Serialize())
	if err != nil {
		return fmt.Errorf("%w: failed to store session with %s: %w", ErrSignalStorage, addrString, err)
	}
	return nil
}

func (device *Device) ContainsSession(ctx context.Context, remoteAddress *protocol.SignalAddress) (bool, error) {
	var found bool
	err := device.WithSessionStateLock(ctx, func(ctx context.Context) (err error) {
		found, err = device.containsSession(ctx, remoteAddress)
		return
	})
	return found, err
}

func (device *Device) containsSession(ctx context.Context, remoteAddress *protocol.SignalAddress) (bool, error) {
	addrString := SignalSessionAddress(ctx, remoteAddress.String())
	if err := device.checkCachedSession(ctx, addrString); err != nil {
		return false, err
	}
	if cache := getSessionCache(ctx, device); cache != nil {
		item, err := device.cachedSession(ctx, cache, addrString)
		return item.Found, err
	}
	hasSession, err := device.Sessions.HasSession(ctx, addrString)
	if err != nil {
		return false, fmt.Errorf("%w: failed to check if store has session for %s: %w", ErrSignalStorage, addrString, err)
	}
	return hasSession, nil
}

func (device *Device) DeleteSession(ctx context.Context, remoteAddress *protocol.SignalAddress) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		addrString := SignalSessionAddress(ctx, remoteAddress.String())
		if _, pending := device.sessionResetPending[addrString]; pending {
			if err := device.retrySessionResetDeletion(ctx, addrString); err != nil {
				return errors.Join(ErrSessionCacheInvalidated, err)
			}
			return nil
		}
		device.sessionChanging(ctx, addrString)
		if err := device.Sessions.DeleteSession(ctx, addrString); err != nil {
			return fmt.Errorf("%w: failed to delete session with %s: %w", ErrSignalStorage, addrString, err)
		}
		if cache := getSessionCache(ctx, device); cache != nil {
			if item, ok := cache.Get(addrString); ok {
				cache.forget(addrString, item.Generation)
			}
		}
		return nil
	})
}

// DeleteUserIdentitiesAndSessions deletes the sessions and then the identities
// of all devices of the given Signal users. A send in progress does not store
// the deleted sessions again; it encrypts again for the devices it used them
// for, with new prekeys. If the store fails, the sessions of that user can not
// be used until a later use or ReconcileSessionResets has deleted them. It
// returns ErrSessionTransaction in a transaction, which could still bring them back.
func (device *Device) DeleteUserIdentitiesAndSessions(ctx context.Context, users ...string) error {
	if device.sessionTransactionActive(ctx) {
		return ErrSessionTransaction
	}
	return device.WithSessionStateLock(ctx, func(ctx context.Context) (err error) {
		for _, user := range users {
			key := user + ":"
			device.userSessionsChanging(key, true)
			if deleteErr := device.deleteUser(ctx, key); deleteErr != nil {
				err = errors.Join(err, fmt.Errorf("failed to delete sessions and identities of %s: %w", user, deleteErr))
			}
		}
		return err
	})
}

// deleteUser records the deletion as pending until the store confirms it.
func (device *Device) deleteUser(ctx context.Context, userKey string) error {
	if err := device.makeRoomForSessionReset(ctx, []string{userKey}); err != nil {
		if deleteErr := device.deletePending(ctx, userKey); deleteErr != nil {
			return errors.Join(err, deleteErr)
		}
		return nil
	}
	if _, pending := device.sessionResetPending[userKey]; !pending {
		if device.sessionResetPending == nil {
			device.sessionResetPending = make(map[string]pendingSessionReset)
		}
		device.sessionResetPending[userKey] = pendingSessionReset{failed: true}
	}
	return device.retrySessionResetDeletion(ctx, userKey)
}

// pnMigrationChecker is implemented by session stores that know without a query
// that MigratePNToLID has nothing to do.
type pnMigrationChecker interface {
	NeedsPNMigration(pn types.JID) bool
}

// MigratePNToLID moves the sessions of a phone number to its LID. A send in
// progress reads them again there. It returns ErrSessionTransaction in a
// transaction: that may hold store locks which session work waits for while it
// holds the session state lock.
func (device *Device) MigratePNToLID(ctx context.Context, pn, lid types.JID) error {
	if checker, ok := device.Sessions.(pnMigrationChecker); ok && !checker.NeedsPNMigration(pn) {
		return nil
	} else if device.sessionTransactionActive(ctx) {
		return ErrSessionTransaction
	}
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		pnKey, lidKey := pn.SignalAddressUser()+":", lid.SignalAddressUser()+":"
		device.userSessionsChanging(pnKey, false)
		device.userSessionsChanging(lidKey, false)
		// Nothing would mark a session under the LID that should be gone, and a
		// deletion pending under the LID would delete the one that moves there.
		for key := range device.sessionResetPending {
			if !strings.HasPrefix(key, pnKey) && !strings.HasPrefix(key, lidKey) {
				continue
			}
			if err := device.retrySessionResetDeletion(ctx, key); err != nil {
				return fmt.Errorf("failed to delete session %s before the migration: %w", key, err)
			}
		}
		if err := device.Sessions.MigratePNToLID(ctx, pn, lid); err != nil {
			return fmt.Errorf("%w: failed to move sessions from %s to %s: %w", ErrSignalStorage, pn, lid, err)
		}
		return nil
	})
}

type pendingSessionReset struct {
	active int
	failed bool
}

func (device *Device) finishSessionResetDeletion(key string, err error) {
	state := device.sessionResetPending[key]
	state.active--
	state.failed = err != nil
	if state.active == 0 && !state.failed {
		delete(device.sessionResetPending, key)
	} else {
		device.sessionResetPending[key] = state
	}
}

// Retries also reserve their key: a nested callback must not reconcile the
// backend operation that is currently producing its result.
func (device *Device) retrySessionResetDeletion(ctx context.Context, key string) error {
	state, found := device.sessionResetPending[key]
	if !found {
		return nil
	}
	if state.active > 0 || device.sessionTransactionActive(ctx) {
		return ErrSessionCacheInvalidated
	}
	state.active++
	device.sessionResetPending[key] = state
	err := device.deletePending(ctx, key)
	device.finishSessionResetDeletion(key, err)
	return err
}

// deletePending deletes the session at key, or for a sessionUserKey everything
// of that user. The identities go last, so that they bind sessions that survive.
func (device *Device) deletePending(ctx context.Context, key string) error {
	user, isUser := strings.CutSuffix(key, ":")
	var err error
	if !isUser {
		err = device.Sessions.DeleteSession(ctx, key)
	} else if err = device.Sessions.DeleteAllSessions(ctx, user); err == nil {
		err = device.Identities.DeleteAllIdentities(ctx, user)
	}
	if err != nil {
		return fmt.Errorf("%w: %w", ErrSignalStorage, err)
	}
	return nil
}

// The caller holds the guard; known failed keys may recover without a worker
// or an operator command, but no row is accepted before confirmed deletion.
func (device *Device) reconcilePendingSession(ctx context.Context, address string) error {
	if len(device.sessionResetPending) == 0 {
		return nil
	}
	for _, key := range []string{sessionUserKey(address), address} {
		if err := device.retrySessionResetDeletion(ctx, key); err != nil {
			return errors.Join(ErrSessionCacheInvalidated, fmt.Errorf("failed to reconcile session with %s: %w", key, err))
		}
	}
	return nil
}

// PrepareIdentitySessions reconciles pending deletions for every pairwise scope.
// Keep the session guard held when entering a subsequent decryption transaction.
func (device *Device) PrepareIdentitySessions(ctx context.Context, address *protocol.SignalAddress) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		for _, key := range signalSessionScopeKeys(address.String()) {
			if err := device.checkCachedSession(ctx, key); err != nil {
				return err
			}
		}
		return nil
	})
}

// DeleteIdentityAndSessions removes every session scope before their identity.
// If session deletion fails, retaining the identity keeps surviving rows bound
// to the same key even when this Device's in-memory pending set is lost.
func (device *Device) DeleteIdentityAndSessions(ctx context.Context, address *protocol.SignalAddress) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		if err := device.DeleteSessionsForIdentity(ctx, address); err != nil {
			return err
		}
		if err := device.Identities.DeleteIdentity(ctx, address.String()); err != nil {
			return fmt.Errorf("%w: failed to delete identity: %w", ErrSessionCacheInvalidated, err)
		}
		return nil
	})
}

// ReconcileSessionResets retries every tracked failed deletion. A key becomes
// usable only after its backend confirms deletion; failures remain pending.
func (device *Device) ReconcileSessionResets(ctx context.Context) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		var retryErr error
		activeReset := false
		for key, state := range device.sessionResetPending {
			if state.active > 0 {
				activeReset = true
				continue
			}
			if err := ctx.Err(); err != nil {
				return errors.Join(ErrSessionCacheInvalidated, retryErr, err)
			}
			if err := device.retrySessionResetDeletion(ctx, key); err != nil {
				retryErr = errors.Join(retryErr, fmt.Errorf("failed to reconcile session with %s: %w", key, err))
			}
		}
		if retryErr != nil || activeReset {
			return errors.Join(ErrSessionCacheInvalidated, retryErr)
		}
		return nil
	})
}

// makeRoomForSessionReset runs under the guard. Retry at most one deletion per
// requested key here; the explicit reconciliation method can retry the full set.
func (device *Device) makeRoomForSessionReset(ctx context.Context, keys []string) error {
	fits := func() bool {
		needed := len(device.sessionResetPending)
		for _, key := range keys {
			if _, pending := device.sessionResetPending[key]; !pending {
				needed++
			}
		}
		return needed <= maxSessionResetAddresses
	}
	if fits() {
		return nil
	}
	var retryErr error
	attempts := 0
	for key, state := range device.sessionResetPending {
		if state.active > 0 {
			continue
		}
		if slices.Contains(keys, key) {
			continue
		}
		if attempts >= len(keys) {
			break
		}
		attempts++
		if err := device.retrySessionResetDeletion(ctx, key); err != nil {
			retryErr = errors.Join(retryErr, err)
		}
		if fits() {
			return nil
		}
	}
	return errors.Join(ErrSessionCacheInvalidated, retryErr)
}

// DeleteSessionsForIdentity removes every scope before replacing an identity.
// Prefer DeleteIdentityAndSessions when the shared identity must also be removed.
func (device *Device) DeleteSessionsForIdentity(ctx context.Context, remoteAddress *protocol.SignalAddress) error {
	return device.WithSessionStateLock(ctx, func(ctx context.Context) error {
		keys := signalSessionScopeKeys(remoteAddress.String())
		if device.sessionTransactionActive(ctx) {
			for _, key := range append(keys, sessionUserKey(keys[0])) {
				if _, pending := device.sessionResetPending[key]; pending {
					return ErrSessionCacheInvalidated
				}
			}
		}
		// Never begin a reset whose possible failures cannot all be retained.
		if err := device.makeRoomForSessionReset(ctx, keys); err != nil {
			return err
		}
		device.sessionResetEpoch++
		if device.sessionResetAddresses == nil {
			device.sessionResetAddresses = make(map[string]uint64)
		}
		if len(device.sessionResetAddresses)+len(keys) > maxSessionResetAddresses {
			device.sessionResetFloor = device.sessionResetEpoch
			clear(device.sessionResetAddresses)
		}
		if device.sessionResetPending == nil {
			device.sessionResetPending = make(map[string]pendingSessionReset)
		}
		for _, key := range keys {
			device.sessionResetAddresses[key] = device.sessionResetEpoch
			state := device.sessionResetPending[key]
			state.active++
			device.sessionResetPending[key] = state
		}
		var deleteErr error
		for _, key := range keys {
			err := device.Sessions.DeleteSession(ctx, key)
			device.finishSessionResetDeletion(key, err)
			if err != nil {
				deleteErr = errors.Join(deleteErr, fmt.Errorf("failed to delete session with %s: %w", key, err))
			}
		}
		if deleteErr != nil {
			return errors.Join(ErrSessionCacheInvalidated, deleteErr)
		}
		if cache := getSessionCache(ctx, device); cache != nil {
			for _, key := range keys {
				cache.forget(key, device.sessionResetEpoch)
			}
		}
		return nil
	})
}

func (device *Device) DeleteAllSessions(ctx context.Context) error {
	return fmt.Errorf("DeleteAllSessions: %w", ErrUnsupportedSignalStoreOperation)
}

func (device *Device) LoadSignedPreKey(ctx context.Context, signedPreKeyID uint32) (*record.SignedPreKey, error) {
	if device.SignedPreKey == nil {
		return nil, nil
	}
	if signedPreKeyID == device.SignedPreKey.KeyID {
		if device.RemoteKeys {
			panic(errRemoteKeys + ": signed prekey")
		}
		return record.NewSignedPreKey(signedPreKeyID, 0, ecc.NewECKeyPair(
			ecc.NewDjbECPublicKey(*device.SignedPreKey.Pub),
			ecc.NewDjbECPrivateKey(*device.SignedPreKey.Priv),
		), *device.SignedPreKey.Signature, nil), nil
	}
	return nil, nil
}

func (device *Device) LoadSignedPreKeys(ctx context.Context) ([]*record.SignedPreKey, error) {
	if device.SignedPreKey == nil {
		return nil, nil
	}
	preKey, err := device.LoadSignedPreKey(ctx, device.SignedPreKey.KeyID)
	if err != nil || preKey == nil {
		return nil, err
	}
	return []*record.SignedPreKey{preKey}, nil
}

func (device *Device) StoreSignedPreKey(ctx context.Context, signedPreKeyID uint32, record *record.SignedPreKey) error {
	return fmt.Errorf("StoreSignedPreKey: %w", ErrUnsupportedSignalStoreOperation)
}

func (device *Device) ContainsSignedPreKey(ctx context.Context, signedPreKeyID uint32) (bool, error) {
	return device.SignedPreKey != nil && signedPreKeyID == device.SignedPreKey.KeyID, nil
}

func (device *Device) RemoveSignedPreKey(ctx context.Context, signedPreKeyID uint32) error {
	return fmt.Errorf("RemoveSignedPreKey: %w", ErrUnsupportedSignalStoreOperation)
}

func (device *Device) StoreSenderKey(ctx context.Context, senderKeyName *protocol.SenderKeyName, keyRecord *groupRecord.SenderKey) error {
	groupID := senderKeyName.GroupID()
	senderString := senderKeyName.Sender().String()
	err := device.SenderKeys.PutSenderKey(ctx, groupID, senderString, keyRecord.Serialize())
	if err != nil {
		return fmt.Errorf("failed to store sender key from %s for %s: %w", senderString, groupID, err)
	}
	return nil
}

func (device *Device) LoadSenderKey(ctx context.Context, senderKeyName *protocol.SenderKeyName) (*groupRecord.SenderKey, error) {
	groupID := senderKeyName.GroupID()
	senderString := senderKeyName.Sender().String()
	rawKey, err := device.SenderKeys.GetSenderKey(ctx, groupID, senderString)
	if err != nil {
		return nil, fmt.Errorf("failed to load sender key from %s for %s: %w", senderString, groupID, err)
	}
	if rawKey == nil {
		return groupRecord.NewSenderKey(SignalProtobufSerializer.SenderKeyRecord, SignalProtobufSerializer.SenderKeyState), nil
	}
	key, err := groupRecord.NewSenderKeyFromBytes(rawKey, SignalProtobufSerializer.SenderKeyRecord, SignalProtobufSerializer.SenderKeyState)
	if err != nil {
		return nil, fmt.Errorf("failed to deserialize sender key from %s for %s: %w", senderString, groupID, err)
	}
	return key, nil
}
