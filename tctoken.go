// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

const (
	// tcTokenDefaultBucketDuration is the default duration of a single bucket in seconds (7 days).
	// Matches AB props tctoken_duration (865) and tctoken_duration_sender (996).
	tcTokenDefaultBucketDuration = 604800
	// tcTokenMaxBucketDuration is the maximum allowed bucket duration in seconds (180 days).
	// Matches WAWebTrustedContactsUtils.
	tcTokenMaxBucketDuration = 15552000
	// tcTokenDefaultNumBuckets is the default number of rolling buckets (4 = ~28-day window).
	// Matches AB props tctoken_num_buckets (909) and tctoken_num_buckets_sender (997).
	tcTokenDefaultNumBuckets = 4
	tcTokenDBPruneInterval   = 24 * time.Hour
	maxTCTokenSenderEntries  = 2048
)

// TCTokenConfig mirrors the WhatsApp Web AB props that control trusted-contact
// token lifetimes (WAWebTrustedContactsUtils):
//   - tctoken_duration (865) and tctoken_num_buckets (909) for received tokens
//   - tctoken_duration_sender (996) and tctoken_num_buckets_sender (997) for issued tokens
//
// Missing, zero, or negative values fall back to the WhatsApp Web defaults
// (604800s and 4 buckets). Durations above 15552000s (180 days) are capped at
// 15552000s.
//
// Known reports whether the connection's server AB props have been loaded.
// When Client.GetTCTokenConfig is set and returns Known == false, database
// pruning of expired tokens is deferred so tokens are not deleted under the
// 4-bucket default before longer server values are known.
type TCTokenConfig struct {
	// Duration is tctoken_duration (AB prop 865), in seconds, for received tokens.
	Duration int64
	// NumBuckets is tctoken_num_buckets (AB prop 909) for received tokens.
	NumBuckets int64
	// SenderDuration is tctoken_duration_sender (AB prop 996), in seconds, for issued tokens.
	SenderDuration int64
	// SenderNumBuckets is tctoken_num_buckets_sender (AB prop 997) for issued tokens.
	SenderNumBuckets int64
	// Known reports whether server AB props for this connection have been loaded.
	Known bool
}

// ParseTCTokenPropValue parses a raw string AB prop value into a positive int64.
// Missing, non-numeric, zero, or negative values return 0 so TCTokenConfig
// falls back to the WhatsApp Web defaults.
func ParseTCTokenPropValue(raw string) int64 {
	v, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil || v <= 0 {
		return 0
	}
	return v
}

func normalizeTCTokenDuration(d int64) int64 {
	if d <= 0 {
		return tcTokenDefaultBucketDuration
	}
	if d > tcTokenMaxBucketDuration {
		return tcTokenMaxBucketDuration
	}
	return d
}

func normalizeTCTokenNumBuckets(n int64) int64 {
	if n <= 0 {
		return tcTokenDefaultNumBuckets
	}
	return n
}

func tcTokenCutoffTimestamp(now time.Time, duration, numBuckets int64) time.Time {
	currentBucket := now.Unix() / duration
	cutoffBucket := currentBucket - (numBuckets - 1)
	return time.Unix(cutoffBucket*duration, 0)
}

func (c TCTokenConfig) receiverDuration() int64 {
	return normalizeTCTokenDuration(c.Duration)
}

func (c TCTokenConfig) receiverNumBuckets() int64 {
	return normalizeTCTokenNumBuckets(c.NumBuckets)
}

func (c TCTokenConfig) senderDuration() int64 {
	return normalizeTCTokenDuration(c.SenderDuration)
}

func (c TCTokenConfig) senderNumBuckets() int64 {
	return normalizeTCTokenNumBuckets(c.SenderNumBuckets)
}

func (c TCTokenConfig) receiverCutoff(now time.Time) time.Time {
	return tcTokenCutoffTimestamp(now, c.receiverDuration(), c.receiverNumBuckets())
}

func (c TCTokenConfig) senderCutoff(now time.Time) time.Time {
	return tcTokenCutoffTimestamp(now, c.senderDuration(), c.senderNumBuckets())
}

func (c TCTokenConfig) dbPruneCutoff(now time.Time) time.Time {
	recvCutoff := c.receiverCutoff(now)
	sendCutoff := c.senderCutoff(now)
	if sendCutoff.Before(recvCutoff) {
		return sendCutoff
	}
	return recvCutoff
}

func (cli *Client) tcTokenConfig() TCTokenConfig {
	if cli == nil || cli.GetTCTokenConfig == nil {
		return TCTokenConfig{Known: true}
	}
	return cli.GetTCTokenConfig()
}

func (cli *Client) isTCTokenExpired(timestamp time.Time) bool {
	if timestamp.IsZero() {
		return true
	}
	return timestamp.Before(cli.tcTokenConfig().receiverCutoff(time.Now()))
}

// shouldSendNewTCToken returns true when the current sender bucket is newer than the last issuance bucket.
func (cli *Client) shouldSendNewTCToken(senderTimestamp time.Time) bool {
	if senderTimestamp.IsZero() {
		return true
	}
	duration := cli.tcTokenConfig().senderDuration()
	now := time.Now().Unix()
	return now/duration > senderTimestamp.Unix()/duration
}

func shouldSendTCTokenInChatAction(jid types.JID) bool {
	jid = jid.ToNonAD()
	return (jid.Server == types.DefaultUserServer || jid.Server == types.HiddenUserServer) &&
		jid.User != types.PSAJID.User &&
		!jid.IsBot()
}

func (cli *Client) resolveTCTokenStorageLID(ctx context.Context, jid types.JID) types.JID {
	storageJID := jid.ToNonAD()
	if storageJID.Server != types.DefaultUserServer {
		return storageJID
	}
	lid, err := cli.Store.LIDs.GetLIDForPN(ctx, storageJID)
	if err != nil {
		cli.Log.Debugf("Failed to resolve LID for tctoken JID %s: %v", storageJID, err)
		return storageJID
	}
	if lid.IsEmpty() {
		return storageJID
	}
	return lid.ToNonAD()
}

// getTCTokenSenderTS reads the in-memory sender timestamp for a JID.
func (cli *Client) getTCTokenSenderTS(jid types.JID) time.Time {
	cli.tcTokenSenderTSLock.Lock()
	defer cli.tcTokenSenderTSLock.Unlock()

	return cli.tcTokenSenderTS[jid.ToNonAD()]
}

func (cli *Client) validateAndSetTCTokenSenderTS(jid types.JID, storedSenderTimestamp time.Time) bool {
	cli.tcTokenSenderTSLock.Lock()
	defer cli.tcTokenSenderTSLock.Unlock()

	key := jid.ToNonAD()
	if _, ok := cli.tcTokenSenderTS[key]; ok {
		return true
	}
	if storedSenderTimestamp.IsZero() || storedSenderTimestamp.Before(cli.tcTokenConfig().senderCutoff(time.Now())) {
		return false
	}
	cli.unlockedCleanupTCTokenSenderTSMap()
	putBoundedCache(ensureMap(&cli.tcTokenSenderTS), key, storedSenderTimestamp, maxTCTokenSenderEntries)
	return true
}

// setTCTokenSenderTS writes the in-memory sender timestamp for a JID.
func (cli *Client) setTCTokenSenderTS(jid types.JID, ts time.Time) {
	cli.tcTokenSenderTSLock.Lock()
	defer cli.tcTokenSenderTSLock.Unlock()

	cli.unlockedCleanupTCTokenSenderTSMap()
	putBoundedCache(ensureMap(&cli.tcTokenSenderTS), jid.ToNonAD(), ts, maxTCTokenSenderEntries)
}

func (cli *Client) unlockedCleanupTCTokenSenderTSMap() {
	cfg := cli.tcTokenConfig()
	if !cfg.Known {
		return
	}
	if time.Since(cli.lastTCTokenSenderTSCleanup) < time.Duration(cfg.senderDuration())*time.Second {
		return
	}
	now := time.Now()
	cli.lastTCTokenSenderTSCleanup = now
	cutoffTimestamp := cfg.senderCutoff(now)
	for jid, ts := range cli.tcTokenSenderTS {
		if ts.Before(cutoffTimestamp) {
			delete(cli.tcTokenSenderTS, jid)
		}
	}
}

// ensureTCToken returns a stored non-expired tctoken for the given JID, if available.
func (cli *Client) ensureTCToken(ctx context.Context, jid types.JID) (token []byte, err error) {
	if cli.getOwnID().IsEmpty() {
		return nil, ErrNotLoggedIn
	}
	cli.deleteExpiredPrivacyTokens()
	storageJID := cli.resolveTCTokenStorageLID(ctx, jid)
	existing, err := cli.Store.PrivacyTokens.GetPrivacyToken(ctx, storageJID)
	if err != nil {
		return nil, fmt.Errorf("failed to get privacy token: %w", err)
	}
	if existing == nil {
		return nil, nil
	}
	cli.validateAndSetTCTokenSenderTS(storageJID, existing.SenderTimestamp)
	if len(existing.Token) > 0 && !cli.isTCTokenExpired(existing.Timestamp) {
		return existing.Token, nil
	}
	return nil, nil
}

func (cli *Client) deleteExpiredPrivacyTokens() {
	cfg := cli.tcTokenConfig()
	if !cfg.Known {
		return
	}
	if !cli.tcTokenDBPruneLock.TryLock() {
		return
	}
	if time.Since(cli.lastTCTokenDBPrune) < tcTokenDBPruneInterval {
		cli.tcTokenDBPruneLock.Unlock()
		return
	}
	now := time.Now()
	cli.lastTCTokenDBPrune = now
	cutoff := cfg.dbPruneCutoff(now)
	go func() {
		defer cli.tcTokenDBPruneLock.Unlock()
		deleted, err := cli.Store.PrivacyTokens.DeleteExpiredPrivacyTokens(cli.BackgroundEventCtx, cutoff)
		if err != nil {
			cli.Log.Warnf("Failed to remove expired tctokens from DB: %v", err)
		} else if deleted > 0 {
			cli.Log.Debugf("Removed %d expired tctokens from DB", deleted)
		}
	}()
}

// Only called when a bucket boundary has been crossed since the last issuance.
func (cli *Client) issuePrivacyTokenAndSave(jid types.JID, senderTimestamp time.Time) {
	ctx := cli.BackgroundEventCtx
	storageJID := jid.ToNonAD()
	_, err := cli.issuePrivacyToken(ctx, storageJID, senderTimestamp)
	if err != nil {
		cli.Log.Errorf("Failed to issue privacy token for %s: %v", jid, err)
		return
	}
	cli.setTCTokenSenderTS(storageJID, senderTimestamp)
	// TODO replace with an UPDATE call instead of get+put
	existing, err := cli.Store.PrivacyTokens.GetPrivacyToken(ctx, storageJID)
	if err != nil {
		cli.Log.Errorf("Failed to load tctoken while persisting sender timestamp for %s: %v", jid, err)
		return
	}
	if existing == nil || len(existing.Token) == 0 {
		return
	}
	existing.SenderTimestamp = senderTimestamp
	if err = cli.Store.PrivacyTokens.PutPrivacyTokens(ctx, *existing); err != nil {
		cli.Log.Errorf("Failed to persist privacy token sender timestamp for %s: %v", jid, err)
	}
}

// issuePrivacyToken sends an IQ to the server to issue a privacy token for the given JID.
func (cli *Client) issuePrivacyToken(ctx context.Context, jid types.JID, timestamp time.Time) (*waBinary.Node, error) {
	return cli.sendIQ(ctx, infoQuery{
		Namespace: "privacy",
		Type:      iqSet,
		To:        types.ServerJID,
		Content: []waBinary.Node{{
			Tag: "tokens",
			Content: []waBinary.Node{{
				Tag: "token",
				Attrs: waBinary.Attrs{
					"jid":  jid.ToNonAD(),
					"t":    fmt.Sprintf("%d", timestamp.Unix()),
					"type": "trusted_contact",
				},
			}},
		}},
	})
}
