// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type tcTokenTestStore struct {
	*store.NoopStore
	mu           sync.Mutex
	tokens       map[string]*store.PrivacyToken
	deleteCh     chan time.Time
	deleteCalls  int
	lastCutoff   time.Time
	deletedCount int64
}

func newTCTokenTestStore() *tcTokenTestStore {
	return &tcTokenTestStore{
		NoopStore: &store.NoopStore{},
		tokens:    make(map[string]*store.PrivacyToken),
		deleteCh:  make(chan time.Time, 8),
	}
}

func (s *tcTokenTestStore) GetPrivacyToken(_ context.Context, user types.JID) (*store.PrivacyToken, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tok := s.tokens[user.ToNonAD().String()]
	if tok == nil {
		return nil, nil
	}
	cp := *tok
	return &cp, nil
}

func (s *tcTokenTestStore) DeleteExpiredPrivacyTokens(_ context.Context, cutoff time.Time) (int64, error) {
	s.mu.Lock()
	s.deleteCalls++
	s.lastCutoff = cutoff
	var deleted int64
	for k, tok := range s.tokens {
		if tok.Timestamp.Before(cutoff) {
			delete(s.tokens, k)
			deleted++
		}
	}
	s.deletedCount += deleted
	s.mu.Unlock()
	s.deleteCh <- cutoff
	return deleted, nil
}

func newTCTokenTestClient(ts *tcTokenTestStore) *Client {
	ownJID := types.NewJID("15550000000", types.DefaultUserServer)
	device := &store.Device{
		ID:            &ownJID,
		LIDs:          ts,
		PrivacyTokens: ts,
	}
	return NewClient(device, waLog.Noop)
}

func TestParseTCTokenPropValueAndNormalization(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int64
	}{
		{"", 0},
		{"   ", 0},
		{"0", 0},
		{"-1", 0},
		{"-604800", 0},
		{"not-a-number", 0},
		{"12.5", 0},
		{"26", 26},
		{" 604800 ", 604800},
	} {
		if got := ParseTCTokenPropValue(tc.raw); got != tc.want {
			t.Errorf("ParseTCTokenPropValue(%q) = %d, want %d", tc.raw, got, tc.want)
		}
	}

	// Missing, zero, negative, and non-numeric values fall back to defaults.
	cfg := TCTokenConfig{
		Duration:         ParseTCTokenPropValue("abc"),
		NumBuckets:       -3,
		SenderDuration:   0,
		SenderNumBuckets: ParseTCTokenPropValue("-5"),
		Known:            true,
	}
	if got := cfg.receiverDuration(); got != tcTokenDefaultBucketDuration {
		t.Fatalf("receiverDuration = %d, want %d", got, tcTokenDefaultBucketDuration)
	}
	if got := cfg.receiverNumBuckets(); got != tcTokenDefaultNumBuckets {
		t.Fatalf("receiverNumBuckets = %d, want %d", got, tcTokenDefaultNumBuckets)
	}
	if got := cfg.senderDuration(); got != tcTokenDefaultBucketDuration {
		t.Fatalf("senderDuration = %d, want %d", got, tcTokenDefaultBucketDuration)
	}
	if got := cfg.senderNumBuckets(); got != tcTokenDefaultNumBuckets {
		t.Fatalf("senderNumBuckets = %d, want %d", got, tcTokenDefaultNumBuckets)
	}

	// Durations above 15552000s (180 days) are capped for both receiver and sender.
	capped := TCTokenConfig{
		Duration:       tcTokenMaxBucketDuration + 1000,
		SenderDuration: tcTokenMaxBucketDuration * 2,
		Known:          true,
	}
	if got := capped.receiverDuration(); got != tcTokenMaxBucketDuration {
		t.Fatalf("capped receiverDuration = %d, want %d", got, tcTokenMaxBucketDuration)
	}
	if got := capped.senderDuration(); got != tcTokenMaxBucketDuration {
		t.Fatalf("capped senderDuration = %d, want %d", got, tcTokenMaxBucketDuration)
	}
}

func TestTCToken26BucketsKeepsTenWeekOldTokenValid(t *testing.T) {
	lid := types.NewJID("100000011111111", types.HiddenUserServer)
	wantToken := []byte{0xaa, 0xbb, 0xcc}
	tenWeeksAgo := time.Now().Add(-10 * 7 * 24 * time.Hour)
	twentySevenWeeksAgo := time.Now().Add(-27 * 7 * 24 * time.Hour)

	ts := newTCTokenTestStore()
	ts.tokens[lid.String()] = &store.PrivacyToken{
		User:            lid,
		Token:           wantToken,
		Timestamp:       tenWeeksAgo,
		SenderTimestamp: tenWeeksAgo,
	}

	cli := newTCTokenTestClient(ts)
	cli.GetTCTokenConfig = func() TCTokenConfig {
		return TCTokenConfig{
			Duration:         604800,
			NumBuckets:       26,
			SenderDuration:   604800,
			SenderNumBuckets: 26,
			Known:            true,
		}
	}

	got, err := cli.ensureTCToken(context.Background(), lid)
	if err != nil {
		t.Fatalf("ensureTCToken returned error: %v", err)
	}
	if !bytes.Equal(got, wantToken) {
		t.Fatalf("ensureTCToken = %x, want %x", got, wantToken)
	}
	if senderTS := cli.getTCTokenSenderTS(lid); !senderTS.Equal(tenWeeksAgo) {
		t.Fatalf("cached sender timestamp = %v, want %v", senderTS, tenWeeksAgo)
	}

	// A 27-week-old token is expired even with 26 buckets.
	if !cli.isTCTokenExpired(twentySevenWeeksAgo) {
		t.Fatal("expected 27-week-old token to be expired under 26 buckets")
	}

	// Wait for the background prune triggered by ensureTCToken and verify the 10-week-old token survived.
	select {
	case <-ts.deleteCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DB prune")
	}
	ts.mu.Lock()
	_, stillPresent := ts.tokens[lid.String()]
	ts.mu.Unlock()
	if !stillPresent {
		t.Fatal("10-week-old token was deleted from DB under 26-bucket config")
	}
}

func TestTCTokenReceiverAndSenderLifetimesAreIndependent(t *testing.T) {
	lid := types.NewJID("100000022222222", types.HiddenUserServer)
	tenWeeksAgo := time.Now().Add(-10 * 7 * 24 * time.Hour)

	ts := newTCTokenTestStore()
	ts.tokens[lid.String()] = &store.PrivacyToken{
		User:            lid,
		Token:           []byte{0x01, 0x02},
		Timestamp:       tenWeeksAgo,
		SenderTimestamp: tenWeeksAgo,
	}

	cli := newTCTokenTestClient(ts)
	// Receiver keeps 4 buckets (expires 10-week-old received token), sender keeps 26 buckets.
	cli.GetTCTokenConfig = func() TCTokenConfig {
		return TCTokenConfig{
			Duration:         604800,
			NumBuckets:       4,
			SenderDuration:   604800,
			SenderNumBuckets: 26,
			Known:            true,
		}
	}

	got, err := cli.ensureTCToken(context.Background(), lid)
	if err != nil {
		t.Fatalf("ensureTCToken returned error: %v", err)
	}
	if got != nil {
		t.Fatalf("expected expired received token to be omitted, got %x", got)
	}
	if senderTS := cli.getTCTokenSenderTS(lid); !senderTS.Equal(tenWeeksAgo) {
		t.Fatalf("expected 10-week-old sender timestamp to remain valid under 26 sender buckets, got %v", senderTS)
	}

	// shouldSendNewTCToken uses SenderDuration, not Duration.
	cli.GetTCTokenConfig = func() TCTokenConfig {
		return TCTokenConfig{
			Duration:         60, // 1 minute (receiver)
			NumBuckets:       4,
			SenderDuration:   604800, // 7 days (sender)
			SenderNumBuckets: 4,
			Known:            true,
		}
	}
	// Timestamp inside the current 7-day bucket (but well past a 1-minute bucket).
	nowUnix := time.Now().Unix()
	sameSenderBucket := time.Unix((nowUnix/604800)*604800, 0)
	if cli.shouldSendNewTCToken(sameSenderBucket) {
		t.Fatal("shouldSendNewTCToken returned true within the same sender bucket")
	}
	prevSenderBucket := time.Unix((nowUnix/604800-1)*604800, 0)
	if !cli.shouldSendNewTCToken(prevSenderBucket) {
		t.Fatal("shouldSendNewTCToken returned false for previous sender bucket")
	}
}

func TestDeleteExpiredPrivacyTokensWaitsUntilServerConfigKnown(t *testing.T) {
	lidValid := types.NewJID("100000033333333", types.HiddenUserServer)
	lidExpired := types.NewJID("100000044444444", types.HiddenUserServer)
	tenWeeksAgo := time.Now().Add(-10 * 7 * 24 * time.Hour)
	thirtyWeeksAgo := time.Now().Add(-30 * 7 * 24 * time.Hour)

	ts := newTCTokenTestStore()
	ts.tokens[lidValid.String()] = &store.PrivacyToken{
		User:      lidValid,
		Token:     []byte{0x11},
		Timestamp: tenWeeksAgo,
	}
	ts.tokens[lidExpired.String()] = &store.PrivacyToken{
		User:      lidExpired,
		Token:     []byte{0x22},
		Timestamp: thirtyWeeksAgo,
	}

	var mu sync.Mutex
	cfg := TCTokenConfig{Known: false}
	cli := newTCTokenTestClient(ts)
	cli.GetTCTokenConfig = func() TCTokenConfig {
		mu.Lock()
		defer mu.Unlock()
		return cfg
	}

	// Before server values are known, cleanup must not delete anything.
	cli.deleteExpiredPrivacyTokens()
	select {
	case cutoff := <-ts.deleteCh:
		t.Fatalf("unexpected DB prune before server values were known (cutoff=%v)", cutoff)
	case <-time.After(50 * time.Millisecond):
	}
	if !cli.lastTCTokenDBPrune.IsZero() {
		t.Fatal("lastTCTokenDBPrune was updated while server values were unknown")
	}
	ts.mu.Lock()
	if len(ts.tokens) != 2 {
		ts.mu.Unlock()
		t.Fatalf("tokens in DB = %d, want 2", len(ts.tokens))
	}
	ts.mu.Unlock()

	// Once server values arrive (26 buckets), cleanup runs with the 26-bucket cutoff.
	mu.Lock()
	cfg = TCTokenConfig{
		Duration:         604800,
		NumBuckets:       26,
		SenderDuration:   604800,
		SenderNumBuckets: 26,
		Known:            true,
	}
	mu.Unlock()

	cli.deleteExpiredPrivacyTokens()
	select {
	case <-ts.deleteCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for DB prune after server values became known")
	}

	ts.mu.Lock()
	_, validKept := ts.tokens[lidValid.String()]
	_, expiredKept := ts.tokens[lidExpired.String()]
	ts.mu.Unlock()
	if !validKept {
		t.Fatal("10-week-old token was wrongly deleted under 26-bucket cleanup")
	}
	if expiredKept {
		t.Fatal("30-week-old token was not deleted under 26-bucket cleanup")
	}
}
