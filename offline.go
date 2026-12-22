// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
)

const (
	// WAWebOfflineHandler constants: DEFAULT_MAX_BATCH_SIZE = 200, min = 10, debounce = 100ms.
	defaultOfflineBatchSize     = 200
	minOfflineBatchSize         = 10
	defaultOfflineBatchDebounce = 100 * time.Millisecond
	// Keep pending offline stanzas low enough that a 200-stanza batch cannot
	// overflow handlerQueueSize (256).
	offlineBatchLowWatermark = 32
)

type offlineSyncState struct {
	mu               sync.Mutex
	active           bool
	gen              uint64
	pending          int
	receivedSeq      uint64
	sentAtSeq        uint64
	maxRetry         int
	prevRetry        int
	hasPrevRetry     bool
	currentBatchSize int
	lastRequest      time.Time
	debounceTimer    *time.Timer
	debounce         time.Duration
}

func offlineStanzaRetryCount(node *waBinary.Node) (int, bool) {
	if node == nil || node.Attrs == nil {
		return 0, false
	}
	raw, ok := node.Attrs["offline"]
	if !ok || raw == nil {
		return 0, false
	}
	switch v := raw.(type) {
	case string:
		if v == "" {
			return 0, false
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			return 0, true
		}
		return n, true
	case int:
		if v < 0 {
			return 0, true
		}
		return v, true
	case int64:
		if v < 0 {
			return 0, true
		}
		return int(v), true
	case uint:
		return int(v), true
	case uint64:
		return int(v), true
	default:
		return 0, false
	}
}

// nextBatchSizeLocked computes the next offline_batch count using the progressive
// schedule from WAWebOfflineHandler (default config: version="progressive", multiplier=0.25).
func (s *offlineSyncState) nextBatchSizeLocked() int {
	retry := s.maxRetry
	s.maxRetry = 0
	prevRetry := 0
	if s.hasPrevRetry {
		prevRetry = s.prevRetry
	}
	cur := s.currentBatchSize
	if cur <= 0 {
		cur = defaultOfflineBatchSize
	}

	var next int
	switch {
	case retry <= 0:
		next = defaultOfflineBatchSize
	case retry > 3:
		next = minOfflineBatchSize
	case s.hasPrevRetry && retry == prevRetry:
		grown := cur + cur/4
		capSize := offlineBatchTierSize(retry - 1)
		if grown >= capSize {
			next = cur
		} else {
			next = grown
		}
	default:
		next = offlineBatchTierSize(retry)
	}

	s.prevRetry = retry
	s.hasPrevRetry = true
	s.currentBatchSize = next
	return next
}

func offlineBatchTierSize(retry int) int {
	switch retry {
	case 0:
		return defaultOfflineBatchSize
	case 1:
		return 100
	case 2:
		return 50
	default:
		return minOfflineBatchSize
	}
}

func (cli *Client) startOfflineSync() {
	if cli.isShadow() || cli.offlinePullDisabled.Load() {
		return
	}
	s := &cli.offlineSync
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.debounceTimer != nil {
		s.debounceTimer.Stop()
		s.debounceTimer = nil
	}
	s.gen++
	s.active = true
	s.sentAtSeq = 0
	s.lastRequest = time.Time{}
	s.prevRetry = 0
	s.hasPrevRetry = false
	s.currentBatchSize = defaultOfflineBatchSize
}

func (cli *Client) finishOfflineSync() {
	s := &cli.offlineSync
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.debounceTimer != nil {
		s.debounceTimer.Stop()
		s.debounceTimer = nil
	}
	s.gen++
	s.active = false
}

func (cli *Client) resetOfflineSync() {
	s := &cli.offlineSync
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.debounceTimer != nil {
		s.debounceTimer.Stop()
		s.debounceTimer = nil
	}
	s.gen++
	s.active = false
	s.pending = 0
	s.receivedSeq = 0
	s.sentAtSeq = 0
	s.maxRetry = 0
	s.prevRetry = 0
	s.hasPrevRetry = false
	s.currentBatchSize = 0
	s.lastRequest = time.Time{}
}

func (cli *Client) onOfflineStanzaEnqueued(retry int) {
	s := &cli.offlineSync
	s.mu.Lock()
	s.pending++
	s.receivedSeq++
	if retry > s.maxRetry {
		s.maxRetry = retry
	}
	s.mu.Unlock()
}

func (cli *Client) onOfflineStanzaDropped() {
	s := &cli.offlineSync
	s.mu.Lock()
	if s.pending > 0 {
		s.pending--
	}
	s.mu.Unlock()
}

func (cli *Client) onOfflineStanzaProcessed(ctx context.Context) {
	s := &cli.offlineSync
	s.mu.Lock()
	if s.pending > 0 {
		s.pending--
	}
	cli.maybeScheduleOfflineBatchLocked(ctx)
	s.mu.Unlock()
}

func (cli *Client) onOfflineStanzaSync(ctx context.Context, retry int) {
	s := &cli.offlineSync
	s.mu.Lock()
	s.receivedSeq++
	if retry > s.maxRetry {
		s.maxRetry = retry
	}
	cli.maybeScheduleOfflineBatchLocked(ctx)
	s.mu.Unlock()
}

func (cli *Client) maybeScheduleOfflineBatchLocked(ctx context.Context) {
	s := &cli.offlineSync
	if !s.active || cli.isShadow() || cli.offlinePullDisabled.Load() {
		return
	}
	if s.receivedSeq <= s.sentAtSeq || s.pending > offlineBatchLowWatermark {
		return
	}
	debounce := s.debounce
	if debounce <= 0 {
		debounce = defaultOfflineBatchDebounce
	}
	if !s.lastRequest.IsZero() {
		if elapsed := time.Since(s.lastRequest); elapsed < debounce {
			if s.debounceTimer == nil {
				gen := s.gen
				s.debounceTimer = time.AfterFunc(debounce-elapsed, func() {
					cli.onOfflineBatchDebounce(ctx, gen)
				})
			}
			return
		}
	}
	if s.debounceTimer != nil {
		s.debounceTimer.Stop()
		s.debounceTimer = nil
	}
	count := s.nextBatchSizeLocked()
	s.sentAtSeq = s.receivedSeq
	s.lastRequest = time.Now()
	gen := s.gen
	go cli.sendOfflineBatch(ctx, count, gen)
}

func (cli *Client) onOfflineBatchDebounce(ctx context.Context, gen uint64) {
	s := &cli.offlineSync
	s.mu.Lock()
	if s.gen != gen {
		s.mu.Unlock()
		return
	}
	s.debounceTimer = nil
	cli.maybeScheduleOfflineBatchLocked(ctx)
	s.mu.Unlock()
}

func (cli *Client) sendOfflineBatch(ctx context.Context, count int, gen uint64) {
	s := &cli.offlineSync
	s.mu.Lock()
	stillActive := s.active && s.gen == gen
	s.mu.Unlock()
	if !stillActive {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	node := waBinary.Node{
		Tag:   "ib",
		Attrs: waBinary.Attrs{},
		Content: []waBinary.Node{{
			Tag: "offline_batch",
			Attrs: waBinary.Attrs{
				"count": strconv.Itoa(count),
			},
		}},
	}
	err := cli.sendNode(ctx, node)
	if err != nil {
		cli.Log.Warnf("Failed to request offline batch (%d): %v", count, err)
		if !errors.Is(err, ErrNotConnected) {
			s.mu.Lock()
			if s.active && s.gen == gen {
				s.sentAtSeq = 0
				s.lastRequest = time.Time{}
			}
			s.mu.Unlock()
		}
	}
}
