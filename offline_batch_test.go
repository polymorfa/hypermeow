// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waWa6"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

type offlineBatchHarness struct {
	cli        *Client
	queue      chan *waBinary.Node
	cancelConn context.CancelFunc
	queueDone  chan struct{}

	mu         sync.Mutex
	batchNodes []*waBinary.Node
	batchCh    chan *waBinary.Node
	sendHookFn func(node *waBinary.Node) error
}

func newOfflineBatchHarness(t *testing.T) *offlineBatchHarness {
	t.Helper()
	cli := NewClient(&store.Device{}, nil)
	cli.offlineSync.debounce = 25 * time.Millisecond
	h := &offlineBatchHarness{
		cli:       cli,
		queue:     make(chan *waBinary.Node, handlerQueueSize),
		queueDone: make(chan struct{}),
		batchCh:   make(chan *waBinary.Node, 32),
	}
	cli.testSendHook = func(raw []byte) error {
		unpacked, err := waBinary.Unpack(raw)
		if err != nil {
			return err
		}
		node, err := waBinary.Unmarshal(unpacked)
		if err != nil {
			return err
		}
		if node.Tag == "ib" {
			if _, ok := node.GetOptionalChildByTag("offline_batch"); ok {
				h.mu.Lock()
				fn := h.sendHookFn
				h.mu.Unlock()
				if fn != nil {
					if err := fn(node); err != nil {
						return err
					}
				}
				h.mu.Lock()
				h.batchNodes = append(h.batchNodes, node)
				h.mu.Unlock()
				h.batchCh <- node
			}
		}
		return nil
	}
	connCtx, cancel := context.WithCancel(context.Background())
	h.cancelConn = cancel
	go cli.handlerQueueLoop(context.Background(), connCtx, h.queue, h.queueDone)
	t.Cleanup(func() {
		cancel()
		<-h.queueDone
		cli.resetOfflineSync()
	})
	return h
}

func (h *offlineBatchHarness) receive(node *waBinary.Node) {
	h.cli.handleDecodedNode(context.Background(), node, h.queue)
}

func (h *offlineBatchHarness) waitBatch(t *testing.T, timeout time.Duration) *waBinary.Node {
	t.Helper()
	select {
	case node := <-h.batchCh:
		return node
	case <-time.After(timeout):
		t.Fatalf("timed out after %v waiting for offline_batch", timeout)
		return nil
	}
}

func (h *offlineBatchHarness) expectNoBatch(t *testing.T, d time.Duration) {
	t.Helper()
	select {
	case node := <-h.batchCh:
		t.Fatalf("unexpected offline_batch sent: %s", node)
	case <-time.After(d):
	}
}

func (h *offlineBatchHarness) batchCount(t *testing.T, node *waBinary.Node) int {
	t.Helper()
	if node.Tag != "ib" {
		t.Fatalf("tag = %q, want ib", node.Tag)
	}
	children := node.GetChildren()
	if len(children) != 1 || children[0].Tag != "offline_batch" {
		t.Fatalf("unexpected children: %s", node)
	}
	ag := children[0].AttrGetter()
	count := ag.Int("count")
	if !ag.OK() {
		t.Fatalf("invalid offline_batch count attr: %v", ag.Error())
	}
	return count
}

func offlinePreviewNode(total, msgs int) *waBinary.Node {
	return &waBinary.Node{
		Tag:   "ib",
		Attrs: waBinary.Attrs{"from": types.ServerJID},
		Content: []waBinary.Node{{
			Tag: "offline_preview",
			Attrs: waBinary.Attrs{
				"count":        strconv.Itoa(total),
				"message":      strconv.Itoa(msgs),
				"receipt":      "0",
				"notification": "0",
				"appdata":      "0",
			},
		}},
	}
}

func offlineCompleteNode(total int) *waBinary.Node {
	return &waBinary.Node{
		Tag:   "ib",
		Attrs: waBinary.Attrs{"from": types.ServerJID},
		Content: []waBinary.Node{{
			Tag:   "offline",
			Attrs: waBinary.Attrs{"count": strconv.Itoa(total)},
		}},
	}
}

func offlineStanzaNode(id string, offlineAttr string) *waBinary.Node {
	attrs := waBinary.Attrs{
		"id":   id,
		"from": types.ServerJID,
		"type": "unknown-offline-test",
	}
	if offlineAttr != "" {
		attrs["offline"] = offlineAttr
	}
	return &waBinary.Node{
		Tag:   "notification",
		Attrs: attrs,
	}
}

func TestOfflineBatchFirstAndSubsequentRequests(t *testing.T) {
	h := newOfflineBatchHarness(t)

	// WAWebOfflineHandler does not send offline_batch on offline_preview alone.
	h.receive(offlinePreviewNode(500, 500))
	h.expectNoBatch(t, 60*time.Millisecond)

	// First offline stanza triggers the first <ib><offline_batch count="200"/></ib>.
	h.receive(offlineStanzaNode("n-1", "0"))
	first := h.waitBatch(t, time.Second)
	if got := h.batchCount(t, first); got != 200 {
		t.Fatalf("first batch count = %d, want 200", got)
	}

	// Without further offline stanzas, no loop or duplicate request occurs.
	h.expectNoBatch(t, 80*time.Millisecond)

	// Delivering the next batch triggers exactly one debounced follow-up request.
	for i := range 10 {
		h.receive(offlineStanzaNode(fmt.Sprintf("n-b2-%d", i), "0"))
	}
	second := h.waitBatch(t, time.Second)
	if got := h.batchCount(t, second); got != 200 {
		t.Fatalf("second batch count = %d, want 200", got)
	}
	h.expectNoBatch(t, 80*time.Millisecond)

	// Completing offline sync stops future requests even if stray offline stanzas arrive.
	h.receive(offlineCompleteNode(500))
	h.receive(offlineStanzaNode("n-late", "0"))
	h.expectNoBatch(t, 80*time.Millisecond)
}

func TestOfflineBatchLiveStanzasIgnored(t *testing.T) {
	h := newOfflineBatchHarness(t)

	// Live stanzas before offline_preview never request batches.
	h.receive(offlineStanzaNode("live-before", ""))
	h.expectNoBatch(t, 60*time.Millisecond)

	// Live stanzas during an active offline session never count or trigger batches.
	h.receive(offlinePreviewNode(250, 250))
	h.receive(offlineStanzaNode("live-during-1", ""))
	h.receive(&waBinary.Node{
		Tag:   "notification",
		Attrs: waBinary.Attrs{"id": "empty-offline", "from": types.ServerJID, "type": "unknown-offline-test", "offline": ""},
	})
	h.expectNoBatch(t, 60*time.Millisecond)

	// Trigger one offline batch, then deliver only live stanzas: no follow-up batch.
	h.receive(offlineStanzaNode("off-1", "0"))
	h.waitBatch(t, time.Second)
	for i := range 5 {
		h.receive(offlineStanzaNode(fmt.Sprintf("live-after-%d", i), ""))
	}
	h.expectNoBatch(t, 80*time.Millisecond)
}

func TestOfflineBatchProgressiveSizing(t *testing.T) {
	h := newOfflineBatchHarness(t)
	h.receive(offlinePreviewNode(1000, 1000))

	cases := []struct {
		offline string
		want    int
	}{
		{"0", 200},
		{"1", 100},
		{"1", 125}, // progressive growth while staying below tier 0 (200)
		{"2", 50},
		{"3", 10},
		{"7", 10},
		{"not-a-number", 200}, // malformed attr still counts as offline, retry 0
	}
	for i, tc := range cases {
		h.receive(offlineStanzaNode(fmt.Sprintf("p-%d", i), tc.offline))
		node := h.waitBatch(t, time.Second)
		if got := h.batchCount(t, node); got != tc.want {
			t.Fatalf("case %d (offline=%q): count = %d, want %d", i, tc.offline, got, tc.want)
		}
	}
}

func TestOfflineBatchCompleteCancelsPendingDebounce(t *testing.T) {
	h := newOfflineBatchHarness(t)
	h.cli.offlineSync.debounce = 150 * time.Millisecond

	h.receive(offlinePreviewNode(50, 50))
	h.receive(offlineStanzaNode("c-1", "0"))
	h.waitBatch(t, time.Second)

	// A second stanza arms the 150ms debounce timer; offline completion cancels it.
	h.receive(offlineStanzaNode("c-2", "0"))
	h.receive(offlineCompleteNode(2))
	h.expectNoBatch(t, 250*time.Millisecond)
}

func TestOfflineBatchDoesNotBlockReadLoopOrOverflowQueue(t *testing.T) {
	h := newOfflineBatchHarness(t)

	// Block testSendHook to prove handleDecodedNode never blocks on network writes.
	sendStarted := make(chan struct{}, 1)
	releaseSend := make(chan struct{})
	h.mu.Lock()
	h.sendHookFn = func(node *waBinary.Node) error {
		select {
		case sendStarted <- struct{}{}:
		default:
		}
		<-releaseSend
		return nil
	}
	h.mu.Unlock()

	h.receive(offlinePreviewNode(500, 500))
	h.receive(offlineStanzaNode("nb-1", "0"))

	select {
	case <-sendStarted:
	case <-time.After(time.Second):
		t.Fatal("offline_batch send did not start")
	}

	// Read loop (handleDecodedNode) stays completely unblocked while send is blocked.
	done := make(chan struct{})
	go func() {
		h.receive(offlineStanzaNode("nb-2", "0"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handleDecodedNode blocked while offline_batch send was in progress")
	}

	close(releaseSend)
	h.waitBatch(t, time.Second)
}

func TestOfflineBatchSendFailureDoesNotLoop(t *testing.T) {
	h := newOfflineBatchHarness(t)
	var attempts atomic.Int32
	h.mu.Lock()
	h.sendHookFn = func(node *waBinary.Node) error {
		attempts.Add(1)
		return errors.New("synthetic write error")
	}
	h.mu.Unlock()

	h.receive(offlinePreviewNode(300, 300))
	h.receive(offlineStanzaNode("fail-1", "0"))

	// Wait long enough that any retry loop would fire repeatedly.
	time.Sleep(120 * time.Millisecond)
	if got := attempts.Load(); got != 1 {
		t.Fatalf("failed offline_batch attempted %d times, want 1", got)
	}
}

func TestOfflineBatchResetCancelsPendingDebounce(t *testing.T) {
	h := newOfflineBatchHarness(t)
	h.cli.offlineSync.debounce = 150 * time.Millisecond

	h.receive(offlinePreviewNode(200, 200))
	h.receive(offlineStanzaNode("r-1", "0"))
	h.waitBatch(t, time.Second)

	// Arm debounce timer, then simulate disconnect reset.
	h.receive(offlineStanzaNode("r-2", "0"))
	time.Sleep(15 * time.Millisecond)
	h.cli.resetOfflineSync()
	h.expectNoBatch(t, 220*time.Millisecond)
}

func TestOfflineBatchDisabledWhenPullFalse(t *testing.T) {
	h := newOfflineBatchHarness(t)
	h.cli.GetClientPayload = func() *waWa6.ClientPayload {
		return &waWa6.ClientPayload{Pull: proto.Bool(false)}
	}
	if _, err := h.cli.marshalClientPayload(); err != nil {
		t.Fatalf("marshalClientPayload: %v", err)
	}
	h.receive(offlinePreviewNode(500, 500))
	h.receive(offlineStanzaNode("no-pull-1", "0"))
	h.expectNoBatch(t, 80*time.Millisecond)
}

func TestOfflineBatchBackpressureWaitsForQueueDrain(t *testing.T) {
	h := newOfflineBatchHarness(t)

	// Hold the first handler so the queue fills above the low watermark.
	gate := make(chan struct{})
	gateEntered := make(chan struct{}, 1)
	h.cli.nodeHandlers["presence"] = func(ctx context.Context, node *waBinary.Node) {
		select {
		case gateEntered <- struct{}{}:
		default:
		}
		<-gate
	}

	h.receive(offlinePreviewNode(500, 500))
	// Enqueue one blocking stanza followed by offlineBatchLowWatermark+10 offline stanzas.
	h.receive(&waBinary.Node{Tag: "presence", Attrs: waBinary.Attrs{"from": types.ServerJID}})
	select {
	case <-gateEntered:
	case <-time.After(time.Second):
		t.Fatal("handler gate did not enter")
	}
	for i := range offlineBatchLowWatermark + 10 {
		h.receive(offlineStanzaNode(fmt.Sprintf("bp-%d", i), "0"))
	}
	// Queue is backed up: nothing should be requested while pending > low watermark.
	h.expectNoBatch(t, 60*time.Millisecond)

	// Releasing the handler lets the queue drain to the low watermark and triggers the batch.
	close(gate)
	node := h.waitBatch(t, time.Second)
	if got := h.batchCount(t, node); got != 200 {
		t.Fatalf("batch count = %d, want 200", got)
	}
}
