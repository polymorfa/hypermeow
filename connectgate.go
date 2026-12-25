// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"sync"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
)

// ConnectGate decides whether an authenticated connection may start serving.
// See [Client.ConnectGate].
type ConnectGate func(ctx context.Context, success *waBinary.Node) bool

const (
	// maxConnectGateNodes includes the <success> node. It must not exceed
	// handlerQueueSize, so a released hold always fits the handler queue.
	maxConnectGateNodes = handlerQueueSize
	// DefaultConnectGateTimeout bounds a [ConnectGate] when
	// [Client.ConnectGateTimeout] is not set.
	DefaultConnectGateTimeout = 5 * time.Minute
)

type connectHoldPhase uint8

const (
	connectOpen connectHoldPhase = iota
	// connectWaiting: the gate has not answered. Responses to this client's own
	// requests are delivered; everything else is kept.
	connectWaiting
	// connectDraining: the gate allowed the connection and the kept nodes are
	// being processed. Every new node waits behind them.
	connectDraining
	connectClosed
)

// connectHold keeps one socket's inbound nodes in wire order while a
// [ConnectGate] decides. Only that socket's read goroutine calls receive.
type connectHold struct {
	cli   *Client
	queue chan *waBinary.Node

	mu     sync.Mutex
	phase  connectHoldPhase
	nodes  []*waBinary.Node
	cancel context.CancelFunc
}

func (cli *Client) newConnectHold(queue chan *waBinary.Node) *connectHold {
	return &connectHold{cli: cli, queue: queue}
}

func (h *connectHold) receive(ctx context.Context, node *waBinary.Node) {
	h.mu.Lock()
	switch h.phase {
	case connectOpen:
		gate := h.cli.ConnectGate
		if node.Tag != "success" || gate == nil {
			h.mu.Unlock()
			h.cli.handleDecodedNode(ctx, node, h.queue)
			return
		}
		timeout := h.cli.ConnectGateTimeout
		if timeout <= 0 {
			timeout = DefaultConnectGateTimeout
		}
		gateCtx, cancel := context.WithTimeout(ctx, timeout)
		h.phase, h.nodes, h.cancel = connectWaiting, []*waBinary.Node{node}, cancel
		h.mu.Unlock()
		go h.decide(ctx, gateCtx, gate, node)
		return
	case connectWaiting, connectClosed:
		if endsConnection(node) {
			// Nothing can be served any more, and the reason must not wait.
			dropped := h.closeLocked()
			h.mu.Unlock()
			h.logDropped("the connection ended", dropped)
			h.cli.handleDecodedNode(ctx, node, h.queue)
			return
		}
		if h.phase == connectClosed {
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		if h.cli.receiveResponse(ctx, node) {
			return
		} else if isServerPing(node) {
			// The server ends the stream if its ping waits for the gate.
			go h.cli.answerServerPing(ctx, node)
			return
		}
		h.mu.Lock()
	}
	switch h.phase {
	case connectOpen:
		// The drain finished while the response lookup ran.
		h.mu.Unlock()
		h.cli.handleDecodedNode(ctx, node, h.queue)
	case connectClosed:
		h.mu.Unlock()
	default:
		if len(h.nodes) < maxConnectGateNodes {
			h.nodes = append(h.nodes, node)
			h.mu.Unlock()
			return
		}
		dropped := h.closeLocked()
		h.mu.Unlock()
		h.logDropped("too many nodes arrived", dropped+1)
		go h.cli.Disconnect()
	}
}

// endsConnection reports nodes that WhatsApp sends when it closes the stream.
func endsConnection(node *waBinary.Node) bool {
	return node.Tag == "stream:error" || node.Tag == "failure" || node.Tag == "xmlstreamend"
}

// closeLocked discards the kept nodes. None was acknowledged.
func (h *connectHold) closeLocked() int {
	dropped := len(h.nodes)
	h.phase, h.nodes = connectClosed, nil
	if h.cancel != nil {
		h.cancel()
	}
	return dropped
}

func (h *connectHold) logDropped(reason string, count int) {
	if count > 0 {
		h.cli.Log.Warnf("Closing a held connection because %s; %d unacknowledged nodes were not processed", reason, count)
	}
}

func (h *connectHold) decide(ctx, gateCtx context.Context, gate ConnectGate, success *waBinary.Node) {
	stop := context.AfterFunc(gateCtx, func() { h.refuse(ctx, "it was not allowed in time") })
	allowed := gate(gateCtx, success)
	if !stop() || !allowed || gateCtx.Err() != nil {
		h.refuse(ctx, "it was not allowed")
		return
	}
	h.mu.Lock()
	if h.phase != connectWaiting {
		h.mu.Unlock()
		return
	}
	h.phase = connectDraining
	h.mu.Unlock()
	defer h.cancel()
	for {
		h.mu.Lock()
		if h.phase != connectDraining {
			h.mu.Unlock()
			return
		}
		if len(h.nodes) == 0 {
			h.phase, h.nodes = connectOpen, nil
			h.mu.Unlock()
			return
		}
		node := h.nodes[0]
		h.nodes[0] = nil
		h.nodes = h.nodes[1:]
		h.mu.Unlock()
		h.cli.handleDecodedNode(ctx, node, h.queue)
	}
}

func (h *connectHold) refuse(connCtx context.Context, reason string) {
	h.mu.Lock()
	if h.phase != connectWaiting {
		h.mu.Unlock()
		return
	}
	dropped := h.closeLocked()
	h.mu.Unlock()
	if connCtx.Err() != nil {
		// The socket closed first. Its own disconnect handling still has to run.
		h.logDropped("the connection ended", dropped)
		return
	}
	h.logDropped(reason, dropped)
	h.cli.Disconnect()
}
