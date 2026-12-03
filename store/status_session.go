// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package store

import "context"

type statusSessionContextKey struct{}

type pqSessionContextKey struct{}

const (
	statusSessionSuffix = "_status"
	pqSessionSuffix     = "_pq"
)

// WithStatusSession isolates pairwise status sessions from ordinary chat sessions.
// Identity, prekey and sender-key stores remain shared. The suffix follows the
// device address so SQL user-prefix migration and deletion cover both scopes.
func WithStatusSession(ctx context.Context) context.Context {
	return context.WithValue(ctx, statusSessionContextKey{}, true)
}

// WithPQSession selects the post-quantum pairwise session of a device. WhatsApp
// Web keeps it beside the classic session at the "<lid>:<device>@lid_pq" address
// (WAWebSignalAddress); the identity, prekey and sender-key stores stay shared.
// A status scope on the same context takes precedence, as in WAWebHandleMsg.
func WithPQSession(ctx context.Context) context.Context {
	return context.WithValue(ctx, pqSessionContextKey{}, true)
}

// IsPQSession reports whether ctx selects the post-quantum pairwise scope.
func IsPQSession(ctx context.Context) bool {
	if scoped, _ := ctx.Value(statusSessionContextKey{}).(bool); scoped {
		return false
	}
	scoped, _ := ctx.Value(pqSessionContextKey{}).(bool)
	return scoped
}

// SignalSessionAddress returns the storage key in the selected pairwise scope.
func SignalSessionAddress(ctx context.Context, address string) string {
	if scoped, _ := ctx.Value(statusSessionContextKey{}).(bool); scoped {
		return address + statusSessionSuffix
	} else if scoped, _ = ctx.Value(pqSessionContextKey{}).(bool); scoped {
		return address + pqSessionSuffix
	}
	return address
}

// PQSessionAddress returns the storage key of the post-quantum session for address.
func PQSessionAddress(address string) string {
	return address + pqSessionSuffix
}

// signalSessionScopeKeys lists every pairwise session key that shares the
// identity stored at address.
func signalSessionScopeKeys(address string) []string {
	return []string{address, address + statusSessionSuffix, address + pqSessionSuffix}
}
