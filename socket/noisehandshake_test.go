// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package socket

import (
	"bytes"
	"crypto/sha256"
	"testing"
)

func TestNoiseHandshakeStartProtocolNameHandling(t *testing.T) {
	// 28-byte unpadded name must match 32-byte zero-padded name.
	nhPadded := NewNoiseHandshake()
	nhPadded.Start(NoiseStartPattern, WAConnHeader)

	nhShort := NewNoiseHandshake()
	nhShort.Start("Noise_XX_25519_AESGCM_SHA256", WAConnHeader)

	if !bytes.Equal(nhPadded.hash, nhShort.hash) || !bytes.Equal(nhPadded.salt, nhShort.salt) {
		t.Fatal("expected unpadded <=32B Noise pattern to zero-pad identically to 32B NoiseStartPattern")
	}

	// >32-byte pattern must initialize ck = SHA-256(name), h = SHA-256(ck || header).
	nhPQ := NewNoiseHandshake()
	nhPQ.Start(NoiseXXKemFSPattern, WAConnHeader)

	wantCK := sha256.Sum256([]byte(NoiseXXKemFSPattern))
	if !bytes.Equal(nhPQ.salt, wantCK[:]) {
		t.Fatalf("expected ck = SHA256(pattern), got %x want %x", nhPQ.salt, wantCK)
	}
	h := sha256.New()
	h.Write(wantCK[:])
	h.Write(WAConnHeader)
	wantH := h.Sum(nil)
	if !bytes.Equal(nhPQ.hash, wantH) {
		t.Fatalf("expected h = SHA256(ck || header), got %x want %x", nhPQ.hash, wantH)
	}
}
