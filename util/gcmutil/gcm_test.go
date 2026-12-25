// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package gcmutil

import "testing"

func TestGCMIVLength(t *testing.T) {
	key := make([]byte, 32)
	for _, size := range []int{0, 11, 13, 16} {
		iv := make([]byte, size)
		if data, err := Decrypt(key, iv, nil, nil); data != nil || err == nil {
			t.Errorf("Decrypt accepted %d-byte IV", size)
		}
		if data, err := Encrypt(key, iv, nil, nil); data != nil || err == nil {
			t.Errorf("Encrypt accepted %d-byte IV", size)
		}
	}
	iv := make([]byte, 12)
	data, err := Encrypt(key, iv, []byte("ok"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if plain, err := Decrypt(key, iv, data, nil); err != nil || string(plain) != "ok" {
		t.Fatalf("round trip: %q, %v", plain, err)
	}
}
