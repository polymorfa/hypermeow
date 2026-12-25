// Copyright (c) 2022 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package gcmutil

import (
	"crypto/aes"
	"crypto/cipher"
	"fmt"
)

func Prepare(secretKey []byte) (gcm cipher.AEAD, err error) {
	var block cipher.Block
	if block, err = aes.NewCipher(secretKey); err != nil {
		err = fmt.Errorf("failed to initialize AES cipher: %w", err)
	} else if gcm, err = cipher.NewGCM(block); err != nil {
		err = fmt.Errorf("failed to initialize GCM: %w", err)
	}
	return
}

func prepareWithIV(secretKey, iv []byte) (cipher.AEAD, error) {
	gcm, err := Prepare(secretKey)
	if err != nil {
		return nil, err
	}
	if len(iv) != gcm.NonceSize() {
		return nil, fmt.Errorf("invalid GCM IV length: got %d, want %d", len(iv), gcm.NonceSize())
	}
	return gcm, nil
}

func Decrypt(secretKey, iv, ciphertext, additionalData []byte) ([]byte, error) {
	gcm, err := prepareWithIV(secretKey, iv)
	if err != nil {
		return nil, err
	}
	return gcm.Open(nil, iv, ciphertext, additionalData)
}

func Encrypt(secretKey, iv, plaintext, additionalData []byte) ([]byte, error) {
	gcm, err := prepareWithIV(secretKey, iv)
	if err != nil {
		return nil, err
	}
	return gcm.Seal(nil, iv, plaintext, additionalData), nil
}
