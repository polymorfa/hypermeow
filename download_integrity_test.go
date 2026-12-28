// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"net/http"
	"os"
	"testing"
)

func TestDownloadIntegrityStopsHostFallback(t *testing.T) {
	body := make([]byte, 32+mediaHMACLength)
	hash := sha256.Sum256(body)
	wrong := make([]byte, 32)
	for _, tc := range []struct {
		name         string
		encHash, key []byte
		want         error
	}{
		{"ciphertext", wrong, wrong, ErrInvalidMediaEncSHA256},
		{"mac", hash[:], wrong, ErrInvalidMediaHMAC},
		{"unencrypted", nil, nil, ErrInvalidUnencryptedMediaSHA256},
	} {
		for _, dest := range []string{"memory", "file"} {
			t.Run(tc.name+"/"+dest, func(t *testing.T) {
				var hosts []string
				cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					hosts = append(hosts, r.Host)
					return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(body)), Request: r}, nil
				})})
				cli.mediaConnCache = mediaConnWith("auth", MediaConnHost{Hostname: "one.test"}, MediaConnHost{Hostname: "two.test"})
				var err error
				if dest == "memory" {
					_, err = cli.DownloadMediaWithPath(t.Context(), "/media?x", tc.encHash, wrong, tc.key, MediaImage, "", false)
				} else {
					f, openErr := os.CreateTemp(t.TempDir(), "media")
					if openErr != nil {
						t.Fatal(openErr)
					}
					defer f.Close()
					err = cli.DownloadMediaWithPathToFile(t.Context(), "/media?x", tc.encHash, wrong, tc.key, MediaImage, "", false, f)
				}
				if !errors.Is(err, tc.want) || len(hosts) != 1 || hosts[0] != "one.test" {
					t.Errorf("hosts %v, got %v, want %v from first host", hosts, err, tc.want)
				}
			})
		}
	}
}
