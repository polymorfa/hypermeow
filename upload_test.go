// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/sha256"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

type uploadRoundTripFunc func(*http.Request) (*http.Response, error)

func (f uploadRoundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func newUploadTestClient(t *testing.T, requested *[]*url.URL) *Client {
	t.Helper()
	return &Client{
		mediaHTTP: &http.Client{Transport: uploadRoundTripFunc(func(request *http.Request) (*http.Response, error) {
			*requested = append(*requested, request.URL)
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"application/json"}},
				Body: io.NopCloser(strings.NewReader(`{"direct_path":"/media","handle":"upload-handle",` +
					`"thumbnail_info":{"thumbnail_direct_path":"/thumb","thumbnail_sha256":"dGh1bWI="}}`)),
			}, nil
		})},
		mediaConnCache: &MediaConn{
			Auth:      "synthetic-auth",
			TTL:       3600,
			FetchedAt: time.Now(),
			Hosts:     []MediaConnHost{{Hostname: "upload.example.test"}},
		},
	}
}

func TestUploadNewsletterRequestsServerThumbnail(t *testing.T) {
	for _, mediaType := range []MediaType{MediaImage, MediaVideo} {
		var requested []*url.URL
		client := newUploadTestClient(t, &requested)
		resp, err := client.UploadNewsletter(context.Background(), []byte("newsletter media"), mediaType)
		if err != nil {
			t.Fatal(err)
		}
		if len(requested) != 1 || requested[0].Query().Get("server_thumb_gen") != "1" {
			t.Fatalf("%s: upload URLs = %v, want server_thumb_gen=1", mediaType, requested)
		}
		if resp.ThumbnailDirectPath != "/thumb" || !bytes.Equal(resp.ThumbnailSHA256, []byte("thumb")) {
			t.Fatalf("%s: thumbnail = %q %q", mediaType, resp.ThumbnailDirectPath, resp.ThumbnailSHA256)
		}
		if resp.DirectPath != "/media" || resp.Handle != "upload-handle" {
			t.Fatalf("%s: response = %+v", mediaType, resp)
		}
	}
}

func TestUploadOnlyRequestsServerThumbnailForNewsletterImagesAndVideos(t *testing.T) {
	var requested []*url.URL
	client := newUploadTestClient(t, &requested)
	if _, err := client.UploadNewsletter(context.Background(), []byte("audio"), MediaAudio); err != nil {
		t.Fatal(err)
	}
	if _, err := client.UploadNewsletter(context.Background(), []byte("doc"), MediaDocument); err != nil {
		t.Fatal(err)
	}
	hash := sha256.Sum256([]byte("image"))
	if err := client.rawUpload(context.Background(), bytes.NewReader([]byte("image")), 5, hash[:], MediaImage, false, &UploadResponse{}); err != nil {
		t.Fatal(err)
	}
	if len(requested) != 3 {
		t.Fatalf("requested %d uploads", len(requested))
	}
	for _, u := range requested {
		if u.Query().Has("server_thumb_gen") {
			t.Fatalf("unexpected server_thumb_gen on %s", u)
		}
	}
}
