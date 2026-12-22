// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/util/cbcutil"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// patternSource yields deterministic pseudo-random bytes without holding them.
type patternSource struct {
	size  int64
	seed  uint64
	opens atomic.Int32
	// changeOnOpen makes that open (1-based) return different bytes.
	changeOnOpen int32
	// shortOnOpen makes that open return one byte fewer.
	shortOnOpen int32
}

func (s *patternSource) Size() int64 { return s.size }

func (s *patternSource) Open(context.Context) (io.ReadCloser, error) {
	open := s.opens.Add(1)
	seed := s.seed
	size := s.size
	if open == s.changeOnOpen {
		seed++
	}
	if open == s.shortOnOpen {
		size--
	}
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], seed)
	return io.NopCloser(io.LimitReader(rand.NewChaCha8(key), size)), nil
}

func (s *patternSource) bytes(t *testing.T) []byte {
	t.Helper()
	var key [32]byte
	binary.LittleEndian.PutUint64(key[:], s.seed)
	data := make([]byte, s.size)
	if _, err := io.ReadFull(rand.NewChaCha8(key), data); err != nil {
		t.Fatal(err)
	}
	return data
}

type bytesSource []byte

func (b bytesSource) Size() int64 { return int64(len(b)) }
func (b bytesSource) Open(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(bytes.NewReader(b)), nil
}

type mmsRequestKind string

const (
	mmsSingle   mmsRequestKind = "single"
	mmsChunk    mmsRequestKind = "chunk"
	mmsFinalize mmsRequestKind = "finalize"
)

type mmsRequest struct {
	Index     int
	Host      string
	Path      string
	RawQuery  string
	Query     url.Values
	Kind      mmsRequestKind
	ByteStart int64
	ByteEnd   int64
	Length    int64
	Status    int
	// Complete is false when the client aborted the body.
	Complete bool
}

// fakeMMS is a WhatsApp MMS upload host. It streams chunk bodies into a running
// hash, checks contiguous ranges, and checks final_hash on finalize.
type fakeMMS struct {
	t       *testing.T
	server  *httptest.Server
	keep    bool
	respond func(req *mmsRequest) int
	// hold blocks a request after it read the body, until the client goes away.
	hold func(req *mmsRequest) bool
	// onRequest sees each request once it is recorded, before its body is read.
	onRequest func(req *mmsRequest)
	// dialDelay delays the connection to the named host:port.
	dialDelay func(addr string) time.Duration

	mu         sync.Mutex
	requests   []*mmsRequest
	streamHash hash.Hash
	streamNext int64
	received   bytes.Buffer
	single     bytes.Buffer
}

func newFakeMMS(t *testing.T) *fakeMMS {
	f := &fakeMMS{t: t, streamHash: sha256.New()}
	f.server = httptest.NewTLSServer(http.HandlerFunc(f.handle))
	t.Cleanup(f.server.Close)
	return f
}

// httpClient dials every host name to the fake server and verifies its certificate.
func (f *fakeMMS) httpClient() *http.Client {
	pool := x509.NewCertPool()
	pool.AddCert(f.server.Certificate())
	addr := f.server.Listener.Addr().String()
	var dialer net.Dialer
	return &http.Client{Transport: &http.Transport{
		DialContext: func(ctx context.Context, network, hostAddr string) (net.Conn, error) {
			if f.dialDelay != nil {
				select {
				case <-time.After(f.dialDelay(hostAddr)):
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return dialer.DialContext(ctx, network, addr)
		},
		TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: "example.com"},
	}}
}

func (f *fakeMMS) handle(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	req := &mmsRequest{Host: r.Host, Path: r.URL.Path, RawQuery: r.URL.RawQuery, Query: query, Length: r.ContentLength}
	switch {
	case query.Get("stream") == "1" && query.Has("final_hash"):
		req.Kind = mmsFinalize
	case query.Get("stream") == "1":
		req.Kind = mmsChunk
		req.ByteStart, _ = strconv.ParseInt(query.Get("bytestart"), 10, 64)
		req.ByteEnd, _ = strconv.ParseInt(query.Get("byteend"), 10, 64)
	default:
		req.Kind = mmsSingle
	}
	f.mu.Lock()
	req.Index = len(f.requests)
	f.requests = append(f.requests, req)
	f.mu.Unlock()
	if f.onRequest != nil {
		f.onRequest(req)
	}

	status := 0
	if f.respond != nil {
		status = f.respond(req)
	}
	if f.hold != nil && f.hold(req) {
		_, _ = io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
		return
	}
	if status != 0 && status != http.StatusOK {
		n, err := io.Copy(io.Discard, r.Body)
		f.finish(req, status, err == nil && n == r.ContentLength)
		w.WriteHeader(status)
		return
	}
	pathHash := r.URL.Path[strings.LastIndexByte(r.URL.Path, '/')+1:]
	if query.Get("token") != pathHash {
		f.t.Errorf("token %q does not match path hash %q", query.Get("token"), pathHash)
	}
	switch req.Kind {
	case mmsChunk:
		f.mu.Lock()
		next := f.streamNext
		f.mu.Unlock()
		if req.ByteStart != next || req.ByteEnd-req.ByteStart != r.ContentLength {
			f.t.Errorf("chunk range [%d,%d) with %d bytes, want start %d", req.ByteStart, req.ByteEnd, r.ContentLength, next)
			f.finish(req, http.StatusConflict, false)
			w.WriteHeader(http.StatusConflict)
			return
		}
		writers := []io.Writer{f.streamHash}
		if f.keep {
			writers = append(writers, &f.received)
		}
		n, err := io.Copy(io.MultiWriter(writers...), r.Body)
		if err != nil || n != r.ContentLength {
			f.t.Errorf("chunk body read %d of %d bytes: %v", n, r.ContentLength, err)
			f.finish(req, http.StatusBadRequest, false)
			return
		}
		f.mu.Lock()
		f.streamNext = req.ByteEnd
		f.mu.Unlock()
		f.finish(req, http.StatusOK, true)
	case mmsFinalize:
		if r.ContentLength != 0 {
			f.t.Errorf("finalize has a %d-byte body", r.ContentLength)
		}
		sum := base64.URLEncoding.EncodeToString(f.streamHash.Sum(nil))
		if query.Get("final_hash") != sum || pathHash != sum {
			f.finish(req, http.StatusUnsupportedMediaType, true)
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		f.finish(req, http.StatusOK, true)
		_, _ = fmt.Fprintf(w, `{"url":"https://%s/final","direct_path":"/v/final","handle":"handle-1"}`, r.Host)
	case mmsSingle:
		hasher := sha256.New()
		writers := []io.Writer{hasher}
		if f.keep {
			f.single.Reset()
			writers = append(writers, &f.single)
		}
		n, err := io.Copy(io.MultiWriter(writers...), r.Body)
		if err != nil || n != r.ContentLength {
			f.finish(req, 0, false)
			return
		}
		if base64.URLEncoding.EncodeToString(hasher.Sum(nil)) != pathHash {
			f.finish(req, http.StatusUnsupportedMediaType, true)
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		f.finish(req, http.StatusOK, true)
		_, _ = fmt.Fprintf(w, `{"url":"https://%s/single","direct_path":"/v/single","handle":"handle-2"}`, r.Host)
	}
}

func (f *fakeMMS) finish(req *mmsRequest, status int, complete bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	req.Status = status
	req.Complete = complete
}

func (f *fakeMMS) snapshot() []mmsRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]mmsRequest, len(f.requests))
	for i, req := range f.requests {
		out[i] = *req
	}
	return out
}

// fakeMediaConns serves a sequence of media connections; a forced refresh moves to the next.
type fakeMediaConns struct {
	mu     sync.Mutex
	conns  []*MediaConn
	pos    int
	forced int
}

func (f *fakeMediaConns) get(_ context.Context, force bool) (*MediaConn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if force {
		f.forced++
		if f.pos+1 < len(f.conns) {
			f.pos++
		}
	}
	return f.conns[f.pos], nil
}

func mediaConnWith(auth string, hosts ...MediaConnHost) *MediaConn {
	return &MediaConn{Auth: auth, TTL: 3600, FetchedAt: time.Now(), Hosts: hosts}
}

func testUploadClient(httpClient *http.Client) *Client {
	return &Client{mediaHTTP: httpClient, Log: waLog.Noop}
}

func fastOptions() StreamUploadOptions {
	return StreamUploadOptions{MinBackoff: time.Millisecond, StallTimeout: 5 * time.Second, RequestTimeout: 30 * time.Second}
}

func checkDecrypts(t *testing.T, resp UploadResponse, mediaType MediaType, uploaded, plaintext []byte) {
	t.Helper()
	if got := sha256.Sum256(uploaded); !bytes.Equal(got[:], resp.FileEncSHA256) {
		t.Fatalf("uploaded bytes hash to %x, response says %x", got, resp.FileEncSHA256)
	}
	if want := sha256.Sum256(plaintext); !bytes.Equal(want[:], resp.FileSHA256) {
		t.Fatalf("FileSHA256 %x, want %x", resp.FileSHA256, want)
	}
	if resp.FileLength != uint64(len(plaintext)) {
		t.Fatalf("FileLength %d, want %d", resp.FileLength, len(plaintext))
	}
	iv, cipherKey, macKey, _ := getMediaKeys(resp.MediaKey, mediaType)
	ciphertext, mac := uploaded[:len(uploaded)-mediaHMACLength], uploaded[len(uploaded)-mediaHMACLength:]
	h := hmac.New(sha256.New, macKey)
	h.Write(iv)
	h.Write(ciphertext)
	if !hmac.Equal(h.Sum(nil)[:mediaHMACLength], mac) {
		t.Fatal("uploaded MAC does not verify")
	}
	decrypted, err := cbcutil.Decrypt(cipherKey, iv, bytes.Clone(ciphertext))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decrypted, plaintext) {
		t.Fatal("uploaded ciphertext does not decrypt to the plaintext")
	}
}

func queryKeys(rawQuery string) []string {
	var keys []string
	for _, part := range strings.Split(rawQuery, "&") {
		keys = append(keys, part[:strings.IndexByte(part, '=')])
	}
	return keys
}

func TestUploadStreamSingleRequest(t *testing.T) {
	mms := newFakeMMS(t)
	mms.keep = true
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("auth-1", MediaConnHost{Hostname: "mmg.test"})}}
	cli := testUploadClient(mms.httpClient())
	src := &patternSource{size: 3*1024*1024 + 5, seed: 1}
	resp, err := cli.uploadStream(context.Background(), src, MediaImage, fastOptions(), conns.get)
	if err != nil {
		t.Fatal(err)
	}
	requests := mms.snapshot()
	if len(requests) != 1 || requests[0].Kind != mmsSingle {
		t.Fatalf("requests %+v, want one single request", requests)
	}
	req := requests[0]
	if req.Host != "mmg.test" || !strings.HasPrefix(req.Path, "/mms/image/") {
		t.Fatalf("request to %s%s", req.Host, req.Path)
	}
	if got := strings.Join(queryKeys(req.RawQuery), ","); got != "auth,token,media_id" {
		t.Fatalf("query keys %s", got)
	}
	if req.Length != encryptedMediaLength(src.size) {
		t.Fatalf("Content-Length %d, want %d", req.Length, encryptedMediaLength(src.size))
	}
	if src.opens.Load() != 2 {
		t.Fatalf("source opened %d times, want 2", src.opens.Load())
	}
	if resp.DirectPath != "/v/single" || resp.Handle != "handle-2" || resp.URL == "" {
		t.Fatalf("response %+v", resp)
	}
	checkDecrypts(t, resp, MediaImage, mms.single.Bytes(), src.bytes(t))
}

func TestUploadStreamChunkedDocument(t *testing.T) {
	mms := newFakeMMS(t)
	mms.keep = true
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("auth-1", MediaConnHost{Hostname: "mmg.test"})}}
	cli := testUploadClient(mms.httpClient())
	src := &patternSource{size: 3*1024*1024 + 512*1024 + 7, seed: 2}
	opts := fastOptions()
	opts.ChunkSize = 1024 * 1024
	var lastSent, lastTotal atomic.Int64
	opts.Progress = func(sent, total int64) {
		lastSent.Store(sent)
		lastTotal.Store(total)
	}
	resp, err := cli.uploadStream(context.Background(), src, MediaDocument, opts, conns.get)
	if err != nil {
		t.Fatal(err)
	}
	requests := mms.snapshot()
	encLen := encryptedMediaLength(src.size)
	wantChunks := int((encLen + opts.ChunkSize - 1) / opts.ChunkSize)
	if len(requests) != wantChunks+1 {
		t.Fatalf("%d requests, want %d chunks and a finalize", len(requests), wantChunks)
	}
	mediaID := requests[0].Query.Get("media_id")
	if id, err := strconv.ParseUint(mediaID, 10, 64); err != nil || id < 1 || id >= 1<<53 {
		t.Fatalf("media_id %q out of range", mediaID)
	}
	for i, req := range requests[:wantChunks] {
		start := int64(i) * opts.ChunkSize
		end := min(start+opts.ChunkSize, encLen)
		if req.Kind != mmsChunk || req.ByteStart != start || req.ByteEnd != end || req.Status != http.StatusOK {
			t.Fatalf("chunk %d: %+v, want [%d,%d)", i, req, start, end)
		}
		if got := strings.Join(queryKeys(req.RawQuery), ","); got != "auth,token,stream,bytestart,byteend,media_id" {
			t.Fatalf("chunk query keys %s", got)
		}
		if req.Query.Get("media_id") != mediaID {
			t.Fatal("media_id changed between requests")
		}
	}
	final := requests[wantChunks]
	if final.Kind != mmsFinalize || final.Status != http.StatusOK || final.Length != 0 {
		t.Fatalf("finalize %+v", final)
	}
	if got := strings.Join(queryKeys(final.RawQuery), ","); got != "auth,token,stream,final_hash,media_id" {
		t.Fatalf("finalize query keys %s", got)
	}
	if final.Query.Get("final_hash") != base64.URLEncoding.EncodeToString(resp.FileEncSHA256) || final.Query.Get("media_id") != mediaID {
		t.Fatalf("finalize query %s", final.RawQuery)
	}
	if resp.DirectPath != "/v/final" || resp.Handle != "handle-1" {
		t.Fatalf("response %+v", resp)
	}
	if lastSent.Load() != encLen || lastTotal.Load() != encLen {
		t.Fatalf("last progress %d/%d, want %d/%d", lastSent.Load(), lastTotal.Load(), encLen, encLen)
	}
	if src.opens.Load() != 2 {
		t.Fatalf("source opened %d times, want 2", src.opens.Load())
	}
	checkDecrypts(t, resp, MediaDocument, mms.received.Bytes(), src.bytes(t))
}

func TestUploadStreamChunkThreshold(t *testing.T) {
	// Encrypted lengths are whole AES blocks plus the 10-byte MAC, so this chunk
	// size is one an encrypted length can equal.
	const chunk = 64*1024 + mediaHMACLength
	cases := []struct {
		name      string
		mediaType MediaType
		plain     int64
		chunked   bool
	}{
		{"document at the chunk size", MediaDocument, 64*1024 - aes.BlockSize, false},
		{"document one block over", MediaDocument, 64 * 1024, true},
		{"video over the chunk size", MediaVideo, 4 * chunk, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mms := newFakeMMS(t)
			conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
			cli := testUploadClient(mms.httpClient())
			opts := fastOptions()
			opts.ChunkSize = chunk
			if tc.name == "document at the chunk size" && encryptedMediaLength(tc.plain) != chunk {
				t.Fatalf("encrypted length %d, want %d", encryptedMediaLength(tc.plain), chunk)
			}
			src := &patternSource{size: tc.plain, seed: 3}
			if _, err := cli.uploadStream(context.Background(), src, tc.mediaType, opts, conns.get); err != nil {
				t.Fatal(err)
			}
			requests := mms.snapshot()
			if got := requests[0].Kind == mmsChunk; got != tc.chunked {
				t.Fatalf("encrypted length %d: chunked %v, want %v", encryptedMediaLength(tc.plain), got, tc.chunked)
			}
		})
	}
}

func TestUploadStreamStatusRetries(t *testing.T) {
	cases := []struct {
		name     string
		statuses []int
		chunked  bool
		finalize bool
		attempts int
		wantErr  error
		status   int
	}{
		{name: "500 then success", statuses: []int{500}, attempts: 2},
		{name: "503 then success", statuses: []int{503}, attempts: 2},
		{name: "401 then success", statuses: []int{401}, attempts: 2},
		{name: "408 is final", statuses: []int{408}, attempts: 1, status: 408},
		{name: "404 is final", statuses: []int{404}, attempts: 1, status: 404},
		{name: "413 is final", statuses: []int{413}, attempts: 1, wantErr: ErrMediaTooLarge},
		{name: "415 is final", statuses: []int{415}, attempts: 1, wantErr: ErrMediaHashMismatch},
		{name: "507 is final", statuses: []int{507}, attempts: 1, wantErr: ErrMediaThrottled},
		{name: "500 four times", statuses: []int{500, 500, 500, 500}, attempts: 4, status: 500},
		{name: "chunk 500 then success", statuses: []int{500}, chunked: true, attempts: 2},
		{name: "chunk 507 is final", statuses: []int{507}, chunked: true, attempts: 1, wantErr: ErrMediaThrottled},
		{name: "chunk 413 is final", statuses: []int{413}, chunked: true, attempts: 1, wantErr: ErrMediaTooLarge},
		{name: "finalize 500 is final", statuses: []int{500}, chunked: true, finalize: true, attempts: 1, status: 500},
		{name: "finalize 401 is retried", statuses: []int{401}, chunked: true, finalize: true, attempts: 2},
		{name: "finalize 415 is final", statuses: []int{415}, chunked: true, finalize: true, attempts: 1, wantErr: ErrMediaHashMismatch},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mms := newFakeMMS(t)
			target := mmsSingle
			if tc.chunked {
				target = mmsChunk
			}
			if tc.finalize {
				target = mmsFinalize
			}
			var seen atomic.Int32
			mms.respond = func(req *mmsRequest) int {
				if req.Kind != target {
					return 0
				}
				n := int(seen.Add(1))
				if n <= len(tc.statuses) {
					return tc.statuses[n-1]
				}
				return 0
			}
			conns := &fakeMediaConns{conns: []*MediaConn{
				mediaConnWith("auth-1", MediaConnHost{Hostname: "mmg.test"}),
				mediaConnWith("auth-2", MediaConnHost{Hostname: "mmg.test"}),
			}}
			cli := testUploadClient(mms.httpClient())
			opts := fastOptions()
			mediaType := MediaImage
			size := int64(100 * 1024)
			if tc.chunked {
				mediaType = MediaDocument
				opts.ChunkSize = 64 * 1024
			}
			_, err := cli.uploadStream(context.Background(), &patternSource{size: size, seed: 4}, mediaType, opts, conns.get)
			var attempts []mmsRequest
			for _, req := range mms.snapshot() {
				if req.Kind == target && (target != mmsChunk || req.ByteStart == 0) {
					attempts = append(attempts, req)
				}
			}
			if len(attempts) != tc.attempts {
				t.Fatalf("%d attempts, want %d", len(attempts), tc.attempts)
			}
			switch {
			case tc.wantErr != nil:
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("error %v, want %v", err, tc.wantErr)
				}
			case tc.status != 0:
				var httpErr *MediaUploadHTTPError
				if !errors.As(err, &httpErr) || httpErr.StatusCode != tc.status {
					t.Fatalf("error %v, want status %d", err, tc.status)
				}
				if tc.finalize && !httpErr.Finalize {
					t.Fatal("finalize error not marked")
				}
			case err != nil:
				t.Fatal(err)
			}
			if tc.statuses[0] == http.StatusUnauthorized {
				if conns.forced != 1 {
					t.Fatalf("media connection refreshed %d times, want 1", conns.forced)
				}
				if attempts[1].Query.Get("auth") != "auth-2" {
					t.Fatalf("retry used auth %q, want the refreshed auth", attempts[1].Query.Get("auth"))
				}
			} else if conns.forced != 0 {
				t.Fatalf("media connection refreshed %d times without a 401", conns.forced)
			}
		})
	}
}

func TestUploadStreamChunkRetryMovesToFallbackHost(t *testing.T) {
	// Chunk attempts select hosts without the previous host, so the third attempt
	// goes to the listed fallback even when the selected host names its own
	// (WAWebMmsClientUploadStreamer.js:137-144).
	for _, nested := range []string{"", "nested.test"} {
		t.Run(fmt.Sprintf("nested=%q", nested), func(t *testing.T) {
			mms := newFakeMMS(t)
			const chunk = 64 * 1024
			var failures atomic.Int32
			mms.respond = func(req *mmsRequest) int {
				if req.Kind == mmsChunk && req.ByteStart == chunk && failures.Add(1) <= 2 {
					return http.StatusBadGateway
				}
				return 0
			}
			conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a",
				MediaConnHost{Hostname: "primary.test", FallbackHostname: nested},
				MediaConnHost{Hostname: "fallback.test", Fallback: true},
			)}}
			cli := testUploadClient(mms.httpClient())
			opts := fastOptions()
			opts.ChunkSize = chunk
			if _, err := cli.uploadStream(context.Background(), &patternSource{size: 3*chunk + 100, seed: 5}, MediaDocument, opts, conns.get); err != nil {
				t.Fatal(err)
			}
			var got []string
			for _, req := range mms.snapshot() {
				got = append(got, fmt.Sprintf("%s %s %d-%d %d", req.Kind, req.Host, req.ByteStart, req.ByteEnd, req.Status))
			}
			want := []string{
				"chunk primary.test 0-65536 200",
				"chunk primary.test 65536-131072 502",
				"chunk primary.test 65536-131072 502",
				"chunk fallback.test 65536-131072 200",
				"chunk primary.test 131072-196608 200",
				"chunk primary.test 196608-196730 200",
				"finalize primary.test 0-0 200",
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("requests:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
		})
	}
}

func TestUploadStreamSingleRequestHostOrder(t *testing.T) {
	mms := newFakeMMS(t)
	mms.respond = func(*mmsRequest) int { return http.StatusInternalServerError }
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a",
		MediaConnHost{Hostname: "primary.test", FallbackHostname: "nested.test"},
		MediaConnHost{Hostname: "fallback.test", Fallback: true},
	)}}
	cli := testUploadClient(mms.httpClient())
	_, err := cli.uploadStream(context.Background(), &patternSource{size: 1000, seed: 6}, MediaImage, fastOptions(), conns.get)
	var httpErr *MediaUploadHTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != 500 {
		t.Fatalf("error %v", err)
	}
	var hosts []string
	for _, req := range mms.snapshot() {
		hosts = append(hosts, req.Host)
	}
	if got := strings.Join(hosts, ","); got != "primary.test,primary.test,nested.test,fallback.test" {
		t.Fatalf("hosts %s", got)
	}
}

func TestUploadStreamHostPollSwitchesMidChunk(t *testing.T) {
	mms := newFakeMMS(t)
	mms.hold = func(req *mmsRequest) bool { return req.Host == "primary.test" && req.Kind == mmsChunk }
	// The first chunk reaches primary.test only after several poll intervals.
	mms.dialDelay = func(addr string) time.Duration {
		if strings.HasPrefix(addr, "primary.test:") {
			return 300 * time.Millisecond
		}
		return 0
	}
	firstChunk := make(chan struct{})
	var firstChunkOnce sync.Once
	mms.onRequest = func(req *mmsRequest) {
		if req.Host == "primary.test" && req.Kind == mmsChunk {
			firstChunkOnce.Do(func() { close(firstChunk) })
		}
	}
	conns := &fakeMediaConns{conns: []*MediaConn{
		mediaConnWith("auth-1", MediaConnHost{Hostname: "primary.test"}),
		mediaConnWith("auth-2", MediaConnHost{Hostname: "primary2.test"}),
	}}
	// The poll's refresh waits until the host holds the first chunk, so the switch
	// happens mid-chunk however long the connection takes.
	getConn := func(ctx context.Context, force bool) (*MediaConn, error) {
		if force {
			select {
			case <-firstChunk:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return conns.get(ctx, force)
	}
	cli := testUploadClient(mms.httpClient())
	opts := fastOptions()
	opts.ChunkSize = 16 * 1024 * 1024
	opts.HostPollInterval = 100 * time.Millisecond
	opts.MaxRetries = -1
	src := &patternSource{size: streamUploadHostSwitchThreshold + 1024*1024, seed: 7}
	if _, err := cli.uploadStream(context.Background(), src, MediaDocument, opts, getConn); err != nil {
		t.Fatal(err)
	}
	requests := mms.snapshot()
	if requests[0].Host != "primary.test" || requests[0].ByteStart != 0 {
		t.Fatalf("first request %+v", requests[0])
	}
	if requests[1].Host != "primary2.test" || requests[1].ByteStart != 0 || requests[1].ByteEnd != opts.ChunkSize || requests[1].Status != http.StatusOK {
		t.Fatalf("restarted request %+v, want the same range on primary2.test", requests[1])
	}
	if requests[1].Query.Get("auth") != "auth-2" {
		t.Fatalf("restart used auth %q", requests[1].Query.Get("auth"))
	}
	for _, req := range requests[2:] {
		if req.Host != "primary2.test" || req.Status != http.StatusOK {
			t.Fatalf("later request %+v", req)
		}
	}
}

func TestMaybeSwitchHost(t *testing.T) {
	primary := &uploadHost{hostname: "p1"}
	primary2 := &uploadHost{hostname: "p2"}
	fallback := &uploadHost{hostname: "f1", fallback: true}
	fallback2 := &uploadHost{hostname: "f2", fallback: true}
	const enough = streamUploadHostSwitchThreshold
	cases := []struct {
		name                   string
		current, oldSel, oldFb *uploadHost
		newSel, newFb          *uploadHost
		remaining              int64
		want                   string
		changed                bool
	}{
		{"too few bytes left", primary, primary, fallback, primary2, fallback, enough - 1, "p1", false},
		{"primary replaced", primary, primary, fallback, primary2, fallback, enough, "p2", true},
		{"primary unchanged", primary, primary, fallback, primary, fallback2, enough, "p1", false},
		{"on fallback, primary replaced", fallback, primary, fallback, primary2, fallback, enough, "p2", true},
		{"on fallback that was replaced", fallback, primary, fallback, primary, fallback2, enough, "p1", true},
		{"on fallback, nothing changed", fallback, primary, fallback, primary, fallback, enough, "f1", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, changed := maybeSwitchHost(tc.current, tc.oldSel, tc.oldFb, tc.newSel, tc.newFb, tc.remaining)
			if got.hostname != tc.want || changed != tc.changed {
				t.Fatalf("got %s %v, want %s %v", got.hostname, changed, tc.want, tc.changed)
			}
		})
	}
}

func TestSelectAttemptHost(t *testing.T) {
	selected := &uploadHost{hostname: "p", nested: "n"}
	fallback := &uploadHost{hostname: "f", fallback: true}
	var last *uploadHost
	var got []string
	for failCount := range 4 {
		host := selectAttemptHost(selected, fallback, last, failCount)
		got = append(got, host.hostname)
		last = host
	}
	if strings.Join(got, ",") != "p,p,n,f" {
		t.Fatalf("single-request hosts %v", got)
	}
	got = got[:0]
	for failCount := range 4 {
		got = append(got, selectAttemptHost(selected, fallback, nil, failCount).hostname)
	}
	if strings.Join(got, ",") != "p,p,f,f" {
		t.Fatalf("chunk hosts %v", got)
	}
	if host := selectAttemptHost(&uploadHost{hostname: "p"}, nil, nil, 3); host.hostname != "p" {
		t.Fatalf("without a fallback, got %s", host.hostname)
	}
}

func TestUploadHostsForUploadRules(t *testing.T) {
	mc := mediaConnWith("a",
		MediaConnHost{Hostname: "download-only.test", UploadTypes: []string{"image"}},
		MediaConnHost{Hostname: "docs.test", UploadTypes: []string{"document", "video"}},
		MediaConnHost{Hostname: "fb.test", Fallback: true},
	)
	selected, fallback := uploadHostsFor(mc, "document")
	if selected.hostname != "docs.test" || fallback.hostname != "fb.test" {
		t.Fatalf("selected %v fallback %v", selected, fallback)
	}
	selected, _ = uploadHostsFor(mediaConnWith("a", MediaConnHost{Hostname: "x", UploadTypes: []string{"image"}}), "document")
	if selected != nil {
		t.Fatalf("selected %v for a host without document uploads", selected)
	}
}

func TestUploadStreamSourceChangedBetweenPasses(t *testing.T) {
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunked=%v", chunked), func(t *testing.T) {
			mms := newFakeMMS(t)
			conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
			cli := testUploadClient(mms.httpClient())
			opts := fastOptions()
			opts.ChunkSize = 64 * 1024
			mediaType := MediaImage
			if chunked {
				mediaType = MediaDocument
			}
			src := &patternSource{size: 200 * 1024, seed: 8, changeOnOpen: 2}
			_, err := cli.uploadStream(context.Background(), src, mediaType, opts, conns.get)
			if !errors.Is(err, ErrUploadSourceChanged) {
				t.Fatalf("error %v, want ErrUploadSourceChanged", err)
			}
			for _, req := range mms.snapshot() {
				if req.Kind == mmsFinalize || (req.Kind == mmsSingle && req.Complete) {
					t.Fatalf("server received %+v after the source changed", req)
				}
			}
		})
	}
	t.Run("shorter on the second read", func(t *testing.T) {
		mms := newFakeMMS(t)
		conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
		cli := testUploadClient(mms.httpClient())
		src := &patternSource{size: 50 * 1024, seed: 9, shortOnOpen: 2}
		if _, err := cli.uploadStream(context.Background(), src, MediaImage, fastOptions(), conns.get); !errors.Is(err, ErrUploadSourceChanged) {
			t.Fatalf("error %v, want ErrUploadSourceChanged", err)
		}
	})
	t.Run("shorter than its size", func(t *testing.T) {
		cli := testUploadClient(http.DefaultClient)
		conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
		src := &patternSource{size: 50 * 1024, seed: 9, shortOnOpen: 1}
		if _, err := cli.uploadStream(context.Background(), src, MediaImage, fastOptions(), conns.get); !errors.Is(err, ErrUploadSourceChanged) {
			t.Fatalf("error %v, want ErrUploadSourceChanged", err)
		}
	})
}

func encryptForTest(t *testing.T, plaintext []byte, mediaType MediaType) []byte {
	t.Helper()
	iv, cipherKey, macKey, _ := getMediaKeys(bytes.Repeat([]byte{7}, 32), mediaType)
	ciphertext, err := cbcutil.Encrypt(cipherKey, iv, plaintext)
	if err != nil {
		t.Fatal(err)
	}
	h := hmac.New(sha256.New, macKey)
	h.Write(iv)
	h.Write(ciphertext)
	return append(ciphertext, h.Sum(nil)[:mediaHMACLength]...)
}

func TestUploadEncryptedStream(t *testing.T) {
	plaintext := (&patternSource{size: 300*1024 + 3, seed: 10}).bytes(t)
	encrypted := encryptForTest(t, plaintext, MediaDocument)
	sum := sha256.Sum256(encrypted)
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunked=%v", chunked), func(t *testing.T) {
			mms := newFakeMMS(t)
			mms.keep = true
			conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
			cli := testUploadClient(mms.httpClient())
			opts := fastOptions()
			if chunked {
				opts.ChunkSize = 100 * 1024
			}
			resp, err := cli.uploadEncryptedStream(context.Background(), bytesSource(encrypted), MediaDocument, sum[:], opts, conns.get)
			if err != nil {
				t.Fatal(err)
			}
			got := mms.single.Bytes()
			if chunked {
				got = mms.received.Bytes()
			}
			if !bytes.Equal(got, encrypted) || !bytes.Equal(resp.FileEncSHA256, sum[:]) || resp.MediaKey != nil {
				t.Fatalf("uploaded %d bytes, response %+v", len(got), resp)
			}
		})
		t.Run(fmt.Sprintf("wrong hash chunked=%v", chunked), func(t *testing.T) {
			mms := newFakeMMS(t)
			conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
			cli := testUploadClient(mms.httpClient())
			opts := fastOptions()
			if chunked {
				opts.ChunkSize = 100 * 1024
			}
			wrong := sha256.Sum256([]byte("other"))
			_, err := cli.uploadEncryptedStream(context.Background(), bytesSource(encrypted), MediaDocument, wrong[:], opts, conns.get)
			if !errors.Is(err, ErrMediaHashMismatch) {
				t.Fatalf("error %v, want ErrMediaHashMismatch", err)
			}
			for _, req := range mms.snapshot() {
				if req.Kind == mmsFinalize || (req.Kind == mmsSingle && req.Complete) {
					t.Fatalf("server received %+v with a wrong hash", req)
				}
			}
		})
	}
	t.Run("length not whole blocks", func(t *testing.T) {
		cli := testUploadClient(http.DefaultClient)
		conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
		if _, err := cli.uploadEncryptedStream(context.Background(), bytesSource(encrypted[1:]), MediaDocument, sum[:], fastOptions(), conns.get); err == nil {
			t.Fatal("accepted a length that is not whole AES blocks plus a MAC")
		}
	})
}

func TestUploadStreamVideoSidecar(t *testing.T) {
	mms := newFakeMMS(t)
	mms.keep = true
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	cli := testUploadClient(mms.httpClient())
	src := &patternSource{size: 200*1024 + 9, seed: 11}
	resp, err := cli.uploadStream(context.Background(), src, MediaVideo, fastOptions(), conns.get)
	if err != nil {
		t.Fatal(err)
	}
	iv, _, macKey, _ := getMediaKeys(resp.MediaKey, MediaVideo)
	want, err := makeStreamingSidecar(iv, macKey, bytes.NewReader(mms.single.Bytes()))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.StreamingSidecar) == 0 || !bytes.Equal(resp.StreamingSidecar, want) {
		t.Fatalf("sidecar has %d bytes, want %d matching bytes", len(resp.StreamingSidecar), len(want))
	}
	checkDecrypts(t, resp, MediaVideo, mms.single.Bytes(), src.bytes(t))
}

func TestUploadAudioStreamingSidecar(t *testing.T) {
	src := &patternSource{size: 200*1024 + 9, seed: 17}
	plain := src.bytes(t)
	// 200 KiB + 9 bytes -> 204816 ciphertext + 10 MAC = 204826 bytes -> ceil(204826 / 65536) = 4 chunks * 10 bytes = 40 bytes.
	const wantSidecarLen = 40

	t.Run("Upload", func(t *testing.T) {
		mms := newFakeMMS(t)
		mms.keep = true
		cli := testUploadClient(mms.httpClient())
		cli.mediaConnCache = mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})

		resp, err := cli.Upload(context.Background(), plain, MediaAudio)
		if err != nil {
			t.Fatal(err)
		}
		iv, _, macKey, _ := getMediaKeys(resp.MediaKey, MediaAudio)
		want, err := makeStreamingSidecar(iv, macKey, bytes.NewReader(mms.single.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.StreamingSidecar) != wantSidecarLen || !bytes.Equal(resp.StreamingSidecar, want) {
			t.Fatalf("sidecar has %d bytes, want %d matching bytes", len(resp.StreamingSidecar), len(want))
		}
		checkDecrypts(t, resp, MediaAudio, mms.single.Bytes(), plain)
	})

	t.Run("UploadReader", func(t *testing.T) {
		mms := newFakeMMS(t)
		mms.keep = true
		cli := testUploadClient(mms.httpClient())
		cli.mediaConnCache = mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})

		resp, err := cli.UploadReader(context.Background(), bytes.NewReader(plain), nil, MediaAudio)
		if err != nil {
			t.Fatal(err)
		}
		iv, _, macKey, _ := getMediaKeys(resp.MediaKey, MediaAudio)
		want, err := makeStreamingSidecar(iv, macKey, bytes.NewReader(mms.single.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.StreamingSidecar) != wantSidecarLen || !bytes.Equal(resp.StreamingSidecar, want) {
			t.Fatalf("sidecar has %d bytes, want %d matching bytes", len(resp.StreamingSidecar), len(want))
		}
		checkDecrypts(t, resp, MediaAudio, mms.single.Bytes(), plain)
	})

	t.Run("UploadStream", func(t *testing.T) {
		mms := newFakeMMS(t)
		mms.keep = true
		conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
		cli := testUploadClient(mms.httpClient())

		resp, err := cli.uploadStream(context.Background(), src, MediaAudio, fastOptions(), conns.get)
		if err != nil {
			t.Fatal(err)
		}
		iv, _, macKey, _ := getMediaKeys(resp.MediaKey, MediaAudio)
		want, err := makeStreamingSidecar(iv, macKey, bytes.NewReader(mms.single.Bytes()))
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.StreamingSidecar) != wantSidecarLen || !bytes.Equal(resp.StreamingSidecar, want) {
			t.Fatalf("sidecar has %d bytes, want %d matching bytes", len(resp.StreamingSidecar), len(want))
		}
		checkDecrypts(t, resp, MediaAudio, mms.single.Bytes(), plain)
	})

	t.Run("non-streamable media omits sidecar", func(t *testing.T) {
		mms := newFakeMMS(t)
		cli := testUploadClient(mms.httpClient())
		cli.mediaConnCache = mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})

		resp, err := cli.Upload(context.Background(), plain[:1024], MediaImage)
		if err != nil {
			t.Fatal(err)
		}
		if len(resp.StreamingSidecar) != 0 {
			t.Fatalf("MediaImage got %d-byte sidecar, want empty", len(resp.StreamingSidecar))
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func okResponse(r *http.Request) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(`{"url":"https://h/x","direct_path":"/v/x"}`)),
		Request:    r,
	}
}

func TestUploadStreamTimeouts(t *testing.T) {
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	t.Run("stalled body is retried", func(t *testing.T) {
		var calls atomic.Int32
		cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if calls.Add(1) == 1 {
				buf := make([]byte, 16)
				_, _ = io.ReadFull(r.Body, buf)
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			_, _ = io.Copy(io.Discard, r.Body)
			return okResponse(r), nil
		})})
		opts := fastOptions()
		opts.StallTimeout = 50 * time.Millisecond
		if _, err := cli.uploadStream(context.Background(), &patternSource{size: 64 * 1024, seed: 12}, MediaImage, opts, conns.get); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 2 {
			t.Fatalf("%d requests, want 2", calls.Load())
		}
	})
	t.Run("stall on every attempt", func(t *testing.T) {
		cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		})})
		opts := fastOptions()
		opts.StallTimeout = 30 * time.Millisecond
		opts.MaxRetries = 1
		_, err := cli.uploadStream(context.Background(), &patternSource{size: 1024, seed: 13}, MediaImage, opts, conns.get)
		if !errors.Is(err, ErrUploadStalled) {
			t.Fatalf("error %v, want ErrUploadStalled", err)
		}
	})
	t.Run("slow response hits the request timeout", func(t *testing.T) {
		var calls atomic.Int32
		cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			_, _ = io.Copy(io.Discard, r.Body)
			if calls.Add(1) == 1 {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return okResponse(r), nil
		})})
		opts := fastOptions()
		opts.RequestTimeout = 50 * time.Millisecond
		if _, err := cli.uploadStream(context.Background(), &patternSource{size: 1024, seed: 14}, MediaImage, opts, conns.get); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 2 {
			t.Fatalf("%d requests, want 2", calls.Load())
		}
	})
	t.Run("network error is retried", func(t *testing.T) {
		var calls atomic.Int32
		cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			_, _ = io.Copy(io.Discard, r.Body)
			if calls.Add(1) == 1 {
				return nil, errors.New("connection reset by peer")
			}
			return okResponse(r), nil
		})})
		if _, err := cli.uploadStream(context.Background(), &patternSource{size: 1024, seed: 15}, MediaImage, fastOptions(), conns.get); err != nil {
			t.Fatal(err)
		}
		if calls.Load() != 2 {
			t.Fatalf("%d requests, want 2", calls.Load())
		}
	})
	t.Run("network errors keep the auth token out", func(t *testing.T) {
		cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			_, _ = io.Copy(io.Discard, r.Body)
			return nil, errors.New("connection reset by peer")
		})})
		secretConns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("secret-auth", MediaConnHost{Hostname: "mmg.test"})}}
		opts := fastOptions()
		opts.MaxRetries = -1
		_, err := cli.uploadStream(context.Background(), &patternSource{size: 1024, seed: 15}, MediaImage, opts, secretConns.get)
		if err == nil || strings.Contains(err.Error(), "secret-auth") || !strings.Contains(err.Error(), "mmg.test") {
			t.Fatalf("error %v", err)
		}
	})
	t.Run("caller cancellation is not retried", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		var calls atomic.Int32
		cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			cancel()
			<-r.Context().Done()
			return nil, r.Context().Err()
		})})
		_, err := cli.uploadStream(ctx, &patternSource{size: 1024, seed: 16}, MediaImage, fastOptions(), conns.get)
		if !errors.Is(err, context.Canceled) || calls.Load() != 1 {
			t.Fatalf("error %v after %d requests", err, calls.Load())
		}
	})
	t.Run("missing direct_path is final", func(t *testing.T) {
		var calls atomic.Int32
		cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			_, _ = io.Copy(io.Discard, r.Body)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"url":"https://h/x"}`)), Request: r}, nil
		})})
		if _, err := cli.uploadStream(context.Background(), &patternSource{size: 1024, seed: 17}, MediaImage, fastOptions(), conns.get); err == nil || calls.Load() != 1 {
			t.Fatalf("error %v after %d requests", err, calls.Load())
		}
	})
}

// TestUploadStreamPeakMemory uploads a 300 MB document with the default chunk
// size and checks that the heap never holds more than one chunk plus 16 MiB.
// The fake host hashes as it reads, so it holds no chunk either.
func TestUploadStreamPeakMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("uploads 300 MB")
	}
	mms := newFakeMMS(t)
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	cli := testUploadClient(mms.httpClient())
	src := &patternSource{size: 300_000_000, seed: 18}

	runtime.GC()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	base := stats.HeapAlloc
	var peak atomic.Uint64
	stop := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		ticker := time.NewTicker(2 * time.Millisecond)
		defer ticker.Stop()
		var s runtime.MemStats
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
			}
			runtime.ReadMemStats(&s)
			if s.HeapAlloc > peak.Load() {
				peak.Store(s.HeapAlloc)
			}
		}
	}()
	resp, err := cli.uploadStream(context.Background(), src, MediaDocument, StreamUploadOptions{}, conns.get)
	close(stop)
	<-sampled
	if err != nil {
		t.Fatal(err)
	}
	chunks := 0
	for _, req := range mms.snapshot() {
		if req.Kind == mmsChunk {
			chunks++
		}
	}
	if chunks != 6 {
		t.Fatalf("%d chunks, want 6", chunks)
	}
	if resp.DirectPath == "" {
		t.Fatal("no direct path")
	}
	grew := int64(peak.Load()) - int64(base)
	limit := int64(DefaultStreamUploadChunkSize + 16*1024*1024)
	t.Logf("peak heap growth %d bytes, limit %d", grew, limit)
	if grew > limit {
		t.Fatalf("peak heap grew by %d bytes, above %d", grew, limit)
	}
}

func TestFormatUploadURL(t *testing.T) {
	hash := bytes.Repeat([]byte{0xfb, 0xff}, 16)
	got := FormatUploadURL(UploadURLParams{
		Host:      "mmg.test",
		MMSType:   "document",
		EncSHA256: hash,
		Auth:      "a b+c/d~e*f",
		Stream:    true,
		ByteStart: 52428800,
		ByteEnd:   104857600,
		MediaID:   42,
	})
	encoded := base64.URLEncoding.EncodeToString(hash)
	want := "https://mmg.test/mms/document/" + encoded +
		"?auth=a+b%2Bc%2Fd%7Ee*f&token=" + strings.ReplaceAll(encoded, "=", "%3D") +
		"&stream=1&bytestart=52428800&byteend=104857600&media_id=42"
	if got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	final := FormatUploadURL(UploadURLParams{Host: "h", MMSType: "document", EncSHA256: hash, Auth: "x", Stream: true, FinalHash: hash, MediaID: 1})
	if !strings.HasSuffix(final, "&stream=1&final_hash="+strings.ReplaceAll(encoded, "=", "%3D")+"&media_id=1") {
		t.Fatalf("finalize URL %s", final)
	}
	if id := NewUploadMediaID(); id < 1 || id >= 1<<53 {
		t.Fatalf("media ID %d out of range", id)
	}
}

func TestParseMediaConnHosts(t *testing.T) {
	node := waBinary.Node{
		Tag:   "media_conn",
		Attrs: waBinary.Attrs{"auth": "token", "ttl": "300", "auth_ttl": "21600", "max_buckets": "12"},
		Content: []waBinary.Node{
			{Tag: "host", Attrs: waBinary.Attrs{"hostname": "mmg.whatsapp.net", "fallback_hostname": "nested.test"}, Content: []waBinary.Node{
				{Tag: "upload", Content: []waBinary.Node{{Tag: "image"}, {Tag: "document"}}},
			}},
			{Tag: "host", Attrs: waBinary.Attrs{"hostname": "fallback.test", "type": "fallback"}},
		},
	}
	mc, err := parseMediaConn(node, waLog.Noop)
	if err != nil {
		t.Fatal(err)
	}
	if mc.Auth != "token" || len(mc.Hosts) != 2 {
		t.Fatalf("media conn %+v", mc)
	}
	first, second := mc.Hosts[0], mc.Hosts[1]
	if first.Fallback || first.FallbackHostname != "nested.test" || !first.SupportsUpload("document") || first.SupportsUpload("video") {
		t.Fatalf("first host %+v", first)
	}
	if !second.Fallback || !second.SupportsUpload("video") {
		t.Fatalf("second host %+v", second)
	}
}

// blockingSource returns data. On the open numbered blockOnOpen (1-based), its
// reader returns blockAfter bytes and then blocks in Read until it is closed,
// like a pipe whose writer stopped.
type blockingSource struct {
	data        []byte
	blockOnOpen int32
	blockAfter  int

	opens       atomic.Int32
	blocked     chan struct{}
	blockedOnce sync.Once

	mu      sync.Mutex
	readers []*blockingReader
}

func newBlockingSource(data []byte, blockOnOpen int32, blockAfter int) *blockingSource {
	return &blockingSource{data: data, blockOnOpen: blockOnOpen, blockAfter: blockAfter, blocked: make(chan struct{})}
}

func (s *blockingSource) Size() int64 { return int64(len(s.data)) }

func (s *blockingSource) Open(context.Context) (io.ReadCloser, error) {
	r := &blockingReader{src: s, block: -1, closed: make(chan struct{})}
	if s.opens.Add(1) == s.blockOnOpen {
		r.block = s.blockAfter
	}
	s.mu.Lock()
	s.readers = append(s.readers, r)
	s.mu.Unlock()
	return r, nil
}

// release unblocks every reader so a test that failed can unwind.
func (s *blockingSource) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.readers {
		r.closeOnce.Do(func() { close(r.closed) })
	}
}

// blockingCloses is the number of Close calls on the reader that blocks.
func (s *blockingSource) blockingCloses() int32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range s.readers {
		if r.block >= 0 {
			return r.closes.Load()
		}
	}
	return -1
}

type blockingReader struct {
	src       *blockingSource
	pos       int
	block     int
	closed    chan struct{}
	closeOnce sync.Once
	closes    atomic.Int32
}

func (r *blockingReader) Read(p []byte) (int, error) {
	end := len(r.src.data)
	if r.block >= 0 {
		if r.pos >= r.block {
			r.src.blockedOnce.Do(func() { close(r.src.blocked) })
			<-r.closed
			return 0, io.ErrClosedPipe
		}
		end = min(end, r.block)
	}
	if r.pos >= end {
		return 0, io.EOF
	}
	n := copy(p, r.src.data[r.pos:end])
	r.pos += n
	return n, nil
}

func (r *blockingReader) Close() error {
	r.closes.Add(1)
	r.closeOnce.Do(func() { close(r.closed) })
	return nil
}

// finishWithin runs upload and fails the test when it does not return within d.
// unblock releases whatever the upload waits on, so its goroutine can exit.
func finishWithin(t *testing.T, d time.Duration, unblock func(), upload func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- upload() }()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
		unblock()
		t.Fatalf("upload did not return within %s", d)
		return nil
	}
}

func TestUploadStreamClosesBlockedSource(t *testing.T) {
	errStop := errors.New("caller stopped the upload")
	plaintext := (&patternSource{size: 200 * 1024, seed: 30}).bytes(t)
	cases := []struct {
		name        string
		mediaType   MediaType
		blockOnOpen int32
		blockAfter  int
		stall       time.Duration
		wantErr     error
		wantChunks  int
	}{
		{name: "hash pass", mediaType: MediaImage, blockOnOpen: 1, blockAfter: 40 * 1024, wantErr: errStop},
		{name: "single request", mediaType: MediaImage, blockOnOpen: 2, blockAfter: 40 * 1024, wantErr: errStop},
		{name: "single request stall", mediaType: MediaImage, blockOnOpen: 2, blockAfter: 40 * 1024, stall: 100 * time.Millisecond, wantErr: ErrUploadStalled},
		{name: "chunk fill", mediaType: MediaDocument, blockOnOpen: 2, blockAfter: 64*1024 + 100, wantErr: errStop, wantChunks: 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mms := newFakeMMS(t)
			conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
			cli := testUploadClient(mms.httpClient())
			src := newBlockingSource(plaintext, tc.blockOnOpen, tc.blockAfter)
			t.Cleanup(src.release)
			opts := fastOptions()
			opts.ChunkSize = 64 * 1024
			opts.MaxRetries = -1
			ctx, cancel := context.WithCancelCause(context.Background())
			defer cancel(nil)
			if tc.stall > 0 {
				opts.StallTimeout = tc.stall
			} else {
				go func() {
					<-src.blocked
					cancel(errStop)
				}()
			}
			err := finishWithin(t, 5*time.Second, src.release, func() error {
				_, err := cli.uploadStream(ctx, src, tc.mediaType, opts, conns.get)
				return err
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error %v, want %v", err, tc.wantErr)
			}
			if closes := src.blockingCloses(); closes != 1 {
				t.Fatalf("blocked reader closed %d times, want 1", closes)
			}
			chunks := 0
			for _, req := range mms.snapshot() {
				if req.Kind == mmsFinalize || (req.Kind == mmsSingle && req.Complete) {
					t.Fatalf("server received %+v", req)
				}
				if req.Kind == mmsChunk && req.Status == http.StatusOK {
					chunks++
				}
			}
			if chunks != tc.wantChunks {
				t.Fatalf("%d chunks accepted, want %d", chunks, tc.wantChunks)
			}
		})
	}
}

func TestUploadStreamChunkRetryAfterTimeoutResendsChunk(t *testing.T) {
	const chunk = 64 * 1024
	mms := newFakeMMS(t)
	mms.keep = true
	var held atomic.Int32
	mms.hold = func(req *mmsRequest) bool {
		return req.Kind == mmsChunk && req.ByteStart == chunk && held.Add(1) == 1
	}
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	cli := testUploadClient(mms.httpClient())
	opts := fastOptions()
	opts.ChunkSize = chunk
	opts.RequestTimeout = 300 * time.Millisecond
	src := &patternSource{size: 3*chunk + 3, seed: 31}
	resp, err := cli.uploadStream(context.Background(), src, MediaDocument, opts, conns.get)
	if err != nil {
		t.Fatal(err)
	}
	if held.Load() < 2 {
		t.Fatalf("second chunk sent %d times, want a retry", held.Load())
	}
	checkDecrypts(t, resp, MediaDocument, mms.received.Bytes(), src.bytes(t))
}

func TestUploadStreamResponseBodyErrors(t *testing.T) {
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	cutOff := func() io.ReadCloser {
		return io.NopCloser(io.MultiReader(strings.NewReader(`{"url":"https://h/x",`), iotest.ErrReader(io.ErrUnexpectedEOF)))
	}
	malformed := func() io.ReadCloser { return io.NopCloser(strings.NewReader(`{"url":`)) }
	cases := []struct {
		name    string
		chunked bool
		first   func() io.ReadCloser
		calls   int32
		wantErr bool
	}{
		{name: "single read error is retried", first: cutOff, calls: 2},
		{name: "finalize read error is retried", chunked: true, first: cutOff, calls: 2},
		{name: "single malformed JSON is final", first: malformed, calls: 1, wantErr: true},
		{name: "finalize malformed JSON is final", chunked: true, first: malformed, calls: 1, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				_, _ = io.Copy(io.Discard, r.Body)
				query := r.URL.Query()
				if query.Get("stream") == "1" && !query.Has("final_hash") {
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
				}
				if calls.Add(1) == 1 {
					return &http.Response{StatusCode: http.StatusOK, Body: tc.first(), Request: r}, nil
				}
				return okResponse(r), nil
			})})
			opts := fastOptions()
			mediaType := MediaImage
			if tc.chunked {
				mediaType = MediaDocument
				opts.ChunkSize = 64 * 1024
			}
			resp, err := cli.uploadStream(context.Background(), &patternSource{size: 100 * 1024, seed: 32}, mediaType, opts, conns.get)
			if calls.Load() != tc.calls {
				t.Fatalf("%d response attempts, want %d (error %v)", calls.Load(), tc.calls, err)
			}
			if tc.wantErr != (err != nil) {
				t.Fatalf("error %v, want error %v", err, tc.wantErr)
			}
			if err == nil && resp.DirectPath != "/v/x" {
				t.Fatalf("response %+v", resp)
			}
		})
	}
}

// bigResponseBody is a 200 body that opens a JSON string and keeps it going
// for size bytes. read counts the bytes the client took.
type bigResponseBody struct {
	size int64
	read atomic.Int64
}

func (b *bigResponseBody) Read(p []byte) (int, error) {
	const prefix = `{"url":"`
	pos := b.read.Load()
	if pos >= b.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), b.size-pos))
	for i := range n {
		if at := pos + int64(i); at < int64(len(prefix)) {
			p[i] = prefix[at]
		} else {
			p[i] = 'a'
		}
	}
	b.read.Add(int64(n))
	return n, nil
}

func (b *bigResponseBody) Close() error { return nil }

func TestUploadResponseSizeLimit(t *testing.T) {
	const bodySize = 16 * 1024 * 1024
	// The client reads at most the limit plus one byte, and drainAndClose at most 64 KiB more.
	const maxRead = 2*maxUploadResponseSize + 1
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	padded := func(size int) string {
		body := `{"url":"https://h/x","direct_path":"/v/x"}`
		return body + strings.Repeat(" ", size-len(body))
	}
	cases := []struct {
		name    string
		chunked bool
		legacy  bool
		body    func() (io.ReadCloser, *bigResponseBody)
		wantErr bool
	}{
		{name: "single over the limit", body: func() (io.ReadCloser, *bigResponseBody) {
			b := &bigResponseBody{size: bodySize}
			return b, b
		}, wantErr: true},
		{name: "finalize over the limit", chunked: true, body: func() (io.ReadCloser, *bigResponseBody) {
			b := &bigResponseBody{size: bodySize}
			return b, b
		}, wantErr: true},
		{name: "Upload over the limit", legacy: true, body: func() (io.ReadCloser, *bigResponseBody) {
			b := &bigResponseBody{size: bodySize}
			return b, b
		}, wantErr: true},
		{name: "single at the limit", body: func() (io.ReadCloser, *bigResponseBody) {
			return io.NopCloser(strings.NewReader(padded(maxUploadResponseSize))), nil
		}},
		{name: "single one byte over the limit", body: func() (io.ReadCloser, *bigResponseBody) {
			return io.NopCloser(strings.NewReader(padded(maxUploadResponseSize + 1))), nil
		}, wantErr: true},
		{name: "Upload normal response", legacy: true, body: func() (io.ReadCloser, *bigResponseBody) {
			return io.NopCloser(strings.NewReader(`{"url":"https://h/x","direct_path":"/v/x"}`)), nil
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			var big *bigResponseBody
			cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				_, _ = io.Copy(io.Discard, r.Body)
				query := r.URL.Query()
				if query.Get("stream") == "1" && !query.Has("final_hash") {
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
				}
				calls.Add(1)
				var body io.ReadCloser
				body, big = tc.body()
				return &http.Response{StatusCode: http.StatusOK, Body: body, Request: r}, nil
			})})
			var resp UploadResponse
			var err error
			if tc.legacy {
				cli.mediaConnCache = mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})
				resp, err = cli.Upload(context.Background(), []byte("hello"), MediaImage)
			} else {
				opts := fastOptions()
				mediaType := MediaImage
				if tc.chunked {
					mediaType = MediaDocument
					opts.ChunkSize = 64 * 1024
				}
				resp, err = cli.uploadStream(context.Background(), &patternSource{size: 100 * 1024, seed: 33}, mediaType, opts, conns.get)
			}
			if !tc.wantErr {
				if err != nil || resp.DirectPath != "/v/x" {
					t.Fatalf("response %+v, error %v", resp, err)
				}
				return
			}
			if !errors.Is(err, errUploadResponseTooLarge) {
				t.Fatalf("error %v, want errUploadResponseTooLarge", err)
			}
			if calls.Load() != 1 {
				t.Fatalf("%d response attempts, want 1", calls.Load())
			}
			if big != nil && big.read.Load() > maxRead {
				t.Fatalf("client read %d response bytes, more than %d", big.read.Load(), maxRead)
			}
		})
	}
}

// openTimeoutSource blocks in its second Open until the context ends.
type openTimeoutSource struct {
	*patternSource
	blockOpen int32
	err       error
}

func (s openTimeoutSource) Open(ctx context.Context) (io.ReadCloser, error) {
	if s.opens.Load()+1 == s.blockOpen {
		s.opens.Add(1)
		if s.err != nil {
			return nil, s.err
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.patternSource.Open(ctx)
}

func TestUploadStreamOpenErrors(t *testing.T) {
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	errOpen := errors.New("source is gone")
	cases := []struct {
		name    string
		err     error
		opens   int32
		calls   int32
		wantErr error
	}{
		{name: "request timeout in Open is retried", opens: 3, calls: 1},
		{name: "source error in Open is final", err: errOpen, opens: 2, wantErr: errOpen},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				_, _ = io.Copy(io.Discard, r.Body)
				return okResponse(r), nil
			})})
			opts := fastOptions()
			opts.RequestTimeout = 50 * time.Millisecond
			src := openTimeoutSource{patternSource: &patternSource{size: 1024, seed: 34}, blockOpen: 2, err: tc.err}
			_, err := cli.uploadStream(context.Background(), src, MediaImage, opts, conns.get)
			if tc.wantErr == nil && err != nil {
				t.Fatal(err)
			} else if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error %v, want %v", err, tc.wantErr)
			}
			if src.opens.Load() != tc.opens || calls.Load() != tc.calls {
				t.Fatalf("%d opens and %d requests, want %d and %d", src.opens.Load(), calls.Load(), tc.opens, tc.calls)
			}
		})
	}
}

func TestUploadStreamHostPollDoesNotHoldAttempt(t *testing.T) {
	for _, lateResult := range []bool{false, true} {
		t.Run(fmt.Sprintf("late result during response=%v", lateResult), func(t *testing.T) {
			primary := mediaConnWith("auth-1", MediaConnHost{Hostname: "primary.test"})
			switched := mediaConnWith("auth-2", MediaConnHost{Hostname: "primary2.test"})
			pollStarted, pollReturned, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			var startOnce, releaseOnce, returnedOnce sync.Once
			releasePoll := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(releasePoll)
			// A forced refresh waits for release and ignores its context, as a wait
			// for mediaConnLock in refreshMediaConn does.
			get := func(_ context.Context, force bool) (*MediaConn, error) {
				if !force {
					return primary, nil
				}
				startOnce.Do(func() { close(pollStarted) })
				<-release
				defer returnedOnce.Do(func() { close(pollReturned) })
				return switched, nil
			}
			var calls atomic.Int32
			var hosts sync.Map
			cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				hosts.Store(r.URL.Host, true)
				_, _ = io.Copy(io.Discard, r.Body)
				<-pollStarted
				if !lateResult {
					return okResponse(r), nil
				}
				// Deliver the poll result while the client reads the response.
				body := readerFunc(func(p []byte) (int, error) {
					releasePoll()
					<-pollReturned
					time.Sleep(50 * time.Millisecond)
					if err := r.Context().Err(); err != nil {
						return 0, err
					}
					return copy(p, `{"url":"https://h/x","direct_path":"/v/x"}`), io.EOF
				})
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body), Request: r}, nil
			})})
			opts := fastOptions()
			opts.ChunkSize = 2 * streamUploadHostSwitchThreshold
			opts.HostPollInterval = time.Millisecond
			src := &patternSource{size: streamUploadHostSwitchThreshold + 1024, seed: 35}
			err := finishWithin(t, 5*time.Second, releasePoll, func() error {
				_, err := cli.uploadStream(context.Background(), src, MediaDocument, opts, get)
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			releasePoll()
			time.Sleep(50 * time.Millisecond)
			if calls.Load() != 1 {
				t.Fatalf("%d requests, want 1", calls.Load())
			}
			if _, ok := hosts.Load("primary2.test"); ok {
				t.Fatal("a late poll result restarted the request")
			}
		})
	}
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

func TestUploadStreamEarlyOKNeedsWholeBody(t *testing.T) {
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	plaintext := (&patternSource{size: 300*1024 + 3, seed: 36}).bytes(t)
	encrypted := encryptForTest(t, plaintext, MediaDocument)
	wrong := sha256.Sum256([]byte("other"))
	readPrefix := func(r *http.Request) (*http.Response, error) {
		_, _ = io.CopyN(io.Discard, r.Body, 1024)
		return okResponse(r), nil
	}
	readAll := func(r *http.Request) (*http.Response, error) {
		_, _ = io.Copy(io.Discard, r.Body)
		return okResponse(r), nil
	}
	cases := []struct {
		name      string
		encrypted bool
		src       UploadSource
		respond   func(*http.Request) (*http.Response, error)
		wantErr   error
	}{
		{name: "encrypted with a wrong hash, answered early", encrypted: true, src: bytesSource(encrypted), respond: readPrefix},
		{name: "source changed before the second pass, answered early", src: &patternSource{size: 300 * 1024, seed: 37, changeOnOpen: 2}, respond: readPrefix},
		{name: "encrypted with a wrong hash, answered after the error", encrypted: true, src: bytesSource(encrypted), respond: readAll, wantErr: ErrMediaHashMismatch},
		{name: "source changed, answered after the error", src: &patternSource{size: 300 * 1024, seed: 37, changeOnOpen: 2}, respond: readAll, wantErr: ErrUploadSourceChanged},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				return tc.respond(r)
			})})
			var err error
			if tc.encrypted {
				_, err = cli.uploadEncryptedStream(context.Background(), tc.src, MediaDocument, wrong[:], fastOptions(), conns.get)
			} else {
				_, err = cli.uploadStream(context.Background(), tc.src, MediaImage, fastOptions(), conns.get)
			}
			if err == nil {
				t.Fatal("accepted a 200 before the whole body was checked")
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Fatalf("error %v, want %v", err, tc.wantErr)
			}
			if calls.Load() != 1 {
				t.Fatalf("%d requests, want 1", calls.Load())
			}
		})
	}
}

type readCloser struct {
	io.Reader
	close func() error
}

func (r readCloser) Close() error { return r.close() }

// closeErrorSource returns err from Close on the reader of open onOpen.
type closeErrorSource struct {
	*patternSource
	onOpen int32
	err    error
}

func (s closeErrorSource) Open(ctx context.Context) (io.ReadCloser, error) {
	reader, err := s.patternSource.Open(ctx)
	if err != nil || s.opens.Load() != s.onOpen {
		return reader, err
	}
	return readCloser{Reader: reader, close: func() error { return s.err }}, nil
}

func TestUploadStreamReturnsSourceCloseError(t *testing.T) {
	errClose := errors.New("close failed")
	for _, chunked := range []bool{false, true} {
		t.Run(fmt.Sprintf("chunked=%v", chunked), func(t *testing.T) {
			mms := newFakeMMS(t)
			conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
			cli := testUploadClient(mms.httpClient())
			opts := fastOptions()
			mediaType := MediaImage
			if chunked {
				mediaType = MediaDocument
				opts.ChunkSize = 64 * 1024
			}
			src := closeErrorSource{patternSource: &patternSource{size: 200 * 1024, seed: 38}, onOpen: 2, err: errClose}
			if _, err := cli.uploadStream(context.Background(), src, mediaType, opts, conns.get); !errors.Is(err, errClose) {
				t.Fatalf("error %v, want the close error", err)
			}
		})
	}
}

// errAtSource returns its data, with a non-EOF error on the read that ends at
// errAt. Later reads continue normally.
type errAtSource struct {
	data  []byte
	errAt int
	err   error
}

func (s *errAtSource) Size() int64 { return int64(len(s.data)) }

func (s *errAtSource) Open(context.Context) (io.ReadCloser, error) {
	return io.NopCloser(&errAtReader{src: s}), nil
}

type errAtReader struct {
	src    *errAtSource
	pos    int
	failed bool
}

func (r *errAtReader) Read(p []byte) (int, error) {
	if r.pos >= len(r.src.data) {
		return 0, io.EOF
	}
	end := len(r.src.data)
	if !r.failed && r.pos < r.src.errAt {
		end = r.src.errAt
	}
	n := copy(p, r.src.data[r.pos:end])
	r.pos += n
	if !r.failed && r.pos == r.src.errAt {
		r.failed = true
		return n, r.src.err
	}
	return n, nil
}

func TestUploadStreamKeepsErrorWithFinalBytes(t *testing.T) {
	errSource := errors.New("source failed with its last bytes")
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	t.Run("plaintext", func(t *testing.T) {
		mms := newFakeMMS(t)
		cli := testUploadClient(mms.httpClient())
		data := (&patternSource{size: 2 * mediaEncryptBufferSize, seed: 39}).bytes(t)
		src := &errAtSource{data: data, errAt: len(data), err: errSource}
		if _, err := cli.uploadStream(context.Background(), src, MediaImage, fastOptions(), conns.get); !errors.Is(err, errSource) {
			t.Fatalf("error %v, want the source error", err)
		}
	})
	t.Run("encrypted at a chunk boundary", func(t *testing.T) {
		mms := newFakeMMS(t)
		cli := testUploadClient(mms.httpClient())
		encrypted := encryptForTest(t, (&patternSource{size: 300 * 1024, seed: 40}).bytes(t), MediaDocument)
		sum := sha256.Sum256(encrypted)
		opts := fastOptions()
		opts.ChunkSize = 100 * 1024
		src := &errAtSource{data: encrypted, errAt: int(opts.ChunkSize), err: errSource}
		if _, err := cli.uploadEncryptedStream(context.Background(), src, MediaDocument, sum[:], opts, conns.get); !errors.Is(err, errSource) {
			t.Fatalf("error %v, want the source error", err)
		}
		for _, req := range mms.snapshot() {
			if req.Kind == mmsFinalize {
				t.Fatal("finalized after a source error")
			}
		}
	})
}

func TestDecodeUploadResponse(t *testing.T) {
	errRead := errors.New("connection reset")
	valid := `{"url":"https://h/x","direct_path":"/v/x"}`
	// withError returns the last bytes of s and errRead from the same Read.
	withError := func(s string) io.Reader {
		rest := []byte(s)
		return readerFunc(func(p []byte) (int, error) {
			n := copy(p, rest)
			rest = rest[n:]
			if len(rest) == 0 {
				return n, errRead
			}
			return n, nil
		})
	}
	padTo := func(size int) string { return valid + strings.Repeat(" ", size-len(valid)) }
	cases := []struct {
		name    string
		body    io.Reader
		check   func(error) bool
		wantDir string
	}{
		{name: "one object", body: strings.NewReader(valid), wantDir: "/v/x"},
		{name: "trailing whitespace", body: strings.NewReader(valid + "\r\n \t"), wantDir: "/v/x"},
		{name: "trailing data", body: strings.NewReader(valid + "garbage"), check: func(err error) bool {
			var readErr *uploadResponseReadError
			return err != nil && !errors.As(err, &readErr) && !errors.Is(err, errUploadResponseTooLarge)
		}},
		{name: "two objects", body: strings.NewReader(valid + valid), check: func(err error) bool {
			var readErr *uploadResponseReadError
			return err != nil && !errors.As(err, &readErr) && !errors.Is(err, errUploadResponseTooLarge)
		}},
		{name: "read error within the limit", body: withError(valid), check: func(err error) bool {
			var readErr *uploadResponseReadError
			return errors.As(err, &readErr) && errors.Is(err, errRead)
		}},
		{name: "read error with the byte past the limit", body: withError(padTo(maxUploadResponseSize + 1)), check: func(err error) bool {
			var readErr *uploadResponseReadError
			return errors.Is(err, errUploadResponseTooLarge) && !errors.As(err, &readErr)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var result uploadResult
			err := decodeUploadResponse(tc.body, &result)
			if tc.check == nil {
				if err != nil || result.DirectPath != tc.wantDir {
					t.Fatalf("result %+v, error %v", result, err)
				}
				return
			}
			if !tc.check(err) {
				t.Fatalf("unexpected error %v", err)
			}
		})
	}
}

func TestUploadStreamChunkEarlyOKNeedsWholeChunk(t *testing.T) {
	conns := &fakeMediaConns{conns: []*MediaConn{mediaConnWith("a", MediaConnHost{Hostname: "mmg.test"})}}
	var chunks, finals atomic.Int32
	cli := testUploadClient(&http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
		if r.URL.Query().Has("final_hash") {
			finals.Add(1)
			return okResponse(r), nil
		}
		chunks.Add(1)
		_, _ = io.CopyN(io.Discard, r.Body, 1024)
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: r}, nil
	})})
	opts := fastOptions()
	opts.ChunkSize = 64 * 1024
	_, err := cli.uploadStream(context.Background(), &patternSource{size: 300 * 1024, seed: 38}, MediaDocument, opts, conns.get)
	if err == nil {
		t.Fatal("accepted a chunk the host answered before reading it")
	}
	if finals.Load() != 0 {
		t.Fatalf("%d finalize requests after a partly read chunk", finals.Load())
	}
	if chunks.Load() != 1 {
		t.Fatalf("%d chunk requests, want 1", chunks.Load())
	}
}
