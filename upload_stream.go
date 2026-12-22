// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/polymorfa/hypermeow/socket"
)

// The stream upload follows WhatsApp Web's MMS client in whatsapp-1057172481.
// Module and line references below point at that bundle.

// DefaultStreamUploadChunkSize is WhatsApp Web's document chunk size and the
// size above which it streams documents in chunks
// (WAWebMmsClientUploadStreamer.js:21-24,247-249).
const DefaultStreamUploadChunkSize = 50 * 1024 * 1024

const (
	// streamUploadHostSwitchThreshold is THRESHOLD in WAWebMediaHostsMaybeSwitchHost.js:2.
	// Documents above it poll upload hosts, and a host switch needs at least this many bytes left.
	streamUploadHostSwitchThreshold = 52428800
	// defaultStreamUploadHostPollInterval is SERVER_POLLING_INTERVAL in WAWebMmsClientPollMediaHosts.js:9.
	defaultStreamUploadHostPollInterval = 5 * time.Minute
	// Retries and the first backoff match WAWebMmsClientMmsBackoffOptions.js:2-5.
	defaultStreamUploadMaxRetries = 3
	defaultStreamUploadMinBackoff = time.Second

	defaultStreamUploadRequestTimeout = 5 * time.Minute
	defaultStreamUploadStallTimeout   = 30 * time.Second

	mediaEncryptBufferSize = 32 * 1024
)

// Errors returned by [Client.UploadStream] and [Client.UploadEncryptedStream].
var (
	// ErrMediaTooLarge means WhatsApp refused the upload with HTTP 413.
	ErrMediaTooLarge = errors.New("media upload refused as too large")
	// ErrMediaHashMismatch means the uploaded bytes do not match their hash: WhatsApp
	// answered HTTP 415, or the ciphertext given to UploadEncryptedStream did not
	// match its fileEncSHA256.
	ErrMediaHashMismatch = errors.New("media upload hash mismatch")
	// ErrMediaThrottled means WhatsApp answered HTTP 507. It is not retried.
	ErrMediaThrottled = errors.New("media upload throttled")
	// ErrUploadSourceChanged means the source returned different bytes or a different
	// length than in the first pass, or than its Size.
	ErrUploadSourceChanged = errors.New("upload source changed between reads")
	// ErrUploadStalled means a request body made no progress for StallTimeout.
	ErrUploadStalled = errors.New("media upload request stalled")
	// ErrNoUploadHost means the media connection lists no host that accepts the media type.
	ErrNoUploadHost = errors.New("media connection has no upload host for the media type")
)

// MediaUploadHTTPError is a non-200 answer from a WhatsApp upload host.
// errors.Is matches ErrMediaTooLarge for 413, ErrMediaHashMismatch for 415 and
// ErrMediaThrottled for 507.
type MediaUploadHTTPError struct {
	StatusCode int
	// Finalize is true for the final request of a chunked upload.
	Finalize bool
}

func (e *MediaUploadHTTPError) Error() string {
	stage := "upload"
	if e.Finalize {
		stage = "upload finalize"
	}
	return fmt.Sprintf("media %s failed with status code %d", stage, e.StatusCode)
}

// Is maps the statuses WhatsApp Web treats as final (WAWebMmsClientMmsUploadStream.js:11-13).
func (e *MediaUploadHTTPError) Is(target error) bool {
	switch target {
	case ErrMediaTooLarge:
		return e.StatusCode == http.StatusRequestEntityTooLarge
	case ErrMediaHashMismatch:
		return e.StatusCode == http.StatusUnsupportedMediaType
	case ErrMediaThrottled:
		return e.StatusCode == http.StatusInsufficientStorage
	}
	return false
}

// UploadSource yields the same bytes on every Open, starting at byte 0.
//
// The context passed to Open is canceled when the request that reads it ends.
// The upload closes each reader once. It closes a reader when the upload's
// context is canceled or a request ends early, so Close may be called while a
// Read is blocked, to abort it.
type UploadSource interface {
	Open(ctx context.Context) (io.ReadCloser, error)
	// Size is the exact length in bytes.
	Size() int64
}

// StreamUploadOptions tunes [Client.UploadStream] and [Client.UploadEncryptedStream].
// Zero values select the defaults.
type StreamUploadOptions struct {
	// ChunkSize is the chunk size for documents, and documents whose encrypted length
	// is above it are sent in chunks. Default DefaultStreamUploadChunkSize. Other
	// media types are always sent in one request.
	ChunkSize int64
	// RequestTimeout bounds each HTTP request. Default 5 minutes; negative disables it.
	RequestTimeout time.Duration
	// StallTimeout cancels a request whose body makes no progress for this long.
	// Default 30 seconds; negative disables it.
	StallTimeout time.Duration
	// MaxRetries is the number of retries after a failed request. Default 3;
	// negative disables retries.
	MaxRetries int
	// MinBackoff is the wait before the first retry; it doubles after each failure.
	// Default 1 second.
	MinBackoff time.Duration
	// HostPollInterval is how often a document above 50 MiB checks the media
	// connection for a new upload host. Default 5 minutes; negative disables it.
	HostPollInterval time.Duration
	// MMSType overrides the upload path type, such as "sticker" with MediaImage keys.
	MMSType string
	// Progress receives the encrypted bytes sent so far and the encrypted total.
	// It is called from the HTTP transport goroutine. The count can go back when a
	// request is retried.
	Progress func(sent, total int64)
}

func (o StreamUploadOptions) normalized() StreamUploadOptions {
	if o.ChunkSize <= 0 {
		o.ChunkSize = DefaultStreamUploadChunkSize
	}
	if o.RequestTimeout == 0 {
		o.RequestTimeout = defaultStreamUploadRequestTimeout
	}
	if o.StallTimeout == 0 {
		o.StallTimeout = defaultStreamUploadStallTimeout
	}
	if o.MaxRetries == 0 {
		o.MaxRetries = defaultStreamUploadMaxRetries
	} else if o.MaxRetries < 0 {
		o.MaxRetries = 0
	}
	if o.MinBackoff <= 0 {
		o.MinBackoff = defaultStreamUploadMinBackoff
	}
	if o.HostPollInterval == 0 {
		o.HostPollInterval = defaultStreamUploadHostPollInterval
	}
	return o
}

var mmsTypePattern = regexp.MustCompile(`^[a-z0-9-]+$`)

// UploadStream encrypts the plaintext from src and uploads it without holding the
// file in memory. It reads src twice: once to hash and once to upload. A retried
// single-request upload opens src again. A chunked upload keeps the current chunk
// in memory, at most ChunkSize bytes, and re-sends it on a retry.
//
// Documents whose encrypted length is above ChunkSize use WhatsApp Web's chunked
// form: one request per byte range, then a finalize request. Everything else is
// one request. Errors from src are returned without a retry.
//
// On js/wasm, Go's Fetch transport reads each request body into memory before
// it sends it. There a single request holds the whole encrypted file, and only
// the chunked form bounds memory.
func (cli *Client) UploadStream(ctx context.Context, src UploadSource, mediaType MediaType, opts StreamUploadOptions) (UploadResponse, error) {
	if cli == nil {
		return UploadResponse{}, ErrClientIsNil
	}
	return cli.uploadStream(ctx, src, mediaType, opts, cli.refreshMediaConn)
}

// UploadEncryptedStream uploads ciphertext followed by its 10-byte MAC, as the
// caller encrypted it. fileEncSHA256 is the SHA-256 of those bytes. The returned
// response has no media key, plaintext hash or plaintext length.
//
// Each attempt reads src once and checks the hash before the last bytes are sent;
// a mismatch returns ErrMediaHashMismatch. The js/wasm note on UploadStream
// applies here too.
func (cli *Client) UploadEncryptedStream(ctx context.Context, src UploadSource, mediaType MediaType, fileEncSHA256 []byte, opts StreamUploadOptions) (UploadResponse, error) {
	if cli == nil {
		return UploadResponse{}, ErrClientIsNil
	}
	return cli.uploadEncryptedStream(ctx, src, mediaType, fileEncSHA256, opts, cli.refreshMediaConn)
}

type mediaConnFunc func(ctx context.Context, force bool) (*MediaConn, error)

func (cli *Client) newStreamUploader(src UploadSource, mediaType MediaType, opts StreamUploadOptions, mediaConn mediaConnFunc) (*streamUploader, error) {
	if src == nil {
		return nil, errors.New("upload source is nil")
	}
	if cli.MessengerConfig != nil {
		return nil, errors.New("stream uploads are not supported for Messenger clients")
	}
	opts = opts.normalized()
	mmsType := opts.MMSType
	if mmsType == "" {
		var ok bool
		mmsType, ok = mediaTypeToMMSType[mediaType]
		if !ok {
			return nil, fmt.Errorf("%w %q", ErrUnknownMediaType, mediaType)
		}
	} else if !mmsTypePattern.MatchString(mmsType) {
		return nil, fmt.Errorf("invalid MMS type %q", mmsType)
	}
	return &streamUploader{
		cli:       cli,
		opts:      opts,
		mmsType:   mmsType,
		mediaID:   NewUploadMediaID(),
		mediaConn: mediaConn,
		src:       src,
	}, nil
}

func (cli *Client) uploadStream(ctx context.Context, src UploadSource, mediaType MediaType, opts StreamUploadOptions, mediaConn mediaConnFunc) (resp UploadResponse, err error) {
	su, err := cli.newStreamUploader(src, mediaType, opts, mediaConn)
	if err != nil {
		return resp, err
	}
	plainSize := src.Size()
	if plainSize < 0 {
		return resp, fmt.Errorf("upload source size %d is negative", plainSize)
	}
	resp.FileLength = uint64(plainSize)
	resp.MediaKey = make([]byte, 32)
	if _, err = rand.Read(resp.MediaKey); err != nil {
		return resp, fmt.Errorf("failed to generate media key: %w", err)
	}
	iv, cipherKey, macKey, _ := getMediaKeys(resp.MediaKey, mediaType)
	block, err := aes.NewCipher(cipherKey)
	if err != nil {
		return resp, fmt.Errorf("failed to create cipher: %w", err)
	}
	su.encLen = encryptedMediaLength(plainSize)

	// Pass 1: hash the plaintext and ciphertext, and build the streaming sidecar.
	pass1, err := su.openEncrypted(ctx, block, iv, macKey, plainSize, nil)
	if err != nil {
		return resp, err
	}
	finishPass1 := closeOnCancel(ctx, pass1)
	if mediaType == MediaVideo || mediaType == MediaAudio {
		resp.StreamingSidecar, err = sidecarFromStream(iv, macKey, pass1)
	} else {
		_, err = io.Copy(io.Discard, pass1)
	}
	closeErr := finishPass1()
	if ctx.Err() != nil {
		return resp, context.Cause(ctx)
	} else if err != nil {
		return resp, fmt.Errorf("failed to hash upload source: %w", err)
	} else if closeErr != nil {
		return resp, fmt.Errorf("failed to close upload source: %w", closeErr)
	}
	resp.FileSHA256 = pass1.plainSum
	resp.FileEncSHA256 = pass1.encSum
	su.encHash = pass1.encSum

	// Pass 2 encrypts again with the same key and IV, which gives the same ciphertext,
	// and checks the plaintext hash before the final block leaves the client.
	openBody := func(ctx context.Context) (io.ReadCloser, error) {
		return su.openEncrypted(ctx, block, iv, macKey, plainSize, resp.FileSHA256)
	}
	err = su.upload(ctx, openBody, &resp)
	return resp, err
}

func (cli *Client) uploadEncryptedStream(ctx context.Context, src UploadSource, mediaType MediaType, fileEncSHA256 []byte, opts StreamUploadOptions, mediaConn mediaConnFunc) (resp UploadResponse, err error) {
	su, err := cli.newStreamUploader(src, mediaType, opts, mediaConn)
	if err != nil {
		return resp, err
	}
	if len(fileEncSHA256) != sha256.Size {
		return resp, fmt.Errorf("fileEncSHA256 must contain %d bytes", sha256.Size)
	}
	size := src.Size()
	if size < aes.BlockSize+mediaHMACLength || (size-mediaHMACLength)%aes.BlockSize != 0 {
		return resp, fmt.Errorf("encrypted media length %d is not whole AES blocks plus a %d-byte MAC", size, mediaHMACLength)
	}
	su.encLen = size
	su.encHash = bytes.Clone(fileEncSHA256)
	resp.FileEncSHA256 = su.encHash
	openBody := func(ctx context.Context) (io.ReadCloser, error) {
		reader, err := src.Open(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to open upload source: %w", err)
		}
		return &hashCheckReader{src: reader, remaining: size, hash: sha256.New(), want: su.encHash}, nil
	}
	err = su.upload(ctx, openBody, &resp)
	return resp, err
}

// encryptedMediaLength is the CBC ciphertext with PKCS#7 padding plus the 10-byte MAC.
func encryptedMediaLength(plainSize int64) int64 {
	return (plainSize/aes.BlockSize+1)*aes.BlockSize + mediaHMACLength
}

type streamUploader struct {
	cli       *Client
	opts      StreamUploadOptions
	mmsType   string
	mediaID   uint64
	mediaConn mediaConnFunc
	src       UploadSource

	encLen  int64
	encHash []byte

	// forceRefresh asks the next attempt for a new media connection, after a 401
	// or when no host accepts the media type.
	forceRefresh bool
}

func (su *streamUploader) debugf(msg string, args ...any) {
	if su.cli.Log != nil {
		su.cli.Log.Debugf(msg, args...)
	}
}

func (su *streamUploader) isDocument() bool {
	return su.mmsType == mediaTypeToMMSType[MediaDocument]
}

// chunked is shouldUseStreamingUpload (WAWebMmsClientUploadStreamer.js:21-24), applied
// to the encrypted length as WAWebMmsClientUploadMethod.js:38 does.
func (su *streamUploader) chunked() bool {
	return su.isDocument() && su.encLen > su.opts.ChunkSize
}

// pollsHosts is shouldPollUploadHosts (WAWebMmsClientPollMediaHosts.js:10-12).
func (su *streamUploader) pollsHosts() bool {
	return su.opts.HostPollInterval > 0 && su.isDocument() && su.encLen > streamUploadHostSwitchThreshold
}

func (su *streamUploader) openEncrypted(ctx context.Context, block cipher.Block, iv, macKey []byte, plainSize int64, wantPlainSum []byte) (*mediaEncryptReader, error) {
	reader, err := su.src.Open(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to open upload source: %w", err)
	}
	mac := hmac.New(sha256.New, macKey)
	mac.Write(iv)
	return &mediaEncryptReader{
		src:          reader,
		cbc:          cipher.NewCBCEncrypter(block, iv),
		mac:          mac,
		plainHash:    sha256.New(),
		encHash:      sha256.New(),
		expected:     plainSize,
		wantPlainSum: wantPlainSum,
		buf:          make([]byte, mediaEncryptBufferSize+aes.BlockSize),
	}, nil
}

type openBodyFunc func(ctx context.Context) (io.ReadCloser, error)

func (su *streamUploader) upload(ctx context.Context, openBody openBodyFunc, resp *UploadResponse) error {
	if su.chunked() {
		return su.uploadChunked(ctx, openBody, resp)
	}
	result, err := su.send(ctx, uploadRequest{
		kind:        requestSingle,
		length:      su.encLen,
		remaining:   su.encLen,
		openBody:    openBody,
		progressAdd: 0,
	})
	if err != nil {
		return err
	}
	result.copyTo(resp)
	return nil
}

// uploadChunked follows UploadStreamer.uploadCompleteFile
// (WAWebMmsClientUploadStreamer.js:31-48): each chunk is one request with its
// byte range, then a finalize request carries final_hash.
func (su *streamUploader) uploadChunked(ctx context.Context, openBody openBodyFunc, resp *UploadResponse) error {
	body, err := openBody(ctx)
	if err != nil {
		return err
	}
	// No request reads the source while a chunk is filled, so only ctx can
	// unblock that read.
	finishBody := closeOnCancel(ctx, body)
	defer finishBody()
	readError := func(err error) error {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		return uploadSourceReadError(err)
	}
	chunk := make([]byte, min(su.opts.ChunkSize, su.encLen))
	for start := int64(0); start < su.encLen; {
		length := min(su.opts.ChunkSize, su.encLen-start)
		if n, err := readFull(body, chunk[:length]); int64(n) < length || (err != nil && !errors.Is(err, io.EOF)) {
			return readError(err)
		}
		data := chunk[:length]
		_, err = su.send(ctx, uploadRequest{
			kind:      requestChunk,
			byteStart: start,
			byteEnd:   start + length,
			length:    length,
			remaining: su.encLen - start,
			openBody: func(context.Context) (io.ReadCloser, error) {
				return io.NopCloser(bytes.NewReader(data)), nil
			},
			replayable:  true,
			progressAdd: start,
		})
		if err != nil {
			return err
		}
		start += length
	}
	var extra [1]byte
	if n, extraErr := body.Read(extra[:]); n > 0 {
		return fmt.Errorf("%w: more bytes than its size", ErrUploadSourceChanged)
	} else if extraErr != nil && !errors.Is(extraErr, io.EOF) {
		return readError(extraErr)
	}
	if err = finishBody(); ctx.Err() != nil {
		return context.Cause(ctx)
	} else if err != nil {
		return fmt.Errorf("failed to close upload source: %w", err)
	}
	result, err := su.send(ctx, uploadRequest{kind: requestFinalize, finalHash: su.encHash})
	if err != nil {
		return err
	}
	result.copyTo(resp)
	return nil
}

// closeOnCancel closes r when ctx is canceled, so a Read blocked on the source
// returns. The returned finish stops that and closes r once. It returns the
// error from Close, or nil when ctx closed r; callers check ctx for that case.
func closeOnCancel(ctx context.Context, r io.Closer) (finish func() error) {
	closeOnce := sync.OnceValue(r.Close)
	stop := context.AfterFunc(ctx, func() { _ = closeOnce() })
	return func() error {
		if !stop() {
			_ = closeOnce()
			return nil
		}
		return closeOnce()
	}
}

// readFull reads into buf until it is full or r returns an error. Unlike
// io.ReadFull it keeps an error that arrives with the bytes that fill buf, and
// it reports a short read as the reader's own io.EOF.
func readFull(r io.Reader, buf []byte) (n int, err error) {
	for n < len(buf) && err == nil {
		var nn int
		nn, err = r.Read(buf[n:])
		n += nn
	}
	return n, err
}

func uploadSourceReadError(err error) error {
	if errors.Is(err, ErrUploadSourceChanged) || errors.Is(err, ErrMediaHashMismatch) {
		return err
	}
	if errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) {
		return fmt.Errorf("%w: fewer bytes than its size", ErrUploadSourceChanged)
	}
	return fmt.Errorf("failed to read upload source: %w", err)
}

type uploadRequestKind int

const (
	requestSingle uploadRequestKind = iota
	requestChunk
	requestFinalize
)

type uploadRequest struct {
	kind      uploadRequestKind
	byteStart int64
	byteEnd   int64
	finalHash []byte
	// length is the body length; zero for finalize.
	length int64
	// remaining is the encrypted bytes not yet accepted, for host switching.
	remaining int64
	openBody  openBodyFunc
	// replayable bodies may be re-read by the HTTP transport.
	replayable  bool
	progressAdd int64
}

type uploadResult struct {
	URL        string `json:"url"`
	DirectPath string `json:"direct_path"`
	Handle     string `json:"handle"`
	ObjectID   string `json:"object_id"`
}

func (r *uploadResult) copyTo(resp *UploadResponse) {
	resp.URL = r.URL
	resp.DirectPath = r.DirectPath
	resp.Handle = r.Handle
	resp.ObjectID = r.ObjectID
}

// send runs one request with WhatsApp Web's retry policy: up to MaxRetries retries
// with exponential backoff that counts the failed attempt's duration
// (WAExponentialBackoffIterator.js:8-15, WABackoff.js:8,26-29).
func (su *streamUploader) send(ctx context.Context, req uploadRequest) (*uploadResult, error) {
	var lastHost *uploadHost
	for failCount := 0; ; failCount++ {
		started := time.Now()
		result, err := su.attempt(ctx, req, failCount, &lastHost)
		if err == nil {
			return result, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, context.Cause(ctx)
		}
		var attemptErr *uploadAttemptError
		if !errors.As(err, &attemptErr) || !attemptErr.retryable || failCount >= su.opts.MaxRetries {
			return nil, unwrapAttemptError(err)
		}
		su.debugf("Media upload attempt %d failed, retrying: %v", failCount+1, attemptErr.err)
		delay := su.opts.MinBackoff<<failCount - time.Since(started)
		if delay > 0 {
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, context.Cause(ctx)
			case <-timer.C:
			}
		}
	}
}

type uploadAttemptError struct {
	err       error
	retryable bool
}

func (e *uploadAttemptError) Error() string { return e.err.Error() }
func (e *uploadAttemptError) Unwrap() error { return e.err }

func unwrapAttemptError(err error) error {
	var attemptErr *uploadAttemptError
	if errors.As(err, &attemptErr) {
		return attemptErr.err
	}
	return err
}

func retryable(err error) error { return &uploadAttemptError{err: err, retryable: true} }
func final(err error) error     { return &uploadAttemptError{err: err} }

// attempt picks the host for this attempt and sends the request. A host change
// found by polling restarts the request on the new host without counting a
// failure (WAWebMmsClientUploadStreamer.js:148-188).
func (su *streamUploader) attempt(ctx context.Context, req uploadRequest, failCount int, lastHost **uploadHost) (*uploadResult, error) {
	force := su.forceRefresh
	su.forceRefresh = false
	mc, err := su.mediaConn(ctx, force)
	if err != nil {
		return nil, retryable(fmt.Errorf("failed to refresh media connections: %w", err))
	}
	selected, fallback := uploadHostsFor(mc, su.mmsType)
	if selected == nil {
		su.forceRefresh = true
		return nil, retryable(ErrNoUploadHost)
	}
	var host *uploadHost
	switch req.kind {
	case requestFinalize:
		// Finalize always uses the selected host (WAWebMmsClientUploadStreamer.js:199-212).
		host = selected
	case requestChunk:
		// The chunk streamer passes no previous host (WAWebMmsClientUploadStreamer.js:137-144).
		host = selectAttemptHost(selected, fallback, nil, failCount)
	default:
		host = selectAttemptHost(selected, fallback, *lastHost, failCount)
	}
	*lastHost = host
	auth := mc.Auth
	for {
		result, switched, err := su.roundTrip(ctx, req, auth, host, selected, fallback)
		if switched == nil {
			return result, err
		}
		su.debugf("Media upload host changed from %s to %s, restarting the request", host.hostname, switched.host.hostname)
		host, auth = switched.host, switched.auth
		selected, fallback = switched.selected, switched.fallback
		*lastHost = host
	}
}

type hostSwitch struct {
	host               *uploadHost
	selected, fallback *uploadHost
	auth               string
}

type hostSwitchCause struct{ hostSwitch }

func (hostSwitchCause) Error() string { return "media upload host changed" }

func (su *streamUploader) roundTrip(ctx context.Context, req uploadRequest, auth string, host, selected, fallback *uploadHost) (*uploadResult, *hostSwitch, error) {
	params := UploadURLParams{
		Host:      host.hostname,
		MMSType:   su.mmsType,
		EncSHA256: su.encHash,
		Auth:      auth,
		MediaID:   su.mediaID,
	}
	switch req.kind {
	case requestChunk:
		params.Stream = true
		params.ByteStart, params.ByteEnd = req.byteStart, req.byteEnd
	case requestFinalize:
		params.Stream = true
		params.FinalHash = req.finalHash
	}
	uploadURL := FormatUploadURL(params)

	reqCtx, cancel := context.WithCancelCause(ctx)
	var body *uploadBody
	defer func() {
		// Cancel first so a source read that honors the context returns, then close.
		cancel(nil)
		if body != nil {
			_ = body.close()
		}
	}()
	if su.opts.RequestTimeout > 0 {
		var cancelTimeout context.CancelFunc
		reqCtx, cancelTimeout = context.WithTimeoutCause(reqCtx, su.opts.RequestTimeout, fmt.Errorf("media upload request exceeded %s", su.opts.RequestTimeout))
		defer cancelTimeout()
	}

	var httpBody io.Reader
	var stopClose func() bool
	if req.openBody != nil {
		source, err := req.openBody(reqCtx)
		if err != nil {
			if ctx.Err() != nil {
				return nil, nil, final(context.Cause(ctx))
			} else if cause := context.Cause(reqCtx); cause != nil {
				// The request timeout fired while the source was opening.
				return nil, nil, retryable(cause)
			}
			return nil, nil, final(err)
		}
		body = newUploadBody(source, req.replayable, req.length, req.progressAdd, su.encLen, su.opts.Progress)
		httpBody = body
		// The HTTP/1 transport waits for its body writer before Do returns, and the
		// writer may be blocked in a source Read that only Close ends. So close the
		// source as soon as the request ends early.
		stopClose = context.AfterFunc(reqCtx, func() { _ = body.close() })
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, uploadURL, httpBody)
	if err != nil {
		return nil, nil, final(fmt.Errorf("failed to prepare request: %w", err))
	}
	httpReq.ContentLength = req.length
	if req.length == 0 {
		httpReq.Body = http.NoBody
	} else if req.replayable {
		httpReq.GetBody = func() (io.ReadCloser, error) {
			source, err := req.openBody(reqCtx)
			if err != nil {
				return nil, err
			}
			return body.reset(source), nil
		}
	}
	httpReq.Header.Set("Origin", socket.Origin)
	httpReq.Header.Set("Referer", socket.Origin+"/")

	// The poll can outlive the request while it waits for the media connection
	// lock, so Do does not wait for it. Once Do has returned, its result is dropped.
	var switchMu sync.Mutex
	requestDone := false
	switchHost := func(next hostSwitch) {
		switchMu.Lock()
		defer switchMu.Unlock()
		if !requestDone {
			cancel(hostSwitchCause{next})
		}
	}
	watchCtx, stopWatch := context.WithCancel(reqCtx)
	var stallWatcher sync.WaitGroup
	if body != nil && su.opts.StallTimeout > 0 {
		stallWatcher.Add(1)
		go func() {
			defer stallWatcher.Done()
			body.watchStall(watchCtx, su.opts.StallTimeout, cancel)
		}()
	}
	if req.kind != requestFinalize && su.pollsHosts() {
		go su.pollHosts(watchCtx, host, selected, fallback, req.remaining, switchHost)
	}
	httpResp, err := su.cli.mediaHTTP.Do(httpReq)
	switchMu.Lock()
	requestDone = true
	switchMu.Unlock()
	stopWatch()
	stallWatcher.Wait()
	if err != nil {
		if switched, endErr := requestEnded(ctx, reqCtx); switched != nil || endErr != nil {
			return nil, switched, endErr
		} else if body != nil && body.sourceErr() != nil {
			return nil, nil, final(uploadSourceReadError(body.sourceErr()))
		}
		return nil, nil, retryable(fmt.Errorf("failed to execute request to %s: %w", host.hostname, withoutURL(err)))
	}
	defer drainAndClose(httpResp.Body)
	if httpResp.StatusCode != http.StatusOK {
		return nil, nil, su.classifyStatus(httpResp.StatusCode, req.kind == requestFinalize)
	}
	// The source checks run before the last bytes of a body are returned. A 200
	// that arrives before then has bypassed them, and a chunk the host did not
	// read in full would leave a hole before the next byte range. The finalize
	// request has no body.
	if req.kind == requestSingle || req.kind == requestChunk {
		if sent := body.read.Load(); sent < req.length {
			if srcErr := body.sourceErr(); srcErr != nil {
				return nil, nil, final(uploadSourceReadError(srcErr))
			}
			return nil, nil, final(fmt.Errorf("upload host answered after %d of %d bytes", sent, req.length))
		}
	}
	if req.kind == requestChunk {
		return &uploadResult{}, nil, nil
	}
	var result uploadResult
	if err = decodeUploadResponse(httpResp.Body, &result); err != nil {
		var readErr *uploadResponseReadError
		if !errors.As(err, &readErr) {
			// Too large or malformed: the host sent a complete answer.
			return nil, nil, final(err)
		} else if switched, endErr := requestEnded(ctx, reqCtx); switched != nil || endErr != nil {
			return nil, switched, endErr
		}
		// WhatsApp Web's fetch resolves only once the whole response has arrived
		// and reports an earlier failure as a network error, which it retries on
		// finalize too (WAWebHttpExtendedFetch.js:27-31,57-77,
		// WAWebMmsClientIsErrorRetryable.js:10, WAWebMmsClientUploadStreamer.js:244-246).
		return nil, nil, retryable(fmt.Errorf("failed to read upload response from %s: %w", host.hostname, withoutURL(readErr.err)))
	}
	// WhatsApp Web requires both fields (WAWebMmsClientMmsUploadStream.js:70-71,
	// WAWebMmsClientMmsUpload.js:14-15).
	if result.DirectPath == "" || result.URL == "" {
		return nil, nil, final(errors.New("upload response is missing url or direct_path"))
	}
	// Report a source Close error, unless a late cancellation already closed it.
	if req.kind == requestSingle && stopClose() {
		if err = body.close(); err != nil {
			return nil, nil, final(fmt.Errorf("failed to close upload source: %w", err))
		}
	}
	return &result, nil, nil
}

// requestEnded reports why a request's context ended: a host switch from
// polling, the caller's cancellation (final), or a stall or timeout
// (retryable). It returns nil, nil while the context is live.
func requestEnded(ctx, reqCtx context.Context) (*hostSwitch, error) {
	cause := context.Cause(reqCtx)
	var switchCause hostSwitchCause
	switch {
	case ctx.Err() != nil:
		return nil, final(context.Cause(ctx))
	case errors.As(cause, &switchCause):
		return &switchCause.hostSwitch, nil
	case cause != nil:
		// The source may also have failed because of it.
		return nil, retryable(cause)
	}
	return nil, nil
}

// withoutURL drops the request URL from a transport error, because the URL
// carries the media auth token.
func withoutURL(err error) error {
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return urlErr.Err
	}
	return err
}

// classifyStatus follows isErrorRetryable (WAWebMmsClientIsErrorRetryable.js:9-11):
// 401 and 5xx other than 507 are retried; other statuses, including 408, are final.
// Finalize does not retry 5xx (WAWebMmsClientUploadStreamer.js:244-246).
func (su *streamUploader) classifyStatus(status int, finalize bool) error {
	err := &MediaUploadHTTPError{StatusCode: status, Finalize: finalize}
	switch {
	case status == http.StatusUnauthorized:
		su.forceRefresh = true
		return retryable(err)
	case status == http.StatusInsufficientStorage:
		return final(err)
	case status >= 500 && !finalize:
		return retryable(err)
	default:
		return final(err)
	}
}

// pollHosts follows pollMediaHosts (WAWebMmsClientPollMediaHosts.js:19-37): every
// interval it fetches a new media connection and restarts the request when
// maybeSwitchHost picks another host. It may still be waiting for the media
// connection after the request ended; switchHost drops a result then.
func (su *streamUploader) pollHosts(ctx context.Context, current, selected, fallback *uploadHost, remaining int64, switchHost func(hostSwitch)) {
	timer := time.NewTimer(su.opts.HostPollInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		mc, err := su.mediaConn(ctx, true)
		if ctx.Err() != nil {
			return
		}
		if err == nil {
			newSelected, newFallback := uploadHostsFor(mc, su.mmsType)
			if newSelected != nil {
				if next, changed := maybeSwitchHost(current, selected, fallback, newSelected, newFallback, remaining); changed {
					switchHost(hostSwitch{host: next, selected: newSelected, fallback: newFallback, auth: mc.Auth})
					return
				}
				selected, fallback = newSelected, newFallback
			}
		} else {
			su.debugf("Failed to poll media hosts during upload: %v", err)
		}
		timer.Reset(su.opts.HostPollInterval)
	}
}

type uploadHost struct {
	hostname string
	fallback bool
	// nested is the host's own fallback_hostname.
	nested string
}

func (h *uploadHost) equals(other *uploadHost) bool {
	return h != nil && other != nil && h.hostname == other.hostname
}

func (h *uploadHost) nestedFallback() *uploadHost {
	if h == nil || h.nested == "" {
		return nil
	}
	return &uploadHost{hostname: h.nested, fallback: true}
}

// uploadHostsFor is routeSelection for uploads (WAWebMediaHostsRouteSelection.js:6-28):
// the first host that accepts the type, and the first host marked as a fallback.
func uploadHostsFor(mc *MediaConn, mmsType string) (selected, fallback *uploadHost) {
	if mc == nil {
		return nil, nil
	}
	for _, host := range mc.Hosts {
		if host.Hostname == "" {
			continue
		}
		if selected == nil && host.SupportsUpload(mmsType) {
			selected = &uploadHost{hostname: host.Hostname, fallback: host.Fallback, nested: host.FallbackHostname}
		}
		if fallback == nil && host.Fallback {
			fallback = &uploadHost{hostname: host.Hostname, fallback: true, nested: host.FallbackHostname}
		}
	}
	return selected, fallback
}

// selectAttemptHost is WAWebMmsClientSelectHost.js:2-6. The previous attempt's
// progress flag is always false when it runs: the chunk streamer passes false
// (WAWebMmsClientUploadStreamer.js:137-144) and the single-request path clears it
// after a failure (WAWebMmsClientUploadMethod.js:185). The chunk streamer also
// passes no previous host, so lastHost is nil for chunks.
func selectAttemptHost(selected, fallback, lastHost *uploadHost, failCount int) *uploadHost {
	switch {
	case failCount <= 1:
		return selected
	case failCount == 3 && fallback != nil:
		return fallback
	case lastHost.equals(selected) && selected.nestedFallback() != nil:
		return selected.nestedFallback()
	case fallback != nil:
		return fallback
	default:
		return selected
	}
}

// maybeSwitchHost is WAWebMediaHostsMaybeSwitchHost.js:3-26.
func maybeSwitchHost(current, oldSelected, oldFallback, newSelected, newFallback *uploadHost, remaining int64) (*uploadHost, bool) {
	if remaining < streamUploadHostSwitchThreshold {
		return current, false
	}
	movedAway := func(host, before, after *uploadHost) bool {
		return host.equals(before) && after != nil && before != nil && !before.equals(after)
	}
	switch {
	case !current.fallback && !current.equals(newSelected):
		return newSelected, true
	case current.fallback && !oldSelected.equals(newSelected):
		return newSelected, true
	case current.fallback && (movedAway(current, oldFallback, newFallback) ||
		movedAway(current, oldSelected.nestedFallback(), newSelected.nestedFallback())):
		return oldSelected, true
	default:
		return current, false
	}
}

// UploadURLParams describes one WhatsApp upload request URL.
type UploadURLParams struct {
	Host    string
	MMSType string
	// EncSHA256 is the SHA-256 of the encrypted upload. It names the path and is the token.
	EncSHA256 []byte
	Auth      string
	Stream    bool
	// FinalHash is set on the finalize request of a chunked upload.
	FinalHash []byte
	// ByteStart and ByteEnd are the chunk range, ByteEnd exclusive. Omitted when ByteEnd is 0.
	ByteStart int64
	ByteEnd   int64
	MediaID   uint64
}

// FormatUploadURL builds an upload URL as WhatsApp Web does
// (WAWebMmsClientFormatUploadUrl.js:6-24 over WAWebMmsClientFormatHashUrl.js:25-32):
// padded URL-safe base64 for the hash, the query in its parameter order, and
// form encoding as URLSearchParams applies it.
func FormatUploadURL(p UploadURLParams) string {
	encHash := base64.URLEncoding.EncodeToString(p.EncSHA256)
	query := make([]string, 0, 7)
	add := func(key, value string) {
		query = append(query, formEncode(key)+"="+formEncode(value))
	}
	add("auth", p.Auth)
	add("token", encHash)
	if p.Stream {
		add("stream", "1")
	}
	if len(p.FinalHash) > 0 {
		add("final_hash", base64.URLEncoding.EncodeToString(p.FinalHash))
	}
	if p.ByteEnd > 0 {
		add("bytestart", strconv.FormatInt(p.ByteStart, 10))
		add("byteend", strconv.FormatInt(p.ByteEnd, 10))
	}
	add("media_id", strconv.FormatUint(p.MediaID, 10))
	return "https://" + p.Host + "/mms/" + p.MMSType + "/" + encHash + "?" + strings.Join(query, "&")
}

// formEncode is application/x-www-form-urlencoded serialization as URLSearchParams
// applies it: alphanumerics and *-._ stay, space becomes +, everything else is
// percent-encoded.
func formEncode(value string) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		c := value[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '*', c == '-', c == '.', c == '_':
			b.WriteByte(c)
		case c == ' ':
			b.WriteByte('+')
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// NewUploadMediaID returns a media_id as WhatsApp Web makes one: 1 plus a random
// integer below 2^53 - 1 (WAWebWamMediaMetricUtils.js:96-98), one per upload
// (WAWebCreateMediaUploadMetrics.js:18-19,139).
func NewUploadMediaID() uint64 {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		panic(fmt.Errorf("failed to read random bytes: %w", err))
	}
	return 1 + binary.BigEndian.Uint64(buf[:])%((1<<53)-1)
}

// uploadBody wraps a request body to report progress, detect stalls and stop
// reading once the request is over. The HTTP transport may still read a body
// after Do returns. A chunk body (guarded) is read under a lock, so close waits
// for any read before the chunk buffer is reused. A streamed body is not locked,
// so close can abort a read that is blocked on the source. Each attempt has its
// own body, so closing one never affects the replay of a chunk by a later attempt.
type uploadBody struct {
	readMu sync.Mutex
	guard  bool
	src    io.ReadCloser
	closed atomic.Bool

	closeOnce sync.Once
	closeErr  error

	length       int64
	read         atomic.Int64
	lastProgress atomic.Int64

	errMu  sync.Mutex
	srcErr error

	progressAdd int64
	total       int64
	progress    func(sent, total int64)
}

var errUploadBodyClosed = errors.New("upload body closed")

func newUploadBody(src io.ReadCloser, guard bool, length, progressAdd, total int64, progress func(sent, total int64)) *uploadBody {
	b := &uploadBody{src: src, guard: guard, length: length, progressAdd: progressAdd, total: total, progress: progress}
	b.lastProgress.Store(time.Now().UnixNano())
	return b
}

func (b *uploadBody) Read(p []byte) (int, error) {
	if b.guard {
		b.readMu.Lock()
	}
	if b.closed.Load() {
		if b.guard {
			b.readMu.Unlock()
		}
		return 0, errUploadBodyClosed
	}
	n, err := b.src.Read(p)
	if b.guard {
		b.readMu.Unlock()
	}
	var sent int64
	if n > 0 {
		sent = b.progressAdd + b.read.Add(int64(n))
		b.lastProgress.Store(time.Now().UnixNano())
	}
	if err != nil && !errors.Is(err, io.EOF) && !b.closed.Load() {
		b.errMu.Lock()
		b.srcErr = err
		b.errMu.Unlock()
	}
	if n > 0 && b.progress != nil {
		b.progress(sent, b.total)
	}
	return n, err
}

// Close is a no-op so the transport cannot close the source; see close.
func (b *uploadBody) Close() error { return nil }

// close closes the source once, from any goroutine, and returns the result of
// that Close.
func (b *uploadBody) close() error {
	if b.guard {
		b.readMu.Lock()
		defer b.readMu.Unlock()
	}
	b.closeOnce.Do(func() {
		b.closed.Store(true)
		b.closeErr = b.src.Close()
	})
	return b.closeErr
}

// reset swaps in a new source when the transport replays a guarded body.
func (b *uploadBody) reset(src io.ReadCloser) io.ReadCloser {
	b.readMu.Lock()
	defer b.readMu.Unlock()
	if b.closed.Load() {
		_ = src.Close()
		return io.NopCloser(bytes.NewReader(nil))
	}
	_ = b.src.Close()
	b.src = src
	b.read.Store(0)
	b.lastProgress.Store(time.Now().UnixNano())
	return b
}

func (b *uploadBody) sourceErr() error {
	b.errMu.Lock()
	defer b.errMu.Unlock()
	return b.srcErr
}

func (b *uploadBody) watchStall(ctx context.Context, timeout time.Duration, cancel context.CancelCauseFunc) {
	interval := max(timeout/4, 10*time.Millisecond)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if b.read.Load() >= b.length {
			return
		}
		if time.Since(time.Unix(0, b.lastProgress.Load())) >= timeout {
			cancel(fmt.Errorf("%w: no progress for %s", ErrUploadStalled, timeout))
			return
		}
	}
}

// mediaEncryptReader encrypts plaintext into ciphertext followed by the 10-byte
// MAC, as upload does in memory, while hashing both. It checks the plaintext
// length and, when wantPlainSum is set, its hash before the final block is
// returned, so a changed source never yields a complete upload.
type mediaEncryptReader struct {
	src       io.ReadCloser
	cbc       cipher.BlockMode
	mac       hash.Hash
	plainHash hash.Hash
	encHash   hash.Hash

	expected     int64
	read         int64
	wantPlainSum []byte

	buf     []byte
	pending []byte
	eof     bool
	err     error

	plainSum []byte
	encSum   []byte
}

func (r *mediaEncryptReader) Read(p []byte) (int, error) {
	for len(r.pending) == 0 {
		if r.err != nil {
			return 0, r.err
		}
		if r.eof {
			return 0, io.EOF
		}
		r.fill()
	}
	n := copy(p, r.pending)
	r.pending = r.pending[n:]
	return n, nil
}

func (r *mediaEncryptReader) fill() {
	data := r.buf[:mediaEncryptBufferSize]
	n, err := readFull(r.src, data)
	r.read += int64(n)
	r.plainHash.Write(data[:n])
	if r.read > r.expected {
		r.err = fmt.Errorf("%w: more bytes than its size", ErrUploadSourceChanged)
		return
	}
	switch {
	case err == nil:
		r.cbc.CryptBlocks(data, data)
		r.emit(data)
		return
	case !errors.Is(err, io.EOF):
		r.err = err
		return
	}
	// The source ended, possibly with a full buffer; r.buf has room for the padding.
	if r.read != r.expected {
		r.err = fmt.Errorf("%w: %d bytes instead of %d", ErrUploadSourceChanged, r.read, r.expected)
		return
	}
	r.plainSum = r.plainHash.Sum(nil)
	if r.wantPlainSum != nil && !hmac.Equal(r.plainSum, r.wantPlainSum) {
		r.err = fmt.Errorf("%w: plaintext hash differs", ErrUploadSourceChanged)
		return
	}
	padding := aes.BlockSize - n%aes.BlockSize
	data = append(r.buf[:n], bytes.Repeat([]byte{byte(padding)}, padding)...)
	r.cbc.CryptBlocks(data, data)
	r.emit(data)
	macSum := r.mac.Sum(nil)[:mediaHMACLength]
	r.encHash.Write(macSum)
	r.pending = append(r.pending, macSum...)
	r.encSum = r.encHash.Sum(nil)
	r.eof = true
}

func (r *mediaEncryptReader) emit(ciphertext []byte) {
	r.mac.Write(ciphertext)
	r.encHash.Write(ciphertext)
	r.pending = ciphertext
}

func (r *mediaEncryptReader) Close() error {
	return r.src.Close()
}

// hashCheckReader passes ciphertext through and checks its length and hash before
// returning the final bytes.
type hashCheckReader struct {
	src       io.ReadCloser
	remaining int64
	hash      hash.Hash
	want      []byte
	done      bool
}

func (r *hashCheckReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	if int64(len(p)) > r.remaining {
		p = p[:r.remaining]
	}
	n, err := r.src.Read(p)
	r.remaining -= int64(n)
	r.hash.Write(p[:n])
	if r.remaining > 0 {
		if errors.Is(err, io.EOF) {
			return 0, fmt.Errorf("%w: fewer bytes than its size", ErrUploadSourceChanged)
		}
		return n, err
	}
	if err != nil && !errors.Is(err, io.EOF) {
		return 0, err
	}
	var extra [1]byte
	if m, extraErr := io.ReadFull(r.src, extra[:]); m > 0 {
		return 0, fmt.Errorf("%w: more bytes than its size", ErrUploadSourceChanged)
	} else if extraErr != nil && !errors.Is(extraErr, io.EOF) {
		return 0, extraErr
	}
	if !hmac.Equal(r.hash.Sum(nil), r.want) {
		return 0, fmt.Errorf("%w: ciphertext does not match fileEncSHA256", ErrMediaHashMismatch)
	}
	r.done = true
	return n, nil
}

func (r *hashCheckReader) Close() error {
	return r.src.Close()
}

// sidecarFromStream reads the encrypted stream once, building the
// streaming sidecar with makeStreamingSidecar as upload does.
func sidecarFromStream(iv, macKey []byte, encrypted io.Reader) ([]byte, error) {
	pipeReader, pipeWriter := io.Pipe()
	type sidecarResult struct {
		sidecar []byte
		err     error
	}
	done := make(chan sidecarResult, 1)
	go func() {
		sidecar, err := makeStreamingSidecar(iv, macKey, pipeReader)
		if err == nil {
			_, err = io.Copy(io.Discard, pipeReader)
		}
		_ = pipeReader.CloseWithError(err)
		done <- sidecarResult{sidecar, err}
	}()
	_, copyErr := io.Copy(pipeWriter, encrypted)
	_ = pipeWriter.CloseWithError(copyErr)
	result := <-done
	if copyErr != nil {
		return nil, copyErr
	}
	return result.sidecar, result.err
}
