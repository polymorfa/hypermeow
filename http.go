// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"encoding/json"
	"fmt"
	"io"
)

func drainAndClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 64<<10))
	_ = body.Close()
}

// maxUploadResponseSize bounds a media upload response body. A real one is a
// few hundred bytes of JSON: url, direct_path, handle and object_id.
const maxUploadResponseSize = 64 << 10

var errUploadResponseTooLarge = fmt.Errorf("upload response is larger than %d bytes", maxUploadResponseSize)

// uploadResponseReadError is a failure to read an upload response body, as
// opposed to a complete body that is too large or malformed.
type uploadResponseReadError struct{ err error }

func (e *uploadResponseReadError) Error() string {
	return "failed to read upload response: " + e.err.Error()
}
func (e *uploadResponseReadError) Unwrap() error { return e.err }

// decodeUploadResponse reads a whole upload response body, but never more than
// maxUploadResponseSize+1 bytes, and decodes it into v.
func decodeUploadResponse(body io.Reader, v any) error {
	data, err := io.ReadAll(io.LimitReader(body, maxUploadResponseSize+1))
	// A read can return the byte past the limit together with an error. The
	// body is too large either way, so that is not a retryable read failure.
	if len(data) > maxUploadResponseSize {
		return errUploadResponseTooLarge
	} else if err != nil {
		return &uploadResponseReadError{err: err}
	} else if err = json.Unmarshal(data, v); err != nil {
		// Unmarshal also refuses anything but whitespace after the object.
		return fmt.Errorf("failed to parse upload response: %w", err)
	}
	return nil
}
