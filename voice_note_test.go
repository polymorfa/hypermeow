// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"encoding/binary"
	"testing"
)

// Synthetic packets exercise framing only.
func testOggPage(index uint32, flags byte, payload []byte) []byte {
	page := make([]byte, 28+len(payload))
	copy(page, "OggS")
	page[5] = flags
	binary.LittleEndian.PutUint32(page[18:], index)
	page[26] = 1
	page[27] = byte(len(payload))
	copy(page[28:], payload)
	binary.LittleEndian.PutUint32(page[22:], oggChecksum(page))
	return page
}

func TestValidateVoiceNote(t *testing.T) {
	head := make([]byte, 19)
	copy(head, "OpusHead")
	head[8], head[9] = 1, 1
	tags := make([]byte, 16)
	copy(tags, "OpusTags")
	id, comment, last := testOggPage(0, 2, head), testOggPage(1, 0, tags), testOggPage(2, 4, []byte{1, 2, 3})
	stream := bytes.Join([][]byte{id, comment, last}, nil)
	if err := ValidateVoiceNote(stream); err != nil {
		t.Fatal(err)
	}
	for end := 0; end < len(stream); end++ {
		if ValidateVoiceNote(stream[:end]) == nil {
			t.Fatalf("accepted truncation at %d", end)
		}
	}
	corrupt := bytes.Clone(stream)
	corrupt[len(corrupt)-1] ^= 1
	copy(head, "vorbis")
	for _, data := range [][]byte{
		corrupt, []byte("ID3"), []byte("OpusHead"), append(bytes.Clone(stream), 1),
		bytes.Join([][]byte{testOggPage(0, 2, head), comment, last}, nil),
		bytes.Join([][]byte{id, testOggPage(1, 0, make([]byte, 16)), last}, nil),
		bytes.Join([][]byte{id, comment, testOggPage(3, 4, []byte{1})}, nil),
		bytes.Join([][]byte{id, comment, testOggPage(2, 4, make([]byte, 255))}, nil),
	} {
		if ValidateVoiceNote(data) == nil {
			t.Fatal("accepted malformed stream")
		}
	}
	if got := oggChecksum([]byte("123456789")); got != 0x89a1897f {
		t.Fatalf("CRC = %08x", got)
	}
}
