// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"encoding/binary"
	"errors"
	"sync"
)

// ValidateVoiceNote checks a complete mono or stereo Ogg Opus stream before
// upload. It checks page structure, checksums and packet framing. It does not
// decode audio or change the bytes.
func ValidateVoiceNote(data []byte) error {
	var serial uint32
	var packetSize, packets int
	for index := uint32(0); len(data) > 0; index++ {
		if len(data) < 27 || string(data[:4]) != "OggS" || data[4] != 0 {
			return errors.New("invalid Ogg header")
		}
		flags := data[5]
		if index == 0 {
			serial = binary.LittleEndian.Uint32(data[14:])
		}
		if flags & ^byte(7) != 0 || (flags&2 != 0) != (index == 0) || (flags&1 != 0) != (packetSize != 0) ||
			binary.LittleEndian.Uint32(data[14:]) != serial || binary.LittleEndian.Uint32(data[18:]) != index {
			return errors.New("invalid Ogg page sequence")
		}
		start := 27 + int(data[26])
		if start > len(data) {
			return errors.New("truncated Ogg segment table")
		}
		segments := data[27:start]
		end := start
		for _, size := range segments {
			end += int(size)
		}
		if end > len(data) || oggChecksum(data[:end]) != binary.LittleEndian.Uint32(data[22:]) {
			return errors.New("truncated or corrupt Ogg page")
		}
		payload := data[start:end]
		if index == 0 {
			if len(segments) != 1 || len(payload) != 19 || string(payload[:8]) != "OpusHead" || payload[8] != 1 || payload[9] < 1 || payload[9] > 2 || payload[18] != 0 {
				return errors.New("expected a mono or stereo Opus identification header")
			}
		} else if index == 1 && (len(payload) < 16 || string(payload[:8]) != "OpusTags") {
			return errors.New("missing Opus comment header")
		}
		for i, size := range segments {
			packetSize += int(size)
			if size == 255 {
				continue
			}
			if packetSize == 0 || packets == 1 && (i != len(segments)-1 || packetSize < 16) {
				return errors.New("invalid Opus packet boundary")
			}
			packets++
			packetSize = 0
		}
		data = data[end:]
		if flags&4 != 0 {
			if len(data) > 0 || packetSize != 0 || packets < 3 {
				return errors.New("invalid end of Ogg Opus stream")
			}
			return nil
		}
	}
	return errors.New("incomplete Ogg Opus stream")
}

// Ogg uses a non-reflected CRC with a zero initial value.
var oggCRCTable = sync.OnceValue(func() *[256]uint32 {
	var table [256]uint32
	for i := range table {
		value := uint32(i) << 24
		for range 8 {
			if value&0x80000000 != 0 {
				value = value<<1 ^ 0x04c11db7
			} else {
				value <<= 1
			}
		}
		table[i] = value
	}
	return &table
})

func oggChecksum(page []byte) uint32 {
	table := oggCRCTable()
	var crc uint32
	for i, b := range page {
		if i >= 22 && i < 26 {
			b = 0
		}
		crc = crc<<8 ^ table[byte(crc>>24)^b]
	}
	return crc
}
