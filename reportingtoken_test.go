// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

func TestReportingTokenNestedMessageVectors(t *testing.T) {
	// Independent test vectors computed with Baileys' reporting-utils.ts
	// (which follows WAWebReportingTokenContent.js).
	vectors := []struct {
		name       string
		rawHex     string
		contentHex string
		tokenHex   string
	}{
		{
			name:       "document_with_caption_filters_and_sorts_subfields",
			rawHex:     "aa03740a723a700a2068747470733a2f2f6d6d672e77686174736170702e6e65742f69676e6f726564120f6170706c69636174696f6e2f7064661a1169676e6f7265642d7469746c652e7064662880203a04aabbccdda20110717561727465726c79207265706f72748a010b0a03512d31a80102b001019a02221a204242424242424242424242424242424242424242424242424242424242424242",
			contentHex: "aa03370a353a33120f6170706c69636174696f6e2f7064663a04aabbccdd8a0106a80102b00101a20110717561727465726c79207265706f7274",
			tokenHex:   "6bfe42e9320840fd42dbb041cc63b9d2",
		},
		{
			name:       "view_once_v2_image_filters_subfields",
			rawHex:     "ba03590a571a550a2068747470733a2f2f6d6d672e77686174736170702e6e65742f69676e6f726564120a696d6167652f6a7065671a096c6f6f6b206f6e636528b9605a04010203048a01100a0851554f5445442d31a80103b001019a02221a204242424242424242424242424242424242424242424242424242424242424242",
			contentHex: "ba032a0a281a26120a696d6167652f6a7065671a096c6f6f6b206f6e63655a04010203048a0106a80103b00101",
			tokenHex:   "8eec05b4489dde60c56a6bdafdb51af2",
		},
		{
			name:       "edited_protocol_message_nested_edit",
			rawHex:     "d2033e0a3c623a0a200a14323232323240732e77686174736170702e6e657410011a064f5249472d31100e720d0a0b65646974656420746578747880d095ffbc319a02221a204242424242424242424242424242424242424242424242424242424242424242",
			contentHex: "d2033e0a3c623a0a200a14323232323240732e77686174736170702e6e657410011a064f5249472d31100e720d0a0b65646974656420746578747880d095ffbc31",
			tokenHex:   "5ac1cc0a9a5c821fea43ea10da1b5370",
		},
		{
			name:       "double_nested_view_once_wrappers",
			rawHex:     "aa02150a13ba03100a0e0a0c6e65737465642074776963659a02221a204242424242424242424242424242424242424242424242424242424242424242",
			contentHex: "aa02150a13ba03100a0e0a0c6e6573746564207477696365",
			tokenHex:   "9e8a2169a41aa0349e3205eaab396a05",
		},
	}

	cli := &Client{}
	senderJID := types.NewJID("11111", types.DefaultUserServer)
	remoteJID := types.NewJID("22222", types.DefaultUserServer)

	for _, tc := range vectors {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := hex.DecodeString(tc.rawHex)
			if err != nil {
				t.Fatal(err)
			}
			var msg waE2E.Message
			if err := proto.Unmarshal(raw, &msg); err != nil {
				t.Fatalf("vector raw bytes failed to unmarshal as waE2E.Message: %v", err)
			}
			if len(msg.GetMessageContextInfo().GetMessageSecret()) != 32 {
				t.Fatalf("vector missing 32-byte messageSecret, got %d bytes", len(msg.GetMessageContextInfo().GetMessageSecret()))
			}
			wantContent, err := hex.DecodeString(tc.contentHex)
			if err != nil {
				t.Fatal(err)
			}
			wantToken, err := hex.DecodeString(tc.tokenHex)
			if err != nil {
				t.Fatal(err)
			}

			gotContent := getReportingToken(raw)
			if !bytes.Equal(gotContent, wantContent) {
				t.Fatalf("getReportingToken() = %x, want %x", gotContent, wantContent)
			}

			node := cli.getMessageReportingToken(raw, &msg, senderJID, remoteJID, "MSG-VEC-1")
			children := node.GetChildren()
			if node.Tag != "reporting" || len(children) != 1 || children[0].Tag != "reporting_token" {
				t.Fatalf("unexpected reporting node: %#v", node)
			}
			gotToken, ok := children[0].Content.([]byte)
			if !ok {
				t.Fatalf("reporting_token content type = %T, want []byte", children[0].Content)
			}
			if !bytes.Equal(gotToken, wantToken) {
				t.Fatalf("reporting token = %x, want %x", gotToken, wantToken)
			}
		})
	}
}

func appendProtoVarint(dst []byte, v uint64) []byte {
	return binary.AppendUvarint(dst, v)
}

func protoLenField(fieldNum uint64, payload []byte) []byte {
	var out []byte
	out = appendProtoVarint(out, (fieldNum<<3)|wireBytes)
	out = appendProtoVarint(out, uint64(len(payload)))
	return append(out, payload...)
}

func protoVarintField(fieldNum, val uint64) []byte {
	var out []byte
	out = appendProtoVarint(out, (fieldNum<<3)|wireVarint)
	return appendProtoVarint(out, val)
}

func TestReportingTokenAllMessageWrappers(t *testing.T) {
	wrappers := []struct {
		name       string
		outerField uint64
		innerField uint64
	}{
		{"protocolMessage.editedMessage", 12, 14},
		{"viewOnceMessage", 37, 1},
		{"documentWithCaptionMessage", 53, 1},
		{"viewOnceMessageV2", 55, 1},
		{"editedMessage", 58, 1},
		{"viewOnceMessageV2Extension", 59, 1},
		{"lottieStickerMessage", 74, 1},
		{"statusMentionMessage", 87, 1},
		{"groupStatusMentionMessage", 92, 1},
		{"pollCreationMessageV4", 93, 1},
		{"pollCreationMessageV5", 94, 1},
	}

	for _, tc := range wrappers {
		t.Run(tc.name, func(t *testing.T) {
			a := protoLenField(tc.outerField, protoLenField(tc.innerField, protoLenField(1, []byte("alpha"))))
			b := protoLenField(tc.outerField, protoLenField(tc.innerField, protoLenField(1, []byte("beta"))))
			gotA := getReportingToken(a)
			gotB := getReportingToken(b)
			if !bytes.Equal(gotA, a) {
				t.Fatalf("got %x, want %x", gotA, a)
			}
			if bytes.Equal(gotA, gotB) {
				t.Fatalf("distinct inner payloads produced identical token content: %x", gotA)
			}
		})
	}
}

func TestReportingTokenVarintAndBoundsSafety(t *testing.T) {
	conv := protoLenField(1, []byte("ok"))

	t.Run("valid edge cases", func(t *testing.T) {
		// 10-byte max uint64 varint on skipped and included fields
		maxVarint := append(bytes.Repeat([]byte{0xff}, 9), 0x01)
		unknownMax := append(appendProtoVarint(nil, (999<<3)|wireVarint), maxVarint...)
		if got := getReportingToken(append(unknownMax, conv...)); !bytes.Equal(got, conv) {
			t.Fatalf("skipped 10-byte varint: got %x, want %x", got, conv)
		}

		// Max uint32 tag (0xfffffff8) skipped cleanly
		maxTagField := append(appendProtoVarint(nil, 0xfffffff8), 0x05)
		if got := getReportingToken(append(maxTagField, conv...)); !bytes.Equal(got, conv) {
			t.Fatalf("max uint32 tag: got %x, want %x", got, conv)
		}

		// 5-byte padded length varint
		padded := append(appendProtoVarint(nil, (1<<3)|wireBytes), 0x82, 0x80, 0x80, 0x80, 0x00, 'o', 'k')
		if got := getReportingToken(padded); !bytes.Equal(got, padded) {
			t.Fatalf("padded length varint: got %x, want %x", got, padded)
		}

		// Recursion depth boundary: 50 wrappers = depth 100 (allowed), 51 = depth 102 (rejected)
		wrapN := func(n int) []byte {
			msg := conv
			for range n {
				msg = protoLenField(37, protoLenField(1, msg))
			}
			return msg
		}
		if got := getReportingToken(wrapN(50)); len(got) == 0 {
			t.Fatal("50 nested wrappers were unexpectedly rejected")
		}
		if got := getReportingToken(wrapN(51)); got != nil {
			t.Fatalf("51 nested wrappers returned %d bytes, want nil", len(got))
		}
	})

	t.Run("non-bytes wire type on nested config field is ignored", func(t *testing.T) {
		badWire := append(protoVarintField(37, 1), conv...)
		if got := getReportingToken(badWire); !bytes.Equal(got, conv) {
			t.Fatalf("got %x, want %x", got, conv)
		}
	})

	malformed := []struct {
		name string
		data []byte
	}{
		{"truncated tag varint", []byte{0x80}},
		{"overlong tag varint", append(bytes.Repeat([]byte{0x80}, 10), 0x00)},
		{"field number zero", []byte{0x00, 0x01}},
		{"tag above uint32", append(appendProtoVarint(nil, 1<<32), 0x01)},
		{"truncated included varint", []byte{(1 << 3) | wireVarint, 0x80}},
		{"truncated skipped varint", append(appendProtoVarint(nil, (999<<3)|wireVarint), 0x80)},
		{"overflow included varint", append(append(appendProtoVarint(nil, (1<<3)|wireVarint), bytes.Repeat([]byte{0xff}, 9)...), 0x02)},
		{"overflow skipped varint", append(append(appendProtoVarint(nil, (999<<3)|wireVarint), bytes.Repeat([]byte{0xff}, 9)...), 0x02)},
		{"overlong skipped varint", append(append(appendProtoVarint(nil, (999<<3)|wireVarint), bytes.Repeat([]byte{0x80}, 10)...), 0x00)},
		{"truncated included length", []byte{(1 << 3) | wireBytes, 0x80}},
		{"truncated skipped length", append(appendProtoVarint(nil, (999<<3)|wireBytes), 0x80)},
		{"included length past end", []byte{(1 << 3) | wireBytes, 0x0a, 'a', 'b', 'c'}},
		{"skipped length past end", append(appendProtoVarint(nil, (999<<3)|wireBytes), 0x0a, 'a', 'b', 'c')},
		{"included 5-byte length bit 31 set", []byte{(1 << 3) | wireBytes, 0x80, 0x80, 0x80, 0x80, 0x08, 'a', 'b', 'c'}},
		{"included max uint64 length", append(append([]byte{(1 << 3) | wireBytes}, bytes.Repeat([]byte{0xff}, 9)...), 0x01, 'a')},
		{"skipped max uint64 length", append(append(appendProtoVarint(nil, (999<<3)|wireBytes), bytes.Repeat([]byte{0xff}, 9)...), 0x01, 'a')},
		{"included fixed64 past end", []byte{(1 << 3) | wire64bit, 1, 2, 3}},
		{"skipped fixed64 past end", append(appendProtoVarint(nil, (999<<3)|wire64bit), 1, 2, 3)},
		{"included fixed32 past end", []byte{(1 << 3) | wire32bit, 1, 2}},
		{"skipped fixed32 past end", append(appendProtoVarint(nil, (999<<3)|wire32bit), 1, 2)},
		{"unknown wire type", []byte{(1 << 3) | 3}},
		{"malformed inner nested message", protoLenField(37, protoLenField(1, []byte{(1 << 3) | wireBytes, 0x0a, 'a'}))},
		{"valid field followed by truncated field", append(bytes.Clone(conv), (1<<3)|wireBytes, 0x05, 'x')},
	}

	for _, tc := range malformed {
		t.Run("malformed/"+tc.name, func(t *testing.T) {
			if got := getReportingToken(tc.data); got != nil {
				t.Fatalf("getReportingToken(%x) = %x, want nil", tc.data, got)
			}
		})
	}
}
