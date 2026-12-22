// Copyright (c) 2025 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"crypto/hmac"
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"encoding/json"
	"math"
	"sort"
	"sync"

	"go.mau.fi/util/exerrors"
	"go.mau.fi/util/exstrings"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/types"
)

//go:embed reportingfields.json
var reportingFieldsJSON string
var getReportingFields = sync.OnceValue(func() (output []reportingField) {
	exerrors.PanicIfNotNil(json.Unmarshal(exstrings.UnsafeBytes(reportingFieldsJSON), &output))
	return
})

type reportingField struct {
	FieldNumber int              `json:"f"`
	IsMessage   bool             `json:"m,omitzero"`
	Subfields   []reportingField `json:"s,omitempty"`
}

func (cli *Client) shouldIncludeReportingToken(message *waE2E.Message) bool {
	if !cli.SendReportingTokens {
		return false
	}
	unwrapped := unwrapMessageForMeta(message)
	if unwrapped == nil {
		return false
	}
	return unwrapped.ReactionMessage == nil &&
		unwrapped.EncReactionMessage == nil &&
		unwrapped.EncEventResponseMessage == nil &&
		unwrapped.PollUpdateMessage == nil &&
		unwrapped.SecretEncryptedMessage == nil &&
		unwrapped.GetProtocolMessage().GetType() != waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE
}

func (cli *Client) getMessageReportingToken(
	msgProtobuf []byte,
	msg *waE2E.Message,
	senderJID, remoteJID types.JID,
	messageID types.MessageID,
) waBinary.Node {
	reportingSecret, _ := generateMsgSecretKey(
		EncSecretReportToken, remoteJID, messageID, senderJID,
		msg.GetMessageContextInfo().GetMessageSecret(),
	)
	hasher := hmac.New(sha256.New, reportingSecret)
	hasher.Write(getReportingToken(msgProtobuf))
	return waBinary.Node{
		Tag: "reporting",
		Content: []waBinary.Node{{
			Tag:     "reporting_token",
			Attrs:   waBinary.Attrs{"v": "2"},
			Content: hasher.Sum(nil)[:16],
		}},
	}
}

func getReportingToken(messageProtobuf []byte) []byte {
	return extractReportingTokenContent(messageProtobuf, getReportingFields())
}

// Helper to find config for a field number
func getConfigForField(fields []reportingField, fieldNum int) *reportingField {
	for i := range fields {
		if fields[i].FieldNumber == fieldNum {
			return &fields[i]
		}
	}
	return nil
}

// Protobuf wire types
const (
	wireVarint = 0
	wire64bit  = 1
	wireBytes  = 2
	wire32bit  = 5
)

const maxReportingTokenDepth = 100

// Extracts the reporting token content recursively
func extractReportingTokenContent(data []byte, config []reportingField) []byte {
	out, ok := extractReportingTokenContentDepth(data, config, 0)
	if !ok {
		return nil
	}
	return out
}

func extractReportingTokenContentDepth(data []byte, config []reportingField, depth int) ([]byte, bool) {
	if depth > maxReportingTokenDepth {
		return nil, false
	}
	type field struct {
		Num   int
		Bytes []byte
	}
	var fields []field
	i := 0
	for i < len(data) {
		tag, tagLen := binary.Uvarint(data[i:])
		if tagLen <= 0 || tag > math.MaxUint32 {
			return nil, false
		}
		fieldNum := int(tag >> 3)
		wireType := int(tag & 0x7)
		if fieldNum == 0 {
			return nil, false
		}
		fieldCfg := getConfigForField(config, fieldNum)
		fieldStart := i
		i += tagLen
		switch wireType {
		case wireVarint:
			_, n := binary.Uvarint(data[i:])
			if n <= 0 {
				return nil, false
			}
			i += n
			if fieldCfg != nil && !fieldCfg.IsMessage && len(fieldCfg.Subfields) == 0 {
				fields = append(fields, field{Num: fieldNum, Bytes: data[fieldStart:i]})
			}
		case wire64bit:
			if len(data)-i < 8 {
				return nil, false
			}
			i += 8
			if fieldCfg != nil && !fieldCfg.IsMessage && len(fieldCfg.Subfields) == 0 {
				fields = append(fields, field{Num: fieldNum, Bytes: data[fieldStart:i]})
			}
		case wireBytes:
			l, n := binary.Uvarint(data[i:])
			if n <= 0 {
				return nil, false
			}
			valStart := i + n
			if l > uint64(len(data)-valStart) {
				return nil, false
			}
			valEnd := valStart + int(l)
			if fieldCfg != nil {
				if fieldCfg.IsMessage || len(fieldCfg.Subfields) > 0 {
					subConfig := fieldCfg.Subfields
					if fieldCfg.IsMessage {
						subConfig = getReportingFields()
					}
					sub, ok := extractReportingTokenContentDepth(data[valStart:valEnd], subConfig, depth+1)
					if !ok {
						return nil, false
					}
					if len(sub) > 0 {
						var tagBuf [binary.MaxVarintLen64]byte
						tagN := binary.PutUvarint(tagBuf[:], tag)
						var lenBuf [binary.MaxVarintLen64]byte
						lenN := binary.PutUvarint(lenBuf[:], uint64(len(sub)))
						buf := make([]byte, 0, tagN+lenN+len(sub))
						buf = append(buf, tagBuf[:tagN]...)
						buf = append(buf, lenBuf[:lenN]...)
						buf = append(buf, sub...)
						fields = append(fields, field{Num: fieldNum, Bytes: buf})
					}
				} else {
					fields = append(fields, field{Num: fieldNum, Bytes: data[fieldStart:valEnd]})
				}
			}
			i = valEnd
		case wire32bit:
			if len(data)-i < 4 {
				return nil, false
			}
			i += 4
			if fieldCfg != nil && !fieldCfg.IsMessage && len(fieldCfg.Subfields) == 0 {
				fields = append(fields, field{Num: fieldNum, Bytes: data[fieldStart:i]})
			}
		default:
			return nil, false
		}
	}
	sort.SliceStable(fields, func(i, j int) bool { return fields[i].Num < fields[j].Num })
	var out []byte
	for _, f := range fields {
		out = append(out, f.Bytes...)
	}
	return out, true
}
