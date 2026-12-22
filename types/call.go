// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package types

import "time"

type BasicCallMeta struct {
	From           JID
	Timestamp      time.Time
	CallCreator    JID
	CallCreatorAlt JID
	CallID         string
	GroupJID       JID

	// IsCallEnded is set when the stanza is about a call that has already ended,
	// for example an offer received after the caller hung up. The fields below are
	// only set together with it. They stay empty on terminate stanzas.
	IsCallEnded            bool
	TerminateReason        string
	TerminateTransactionID string
}

type CallRemoteMeta struct {
	RemotePlatform string // The platform of the caller's WhatsApp client
	RemoteVersion  string // Version of the caller's WhatsApp client
}

// CallNackCode represents an error code returned by the server on an <ack class="call"> stanza.
type CallNackCode int

const (
	CallNackCallerCountry                     CallNackCode = 401
	CallNackCallerNotEnabled                  CallNackCode = 403
	CallNackCalleeCountry                     CallNackCode = 405
	CallNackCalleePlatform                    CallNackCode = 406
	CallNackUnknownReason                     CallNackCode = 409
	CallNackDuplicateLinkedGroupCall          CallNackCode = 411
	CallNackLinkedGroupCallMembershipMismatch CallNackCode = 412
	CallNackCalleeAppVersion                  CallNackCode = 426
	CallNackGroupCallNotEnabled               CallNackCode = 427
	CallNackGroupCallMaximumLimit             CallNackCode = 428
	CallNackGroupCallCapacityFull             CallNackCode = 434
	CallNackCalleeOSVersion                   CallNackCode = 460
	CallNackUnavailable                       CallNackCode = 473
)
