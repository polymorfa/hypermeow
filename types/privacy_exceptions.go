// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package types

// PrivacyExceptionUser is a user on a PrivacyExceptions list. Fields the server didn't send are empty.
type PrivacyExceptionUser struct {
	LID      JID
	PN       JID
	Username string
}

// PrivacyExceptions is the list of contacts that a privacy setting with the value PrivacySettingContactBlacklist
// ("my contacts except") doesn't apply to.
type PrivacyExceptions struct {
	Setting        PrivacySettingType
	AddressingMode AddressingMode
	// DHash identifies this version of the list. It's empty if the server doesn't have a list for the setting.
	DHash string
	Users []PrivacyExceptionUser
}

// Find returns the entry of the given phone number or LID, or nil if the user isn't on the list.
func (pe *PrivacyExceptions) Find(jid JID) *PrivacyExceptionUser {
	if jid.IsEmpty() {
		return nil
	}
	for i, user := range pe.Users {
		if user.LID == jid || user.PN == jid {
			return &pe.Users[i]
		}
	}
	return nil
}
