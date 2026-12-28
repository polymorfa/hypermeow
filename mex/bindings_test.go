// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package mex

import "testing"

func TestCatalogBindingsMatchPinnedSpec(t *testing.T) {
	if SourceRevision != "74509efe262b37b26bed05486c9f4160db5e841b" {
		t.Fatalf("source revision = %q", SourceRevision)
	}
	tests := map[OperationName]string{
		AcceptNewsletterAdminInvite:         "9580828702035549",
		BlockNewsletterUser:                 "24021389470875463",
		ChangeNewsletterOwner:               "9546742745432473",
		CreateNewsletter:                    "25149874324715067",
		CreateNewsletterAdminInvite:         "9387141988078609",
		DeleteNewsletter:                    "30062808666639665",
		DemoteNewsletterAdmin:               "9880997548630971",
		GetNewsletterAdminCapabilities:      "9801384413216421",
		GetNewsletterAdminInfo:              "26278439461859188",
		GetNewsletterAdminProfiles:          "29890172817338492",
		GetNewsletterFollowers:              "27472091235714801",
		GetNewsletterInsights:               "9853618868050977",
		GetNewsletterPendingAdminInvites:    "28049623068067370",
		JoinNewsletter:                      "24404358912487870",
		LeaveNewsletter:                     "9767147403369991",
		PinNewsletterMessages:               "27165709459706559",
		RevokeNewsletterAdminInvite:         "9656078347839416",
		UnpinNewsletterMessages:             "28007176042216937",
		UpdateNewsletter:                    "24250201037901610",
		UpdateNewsletterAdminProfile:        "27871895895845117",
		UpdateNewsletterAdminProfileSetting: "28226671310350649",
		UpdateNewsletterUserSetting:         "31938993655691868",
		QueryCatalog:                        "30445081048424116",
		QueryCatalogProduct:                 "9660926520672123",
		QueryProductCollections:             "9430970660362540",
		QueryProductListCatalog:             "30125049463760630",
		QueryProductSingleCollection:        "9546992575408789",
		BizCreateOrder:                      "26486627094287046",
		BizQueryOrder:                       "26593811266898374",
	}
	for name, wantID := range tests {
		binding, ok := Lookup(name)
		if !ok || binding.DocumentID != wantID {
			t.Errorf("%s = %#v, %t; want document ID %s", name, binding, ok, wantID)
		}
	}
}

func TestLookupRejectsUnknownOperation(t *testing.T) {
	if _, ok := Lookup(OperationName("unknown")); ok {
		t.Fatal("unknown operation unexpectedly resolved")
	}
}
