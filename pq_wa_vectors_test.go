// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/protocol"
	"github.com/polymorfa/libsignal-protocol-go/session"

	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	"github.com/polymorfa/hypermeow/types/events"
	"github.com/polymorfa/hypermeow/util/keys"
)

// waPQXDHVectors is testdata/pqxdh-wa-vectors.json: pre-key messages the
// WhatsApp Web client sent to a fixed Bob bundle. See testdata/PQXDH-VECTORS.md.
type waPQXDHVectors struct {
	PKMsg struct {
		Bob struct {
			RegistrationID      uint32 `json:"registrationId"`
			IdentityPrivateKey  string `json:"identityPrivateKeyHex"`
			IdentityPublicKey33 string `json:"identityPublicKey33Hex"`
			SignedPreKey        waVectorKey
			OneTimePreKey       waVectorKey
			KyberPreKey         struct {
				ID        uint32 `json:"id"`
				PKCS8     string `json:"pkcs8Hex"`
				PublicKey string `json:"publicKeyHex"`
				Signature string `json:"signatureHex"`
			}
		}
		Messages []struct {
			Plaintext string `json:"plaintextHex"`
			PKMsg     string `json:"pkmsgHex"`
		}
	}
}

type waVectorKey struct {
	ID         uint32 `json:"id"`
	PrivateKey string `json:"privateKeyHex"`
	PublicKey  string `json:"publicKey33Hex"`
	Signature  string `json:"signatureHex"`
}

func mustHexBytes(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func vectorKeyPair(t *testing.T, privHex, pub33Hex string) *keys.KeyPair {
	t.Helper()
	pair := keys.NewKeyPairFromPrivateKey([32]byte(mustHexBytes(t, privHex)))
	if pub := mustHexBytes(t, pub33Hex); !bytes.Equal(pair.Pub[:], pub[1:]) {
		t.Fatal("vector public key does not match its private key")
	}
	return pair
}

// The 64-byte ML-KEM seed sits in the PKCS#8 key after an OCTET STRING header.
func vectorKyberSeed(t *testing.T, pkcs8 []byte) []byte {
	t.Helper()
	idx := bytes.Index(pkcs8, []byte{0x04, 0x40})
	if idx < 0 || idx+66 > len(pkcs8) {
		t.Fatal("no 64-byte seed in PKCS#8 key")
	}
	return pkcs8[idx+2 : idx+66]
}

// A pre-key message from WhatsApp Web (PQXDH, version byte 0x44) decrypts
// through HyperMeow's receive path with Bob's keys in the device store.
func TestWAWebPQXDHVectorThroughClient(t *testing.T) {
	ctx := context.Background()
	raw, err := os.ReadFile("testdata/pqxdh-wa-vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v waPQXDHVectors
	if err = json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	bob := v.PKMsg.Bob

	cli, mem, kyber := newPQChatClient(t, false)
	device := cli.Store
	device.RegistrationID = bob.RegistrationID
	device.IdentityKey = vectorKeyPair(t, bob.IdentityPrivateKey, bob.IdentityPublicKey33)
	signed := vectorKeyPair(t, bob.SignedPreKey.PrivateKey, bob.SignedPreKey.PublicKey)
	signature := [64]byte(mustHexBytes(t, bob.SignedPreKey.Signature))
	device.SignedPreKey = &keys.PreKey{KeyPair: *signed, KeyID: bob.SignedPreKey.ID, Signature: &signature}
	oneTime := vectorKeyPair(t, bob.OneTimePreKey.PrivateKey, bob.OneTimePreKey.PublicKey)
	mem.preKeys[bob.OneTimePreKey.ID] = &keys.PreKey{KeyPair: *oneTime, KeyID: bob.OneTimePreKey.ID}
	kyberKey := &store.KyberPreKey{
		KeyID:     bob.KyberPreKey.ID,
		Seed:      vectorKyberSeed(t, mustHexBytes(t, bob.KyberPreKey.PKCS8)),
		Signature: [64]byte(mustHexBytes(t, bob.KyberPreKey.Signature)),
		Uploaded:  true,
		CreatedAt: time.UnixMilli(0),
	}
	if pub, err := kyberKey.PublicKey(); err != nil || !bytes.Equal(pub, mustHexBytes(t, bob.KyberPreKey.PublicKey)) {
		t.Fatalf("vector Kyber seed does not yield its public key: %v", err)
	}
	if err = kyber.PutKyberPreKeys(ctx, []*store.KyberPreKey{kyberKey}); err != nil {
		t.Fatal(err)
	}

	var received []string
	cli.AddEventHandler(func(evt any) {
		switch e := evt.(type) {
		case *events.Message:
			received = append(received, e.Message.GetConversation())
		case *events.UndecryptableMessage:
			t.Errorf("undecryptable WhatsApp Web vector: %+v", e.Info)
		}
	})
	alice := types.JID{User: "300000000000000", Device: 1, Server: types.HiddenUserServer}
	first := mustHexBytes(t, v.PKMsg.Messages[0].PKMsg)
	deliverPQTestMessage(t, cli, alice, "WAPQ1", "pkmsg", first, "pq")
	if !slices.Equal(received, []string{"zapo pqxdh interop vector 1"}) {
		t.Fatalf("received = %q", received)
	}
	addr := alice.SignalAddress()
	if sessions := mem.sessionAddresses(); !slices.Equal(sessions, []string{addr.String() + "_pq"}) {
		t.Fatalf("stored sessions = %v", sessions)
	}
	if len(kyber.ids()) != 0 || mem.preKeys[bob.OneTimePreKey.ID] != nil {
		t.Fatal("one-time classic or Kyber prekey survived the PQXDH pre-key message")
	}

	// The second message (raw bytes, no WhatsApp padding) decrypts on the
	// stored PQ session.
	pqCtx := store.WithPQSession(ctx)
	second, err := protocol.NewPreKeySignalMessageFromBytes(mustHexBytes(t, v.PKMsg.Messages[1].PKMsg), pbSerializer.PreKeySignalMessage, pbSerializer.SignalMessage)
	if err != nil {
		t.Fatal(err)
	}
	cipher := session.NewCipher(session.NewBuilderFromSignal(device, addr, pbSerializer), addr)
	plaintext, err := cipher.DecryptMessage(pqCtx, second)
	if err != nil {
		t.Fatalf("second WhatsApp Web message: %v", err)
	}
	if !bytes.Equal(plaintext, mustHexBytes(t, v.PKMsg.Messages[1].Plaintext)) {
		t.Fatal("second WhatsApp Web plaintext differs")
	}
	reply, err := cipher.Encrypt(pqCtx, padMessage([]byte("reply")))
	if err != nil || reply.Serialize()[0] != 0x44 {
		t.Fatalf("reply on the PQ session: %v", err)
	}
}
