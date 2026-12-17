// Copyright (c) 2026 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudflare/circl/kem/mlkem/mlkem512"
	"github.com/coder/websocket"
	"github.com/polymorfa/libsignal-protocol-go/ecc"
	"google.golang.org/protobuf/proto"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waCert"
	"github.com/polymorfa/hypermeow/proto/waWa6"
	"github.com/polymorfa/hypermeow/socket"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/util/keys"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

func TestPQServerHelloPayloadTLV(t *testing.T) {
	pub, _, err := mlkem512.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	pubBytes, err := pub.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	certBytes := []byte{0x0a, 0x04, 0xde, 0xad, 0xbe, 0xef}
	valid := encodeTestPQServerHelloPayload(pubBytes, certBytes)

	gotPub, gotCert, err := parsePQServerHelloPayload(valid)
	if err != nil {
		t.Fatalf("valid TLV failed: %v", err)
	}
	if !bytes.Equal(gotPub, pubBytes) {
		t.Fatal("parsed ML-KEM-512 public key mismatch")
	}
	if !bytes.Equal(gotCert, certBytes) {
		t.Fatal("parsed cert bytes mismatch")
	}

	// Wrong first tag (e.g. raw CertChain without TLV)
	if _, _, err := parsePQServerHelloPayload(make([]byte, pqServerHelloTLVPrefixLen+4)); err == nil {
		t.Fatal("expected error for wrong KEM name tag")
	}
	// Wrong KEM name
	badName := append([]byte(nil), valid...)
	badName[3] = 'X'
	if _, _, err := parsePQServerHelloPayload(badName); err == nil {
		t.Fatal("expected error for wrong KEM name")
	}
	// Wrong public key tag
	badPKTag := append([]byte(nil), valid...)
	badPKTag[11] = 0x99
	if _, _, err := parsePQServerHelloPayload(badPKTag); err == nil {
		t.Fatal("expected error for wrong public key tag")
	}
	// Truncated payload
	if _, _, err := parsePQServerHelloPayload(valid[:pqServerHelloTLVPrefixLen]); err == nil {
		t.Fatal("expected error when cert bytes are missing")
	}
}

func TestPQIKServerCiphertextTLV(t *testing.T) {
	ct := bytes.Repeat([]byte{0x42}, mlkem512.CiphertextSize)
	tlv := make([]byte, pqIKCiphertextTLVLen)
	tlv[0] = pqTLVTagServerIKCiphertext
	binary.BigEndian.PutUint16(tlv[1:3], uint16(mlkem512.CiphertextSize))
	copy(tlv[3:], ct)

	got, err := decodePQIKServerCiphertextTLV(tlv)
	if err != nil {
		t.Fatalf("valid server ciphertext TLV failed: %v", err)
	}
	if !bytes.Equal(got, ct) {
		t.Fatal("decoded ciphertext mismatch")
	}

	badTag := append([]byte(nil), tlv...)
	badTag[0] = 0x01
	if _, err := decodePQIKServerCiphertextTLV(badTag); err == nil {
		t.Fatal("expected error for wrong server ciphertext TLV tag")
	}
	if _, err := decodePQIKServerCiphertextTLV(tlv[:len(tlv)-1]); err == nil {
		t.Fatal("expected error for truncated server ciphertext TLV")
	}
}

func encodeTestPQServerHelloPayload(mlkemPub, cert []byte) []byte {
	out := make([]byte, 0, pqServerHelloTLVPrefixLen+len(cert))
	out = append(out, pqTLVTagKemName, 0x00, byte(len(pqKemNameMLKEM512)))
	out = append(out, pqKemNameMLKEM512...)
	out = append(out, pqTLVTagKemPublicKey)
	out = binary.BigEndian.AppendUint16(out, uint16(len(mlkemPub)))
	out = append(out, mlkemPub...)
	out = append(out, cert...)
	return out
}

func makeTestCertChain(t *testing.T, root *keys.KeyPair, serverStatic *keys.KeyPair) []byte {
	t.Helper()
	intermediate := keys.NewKeyPair()
	sign := func(signer *keys.KeyPair, details *waCert.CertChain_NoiseCertificate_Details) *waCert.CertChain_NoiseCertificate {
		raw, err := proto.Marshal(details)
		if err != nil {
			t.Fatal(err)
		}
		sig := ecc.CalculateSignature(ecc.NewDjbECPrivateKey(*signer.Priv), raw)
		return &waCert.CertChain_NoiseCertificate{Details: raw, Signature: sig[:]}
	}
	now := uint64(time.Now().Unix())
	chain := &waCert.CertChain{
		Intermediate: sign(root, &waCert.CertChain_NoiseCertificate_Details{
			Serial:       proto.Uint32(1),
			IssuerSerial: proto.Uint32(WACertIssuerSerial),
			NotBefore:    proto.Uint64(now - 60),
			NotAfter:     proto.Uint64(now + 3600),
			Key:          intermediate.Pub[:],
		}),
		Leaf: sign(intermediate, &waCert.CertChain_NoiseCertificate_Details{
			Serial:       proto.Uint32(2),
			IssuerSerial: proto.Uint32(1),
			NotBefore:    proto.Uint64(now - 60),
			NotAfter:     proto.Uint64(now + 3600),
			Key:          serverStatic.Pub[:],
		}),
	}
	raw, err := proto.Marshal(chain)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

type testNoiseServer struct {
	root       *keys.KeyPair
	static     *keys.KeyPair
	kemPub     []byte
	kemPriv    *mlkem512.PrivateKey
	cert       []byte
	lastMode   atomic.Value
	results    chan string
	server     *httptest.Server
	handshakeN atomic.Int32
}

func newTestNoiseServer(t *testing.T, root *keys.KeyPair) *testNoiseServer {
	t.Helper()
	static := keys.NewKeyPair()
	kemPubObj, kemPriv, err := mlkem512.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	kemPub, err := kemPubObj.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	s := &testNoiseServer{
		root:    root,
		static:  static,
		kemPub:  kemPub,
		kemPriv: kemPriv,
		cert:    makeTestCertChain(t, root, static),
		results: make(chan string, 16),
	}
	s.server = httptest.NewServer(http.HandlerFunc(s.handleWS))
	t.Cleanup(s.server.Close)
	return s
}

func (s *testNoiseServer) wsURL() string {
	return "ws" + strings.TrimPrefix(s.server.URL, "http")
}

func frameBytes(payload []byte) []byte {
	out := make([]byte, 3+len(payload))
	out[0] = byte(len(payload) >> 16)
	out[1] = byte(len(payload) >> 8)
	out[2] = byte(len(payload))
	copy(out[3:], payload)
	return out
}

func (s *testNoiseServer) handleWS(w http.ResponseWriter, r *http.Request) {
	ws, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return
	}
	defer ws.CloseNow()

	// Every connection reports exactly one result: the pattern it completed,
	// or a failure, sent only after the fixture has checked the client's
	// last handshake message.
	reported := false
	report := func(result string) {
		if !reported {
			reported = true
			s.results <- result
		}
	}
	defer report("handshake failed")

	readFrame := func(first bool) ([]byte, error) {
		_, raw, err := ws.Read(r.Context())
		if err != nil {
			return nil, err
		}
		if first {
			if len(raw) < len(socket.WAConnHeader)+3 || !bytes.Equal(raw[:len(socket.WAConnHeader)], socket.WAConnHeader) {
				return nil, errors.New("bad WA header")
			}
			raw = raw[len(socket.WAConnHeader):]
		}
		if len(raw) < 3 {
			return nil, errors.New("short frame")
		}
		n := int(raw[0])<<16 | int(raw[1])<<8 | int(raw[2])
		if n != len(raw)-3 {
			return nil, errors.New("frame length mismatch")
		}
		return raw[3:], nil
	}

	rawHello, err := readFrame(true)
	if err != nil {
		return
	}
	var msg waWa6.HandshakeMessage
	if err = proto.Unmarshal(rawHello, &msg); err != nil {
		return
	}
	ch := msg.GetClientHello()
	if ch == nil || len(ch.GetEphemeral()) != 32 {
		return
	}
	clientEph := ch.GetEphemeral()
	ephem := keys.NewKeyPair()

	runXX := func(pattern string, pq bool, modeLabel string) (*socket.NoiseHandshake, error) {
		nh := socket.NewNoiseHandshake()
		nh.Start(pattern, socket.WAConnHeader)
		nh.Authenticate(clientEph)
		nh.Authenticate(ephem.Pub[:])
		if err := nh.MixSharedSecretIntoKey(*ephem.Priv, [32]byte(clientEph)); err != nil {
			return nil, err
		}
		encStatic := nh.Encrypt(s.static.Pub[:])
		if err := nh.MixSharedSecretIntoKey(*s.static.Priv, [32]byte(clientEph)); err != nil {
			return nil, err
		}
		payloadPT := s.cert
		if pq {
			payloadPT = encodeTestPQServerHelloPayload(s.kemPub, s.cert)
		}
		encPayload := nh.Encrypt(payloadPT)
		shBytes, err := proto.Marshal(&waWa6.HandshakeMessage{
			ServerHello: &waWa6.HandshakeMessage_ServerHello{
				Ephemeral: ephem.Pub[:],
				Static:    encStatic,
				Payload:   encPayload,
			},
		})
		if err != nil {
			return nil, err
		}
		if err := ws.Write(r.Context(), websocket.MessageBinary, frameBytes(shBytes)); err != nil {
			return nil, err
		}
		rawFinish, err := readFrame(false)
		if err != nil {
			return nil, err
		}
		var cfMsg waWa6.HandshakeMessage
		if err := proto.Unmarshal(rawFinish, &cfMsg); err != nil {
			return nil, err
		}
		cf := cfMsg.GetClientFinish()
		if cf == nil {
			return nil, errors.New("missing ClientFinish")
		}
		if pq {
			ct := cf.GetExtendedCiphertext()
			if len(ct) != mlkem512.CiphertextSize {
				return nil, fmt.Errorf("bad ClientFinish extendedCiphertext len %d", len(ct))
			}
			ss := make([]byte, mlkem512.SharedKeySize)
			s.kemPriv.DecapsulateTo(ss, ct)
			nh.Authenticate(ct)
			if err := nh.MixIntoKey(ss); err != nil {
				return nil, err
			}
		}
		clientStatic, err := nh.Decrypt(cf.GetStatic())
		if err != nil || len(clientStatic) != 32 {
			return nil, errors.New("decrypt client static failed")
		}
		if err := nh.MixSharedSecretIntoKey(*ephem.Priv, [32]byte(clientStatic)); err != nil {
			return nil, err
		}
		if _, err := nh.Decrypt(cf.GetPayload()); err != nil {
			return nil, err
		}
		s.lastMode.Store(modeLabel)
		return nh, nil
	}

	var nh *socket.NoiseHandshake
	switch {
	case ch.GetPqMode() == waWa6.HandshakeMessage_IKKEM_FS:
		tryIK := socket.NewNoiseHandshake()
		tryIK.Start(socket.NoiseIKKemFSPattern, socket.WAConnHeader)
		tryIK.Authenticate(s.static.Pub[:])
		tryIK.Authenticate(clientEph)
		extCT := ch.GetExtendedCiphertext()
		extEph := ch.GetExtendedEphemeral()
		var ok bool
		if len(extCT) == pqIKCiphertextTLVLen && extCT[0] == pqTLVTagClientIKCiphertext &&
			len(extEph) == pqIKEphemeralTLVLen && extEph[0] == pqTLVTagClientIKEphemeral {
			ct1 := extCT[3:]
			ss1 := make([]byte, mlkem512.SharedKeySize)
			s.kemPriv.DecapsulateTo(ss1, ct1)
			tryIK.Authenticate(ct1)
			_ = tryIK.MixIntoKey(ss1)
			ephPayload := extEph[3:]
			tryIK.Authenticate(ephPayload)
			_ = tryIK.MixSharedSecretIntoKey(*s.static.Priv, [32]byte(clientEph))
			combined, decErr := tryIK.Decrypt(ch.GetPayload())
			if decErr == nil && len(combined) >= 32 {
				clientStatic := [32]byte(combined[:32])
				_ = tryIK.MixSharedSecretIntoKey(*s.static.Priv, clientStatic)
				tryIK.Authenticate(ephem.Pub[:])
				ct2, ss2, encErr := encapsulateMLKEM512(ephPayload[2:])
				if encErr == nil {
					tryIK.Authenticate(ct2)
					_ = tryIK.MixIntoKey(ss2)
					_ = tryIK.MixSharedSecretIntoKey(*ephem.Priv, [32]byte(clientEph))
					_ = tryIK.MixSharedSecretIntoKey(*ephem.Priv, clientStatic)
					encSP := tryIK.Encrypt(nil)
					ct2TLV := make([]byte, pqIKCiphertextTLVLen)
					ct2TLV[0] = pqTLVTagServerIKCiphertext
					binary.BigEndian.PutUint16(ct2TLV[1:3], uint16(mlkem512.CiphertextSize))
					copy(ct2TLV[3:], ct2)
					shBytes, _ := proto.Marshal(&waWa6.HandshakeMessage{
						ServerHello: &waWa6.HandshakeMessage_ServerHello{
							Ephemeral:          ephem.Pub[:],
							Payload:            encSP,
							ExtendedCiphertext: ct2TLV,
						},
					})
					if ws.Write(r.Context(), websocket.MessageBinary, frameBytes(shBytes)) == nil {
						nh = tryIK
						s.lastMode.Store("IKkem-FS")
						ok = true
					}
				}
			}
		}
		if !ok {
			nh, err = runXX(socket.NoiseXXKemFSFallbackPattern, true, "XXkem-FSfallback")
			if err != nil {
				return
			}
		}
	case ch.GetPqMode() == waWa6.HandshakeMessage_XXKEM_FS:
		nh, err = runXX(socket.NoiseXXKemFSPattern, true, "XXkem-FS")
		if err != nil {
			return
		}
	case len(ch.GetStatic()) > 0 && len(ch.GetPayload()) > 0:
		tryIK := socket.NewNoiseHandshake()
		tryIK.Start(socket.NoiseIKPattern, socket.WAConnHeader)
		tryIK.Authenticate(s.static.Pub[:])
		tryIK.Authenticate(clientEph)
		_ = tryIK.MixSharedSecretIntoKey(*s.static.Priv, [32]byte(clientEph))
		clientStatic, decErr := tryIK.Decrypt(ch.GetStatic())
		var ok bool
		if decErr == nil && len(clientStatic) == 32 {
			_ = tryIK.MixSharedSecretIntoKey(*s.static.Priv, [32]byte(clientStatic))
			if _, decErr = tryIK.Decrypt(ch.GetPayload()); decErr == nil {
				tryIK.Authenticate(ephem.Pub[:])
				_ = tryIK.MixSharedSecretIntoKey(*ephem.Priv, [32]byte(clientEph))
				_ = tryIK.MixSharedSecretIntoKey(*ephem.Priv, [32]byte(clientStatic))
				encSP := tryIK.Encrypt(nil)
				shBytes, _ := proto.Marshal(&waWa6.HandshakeMessage{
					ServerHello: &waWa6.HandshakeMessage_ServerHello{
						Ephemeral: ephem.Pub[:],
						Payload:   encSP,
					},
				})
				if ws.Write(r.Context(), websocket.MessageBinary, frameBytes(shBytes)) == nil {
					nh = tryIK
					s.lastMode.Store("IK")
					ok = true
				}
			}
		}
		if !ok {
			nh, err = runXX(socket.NoiseXXFallbackPattern, false, "XXfallback")
			if err != nil {
				return
			}
		}
	default:
		nh, err = runXX(socket.NoiseStartPattern, false, "XX")
		if err != nil {
			return
		}
	}

	s.handshakeN.Add(1)
	report(fmt.Sprint(s.lastMode.Load()))
	// Verify post-handshake encrypted transport works: send an encrypted <success> node
	// using the server's write key (= client's read key).
	// Reuse NoiseHandshake.Finish? We can't call Finish directly without FrameSocket,
	// so keep connection alive until client disconnects.
	_ = nh
	for {
		if _, _, err := ws.Read(r.Context()); err != nil {
			return
		}
	}
}

// waitHandshake returns the result of the fixture's next connection.
func (s *testNoiseServer) waitHandshake(t *testing.T) string {
	t.Helper()
	select {
	case result := <-s.results:
		return result
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the fixture's handshake result")
		return ""
	}
}

func newTestDevice(t *testing.T) *store.Device {
	t.Helper()
	identity := keys.NewKeyPair()
	advSecret := make([]byte, 32)
	if _, err := rand.Read(advSecret); err != nil {
		t.Fatal(err)
	}
	return &store.Device{
		NoiseKey:       keys.NewKeyPair(),
		IdentityKey:    identity,
		SignedPreKey:   identity.CreateSignedPreKey(1),
		RegistrationID: 12345,
		AdvSecretKey:   advSecret,
	}
}

func newTestHandshakeClient(t *testing.T, srv *testNoiseServer) *Client {
	t.Helper()
	cli := NewClient(newTestDevice(t), waLog.Noop)
	cli.EnableAutoReconnect = false
	cli.SocketConfig = &SocketConfig{
		URL:                       srv.wsURL(),
		NoiseCertificateAuthority: srv.root.Pub,
	}
	return cli
}

func TestNoiseHandshakeLoopbackPatterns(t *testing.T) {
	root := keys.NewKeyPair()
	srv1 := newTestNoiseServer(t, root)
	srv2 := newTestNoiseServer(t, root)

	t.Run("classical_XX_then_IK_then_XXfallback", func(t *testing.T) {
		cli := newTestHandshakeClient(t, srv1)
		cli.NoiseHandshakeMode = NoiseHandshakeClassical
		cli.EnableNoiseIKResume = true

		// 1. Initial classical XX caches server static key.
		if err := cli.Connect(); err != nil {
			t.Fatalf("XX connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv1.waitHandshake(t); got != "XX" {
			t.Fatalf("expected XX, got %v", got)
		}
		cached := cli.GetServerNoiseKeys()
		if cached == nil || cached.Static != *srv1.static.Pub {
			t.Fatalf("expected cached srv1 static key")
		}

		// 2. Reconnect to same server uses 0-RTT classical IK.
		if err := cli.Connect(); err != nil {
			t.Fatalf("IK connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv1.waitHandshake(t); got != "IK" {
			t.Fatalf("expected IK, got %v", got)
		}

		// 3. Reconnect to srv2 (different static key) triggers XXfallback and updates cache.
		cli.SocketConfig.URL = srv2.wsURL()
		if err := cli.Connect(); err != nil {
			t.Fatalf("XXfallback connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv2.waitHandshake(t); got != "XXfallback" {
			t.Fatalf("expected XXfallback, got %v", got)
		}
		if got := cli.GetServerNoiseKeys(); got == nil || got.Static != *srv2.static.Pub {
			t.Fatalf("expected cached key to update to srv2 static")
		}

		// 4. Subsequent reconnect to srv2 succeeds via 0-RTT IK.
		if err := cli.Connect(); err != nil {
			t.Fatalf("post-fallback IK connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv2.waitHandshake(t); got != "IK" {
			t.Fatalf("expected IK after fallback, got %v", got)
		}
	})

	t.Run("pq_XXkem_FS_then_IKkem_FS_then_XXkem_FSfallback", func(t *testing.T) {
		cli := newTestHandshakeClient(t, srv1)
		cli.NoiseHandshakeMode = NoiseHandshakePQ

		// 1. Initial PQ XXkem-FS caches (Static, MLKEM512).
		if err := cli.Connect(); err != nil {
			t.Fatalf("XXkem-FS connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv1.waitHandshake(t); got != "XXkem-FS" {
			t.Fatalf("expected XXkem-FS, got %v", got)
		}
		cached := cli.GetServerNoiseKeys()
		if cached == nil || cached.Static != *srv1.static.Pub || !bytes.Equal(cached.MLKEM512, srv1.kemPub) {
			t.Fatalf("expected cached srv1 X25519 + ML-KEM-512 keys")
		}

		// 2. Reconnect to same server uses 0-RTT IKkem-FS.
		if err := cli.Connect(); err != nil {
			t.Fatalf("IKkem-FS connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv1.waitHandshake(t); got != "IKkem-FS" {
			t.Fatalf("expected IKkem-FS, got %v", got)
		}

		// 3. Reconnect with rotated ML-KEM-512 key only (same X25519 static) triggers XXkem-FSfallback.
		staleKemPub, _, err := mlkem512.GenerateKeyPair(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		staleKemBytes, _ := staleKemPub.MarshalBinary()
		cli.SetServerNoiseKeys(&ServerNoiseKeys{
			Static:   *srv1.static.Pub,
			MLKEM512: staleKemBytes,
		})
		if err := cli.Connect(); err != nil {
			t.Fatalf("XXkem-FSfallback (KEM rotated) connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv1.waitHandshake(t); got != "XXkem-FSfallback" {
			t.Fatalf("expected XXkem-FSfallback on rotated KEM key, got %v", got)
		}
		if got := cli.GetServerNoiseKeys(); got == nil || !bytes.Equal(got.MLKEM512, srv1.kemPub) {
			t.Fatalf("expected cached ML-KEM-512 key to refresh after fallback")
		}

		// 4. Reconnect to srv2 (both X25519 and ML-KEM-512 rotated) triggers XXkem-FSfallback, then IKkem-FS.
		cli.SocketConfig.URL = srv2.wsURL()
		if err := cli.Connect(); err != nil {
			t.Fatalf("XXkem-FSfallback (srv2) connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv2.waitHandshake(t); got != "XXkem-FSfallback" {
			t.Fatalf("expected XXkem-FSfallback on srv2, got %v", got)
		}
		if err := cli.Connect(); err != nil {
			t.Fatalf("post-fallback IKkem-FS connect failed: %v", err)
		}
		cli.Disconnect()
		if got := srv2.waitHandshake(t); got != "IKkem-FS" {
			t.Fatalf("expected IKkem-FS after fallback, got %v", got)
		}
	})
	t.Run("pq_undecodable_cached_KEM_key_runs_XXkem_FS", func(t *testing.T) {
		cli := newTestHandshakeClient(t, srv1)
		cli.NoiseHandshakeMode = NoiseHandshakePQ
		// The right length, but every coefficient is out of range.
		invalid := bytes.Repeat([]byte{0xff}, mlkem512.PublicKeySize)
		if validMLKEM512PublicKey(invalid) {
			t.Fatal("expected the all-0xff key to fail decoding")
		}
		cli.SetServerNoiseKeys(&ServerNoiseKeys{Static: *srv1.static.Pub, MLKEM512: invalid})
		if err := cli.Connect(); err != nil {
			t.Fatalf("connect with undecodable cached KEM key failed: %v", err)
		}
		cli.Disconnect()
		if got := srv1.waitHandshake(t); got != "XXkem-FS" {
			t.Fatalf("expected XXkem-FS, got %v", got)
		}
		if got := cli.GetServerNoiseKeys(); got == nil || !bytes.Equal(got.MLKEM512, srv1.kemPub) {
			t.Fatalf("expected the cached ML-KEM-512 key to be replaced")
		}
	})
}

func TestXXClientPayloadBuiltAfterServerHelloValidation(t *testing.T) {
	cli := newTestHandshakeClient(t, newTestNoiseServer(t, keys.NewKeyPair()))
	called := false
	cli.GetClientPayload = func() *waWa6.ClientPayload {
		called = true
		return cli.Store.GetClientPayload()
	}
	ephemeral := keys.NewKeyPair()
	for name, hello := range map[string]*waWa6.HandshakeMessage_ServerHello{
		"missing": nil,
		"undecryptable": {
			Ephemeral: keys.NewKeyPair().Pub[:],
			Static:    bytes.Repeat([]byte{1}, 48),
			Payload:   bytes.Repeat([]byte{2}, 64),
		},
	} {
		nh := socket.NewNoiseHandshake()
		nh.Start(socket.NoiseStartPattern, socket.WAConnHeader)
		nh.Authenticate(ephemeral.Pub[:])
		if _, err := cli.finishXXServerHello(nh, nil, *ephemeral, hello, nil, false, false); err == nil {
			t.Fatalf("%s ServerHello: expected an error", name)
		}
		if called {
			t.Fatalf("%s ServerHello: client payload was built before validation", name)
		}
	}
}

func testBarbackRootKey() [32]byte {
	return [32]byte{
		0x70, 0x5e, 0x3c, 0x5b, 0x8d, 0xe0, 0x52, 0xe7,
		0xb6, 0x46, 0xff, 0xd5, 0x69, 0xfe, 0x6f, 0x79,
		0x84, 0xd3, 0xf2, 0x4b, 0x45, 0xed, 0x4b, 0x3a,
		0x21, 0xff, 0x71, 0x5d, 0x30, 0x3e, 0xcf, 0x73,
	}
}

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

// TestBarbackPQNoiseInterop verifies live Go <-> Rust Barback PQ Noise interoperability
// across XXkem-FS, IKkem-FS, XXkem-FSfallback, and classical XXfallback, including
// post-handshake encrypted stanza delivery (<iq xmlns="md"><pair-device>).
//
// Set BARBACK_BIN=/path/to/barback to run.
func TestBarbackPQNoiseInterop(t *testing.T) {
	barbackBin := os.Getenv("BARBACK_BIN")
	if barbackBin == "" {
		t.Skip("BARBACK_BIN not set; skipping live Barback interop test")
	}

	port := freeTCPPort(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cmd := exec.CommandContext(ctx, barbackBin, "--no-tls", "--port", fmt.Sprintf("%d", port))
	logBuf := &lockedBuffer{}
	cmd.Stdout = logBuf
	cmd.Stderr = logBuf
	if err := cmd.Start(); err != nil {
		t.Fatalf("failed to start barback: %v", err)
	}
	t.Cleanup(func() {
		cancel()
		_ = cmd.Wait()
	})

	addr := fmt.Sprintf("127.0.0.1:%d", port)
	deadline := time.Now().Add(10 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("barback did not listen on %s in time; logs:\n%s", addr, logBuf.String())
		}
		time.Sleep(100 * time.Millisecond)
	}

	root := testBarbackRootKey()
	wsURL := fmt.Sprintf("ws://%s/ws/chat", addr)

	connectAndExpectQR := func(t *testing.T, cli *Client) {
		t.Helper()
		qrChan, err := cli.GetQRChannel(context.Background())
		if err != nil {
			t.Fatalf("GetQRChannel: %v", err)
		}
		if err := cli.Connect(); err != nil {
			t.Fatalf("Connect failed: %v\nbarback logs:\n%s", err, logBuf.String())
		}
		defer cli.Disconnect()
		select {
		case evt := <-qrChan:
			if evt.Event != "code" || evt.Code == "" {
				t.Fatalf("expected encrypted QR code stanza from Barback, got event=%q err=%v", evt.Event, evt.Error)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for encrypted pair-device QR from Barback\nlogs:\n%s", logBuf.String())
		}
	}

	makeClient := func(mode NoiseHandshakeMode) *Client {
		cli := NewClient(newTestDevice(t), waLog.Noop)
		cli.EnableAutoReconnect = false
		cli.NoiseHandshakeMode = mode
		cli.SocketConfig = &SocketConfig{
			URL:                       wsURL,
			Origin:                    "https://web.whatsapp.com",
			NoiseCertificateAuthority: &root,
		}
		return cli
	}

	// 1. PQ XXkem-FS against Barback -> learns Barback's (Static, MLKEM512)
	pqCli := makeClient(NoiseHandshakePQ)
	connectAndExpectQR(t, pqCli)
	learned := pqCli.GetServerNoiseKeys()
	if learned == nil || len(learned.MLKEM512) != mlkem512.PublicKeySize {
		t.Fatalf("expected learned Barback X25519 + 800B ML-KEM-512 keys, got %+v", learned)
	}

	// 2. PQ IKkem-FS 0-RTT resume against the same Barback server
	connectAndExpectQR(t, pqCli)

	// 3. PQ IKkem-FS -> XXkem-FSfallback with rotated ML-KEM-512 key
	staleKem, _, err := mlkem512.GenerateKeyPair(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	staleKemBytes, _ := staleKem.MarshalBinary()
	pqCli.SetServerNoiseKeys(&ServerNoiseKeys{
		Static:   learned.Static,
		MLKEM512: staleKemBytes,
	})
	connectAndExpectQR(t, pqCli)
	refreshed := pqCli.GetServerNoiseKeys()
	if refreshed == nil || !bytes.Equal(refreshed.MLKEM512, learned.MLKEM512) {
		t.Fatalf("expected XXkem-FSfallback to refresh cached Barback ML-KEM-512 key")
	}

	// 4. Classical IK -> XXfallback against Barback with stale server static key
	classicCli := makeClient(NoiseHandshakeClassical)
	staleStatic := keys.NewKeyPair()
	classicCli.SetServerNoiseKeys(&ServerNoiseKeys{Static: *staleStatic.Pub})
	connectAndExpectQR(t, classicCli)
	classicLearned := classicCli.GetServerNoiseKeys()
	if classicLearned == nil || classicLearned.Static != learned.Static {
		t.Fatalf("expected XXfallback to refresh cached Barback X25519 static key")
	}
	// 5. Classical IK 0-RTT resume against Barback using refreshed key
	connectAndExpectQR(t, classicCli)

	// Barback logs one "Processed ClientHello (<pattern>, ...)" line per
	// connection. Check the exact pattern of each connection, in order.
	logs := logBuf.String()
	var got []string
	for _, m := range barbackClientHelloPattern.FindAllStringSubmatch(logs, -1) {
		got = append(got, m[1])
	}
	want := []string{"XxKemFs", "IkKemFs", "XxKemFsFallback", "XxFallback", "Ik"}
	if !slices.Equal(got, want) {
		t.Errorf("Barback handshake patterns = %q, want %q;\nlogs:\n%s", got, want, logs)
	}
}

var barbackClientHelloPattern = regexp.MustCompile(`Processed ClientHello \(([A-Za-z]+),`)

// lockedBuffer lets the test read Barback's output while the process is
// still writing it.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// Keep unused import check satisfied if waBinary is only referenced via types.
var _ *waBinary.Node
