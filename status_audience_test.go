// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/polymorfa/libsignal-protocol-go/session"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/proto/waE2E"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

type contactListStub struct {
	store.NoopStore
	contacts map[types.JID]types.ContactInfo
}

func (c *contactListStub) GetAllContacts(context.Context) (map[types.JID]types.ContactInfo, error) {
	return c.contacts, nil
}

type senderKeyStub struct {
	store.NoopStore
	keys map[string][]byte
}

func (s *senderKeyStub) PutSenderKey(_ context.Context, group, user string, session []byte) error {
	s.keys[group+user] = session
	return nil
}

func (s *senderKeyStub) GetSenderKey(_ context.Context, group, user string) ([]byte, error) {
	return s.keys[group+user], nil
}

type reverseFailLIDs struct{ *lidMapStub }

func (reverseFailLIDs) GetManyPNsForLIDs(context.Context, []types.JID) (map[types.JID]types.JID, error) {
	return nil, errors.New("reverse lookup failed")
}

type statusAudienceTest struct {
	privacy    string // the type of the server list
	list       []types.JID
	contacts   []types.JID
	mapped     map[string]string    // known PN to LID users
	onServer   map[string]types.JID // LIDs the server returns
	serverFail bool
	lidErr     string // user whose LID the server answers with an error, or "all"
	noPrivacy  bool   // the server answers without <privacy>
	storeErr   error
	reverseErr bool
}

var (
	statusOwnPN  = pnDevice("15550000001", 0)
	statusOwnLID = lidDevice("100000000000001", 0)
	alicePN      = pnDevice("15550000002", 0)
	aliceLID     = lidDevice("200000000000002", 0)
	bobPN        = pnDevice("15550000003", 0)
	bobLID       = lidDevice("200000000000003", 0)
	carolLID     = lidDevice("200000000000004", 0)
)

func (st *statusAudienceTest) client(t *testing.T, log waLog.Logger) (*Client, *sentNodes) {
	t.Helper()
	if st.mapped == nil {
		st.mapped = make(map[string]string)
	}
	lids := newLIDMapStub(st.mapped)
	lids.err = st.storeErr
	own := statusOwnPN
	own.Device = 7
	device, _ := newSignalTestDevice(own, lids)
	if st.reverseErr {
		device.LIDs = reverseFailLIDs{lids}
	}
	device.LID = statusOwnLID
	device.LID.Device = 7
	contacts := &contactListStub{contacts: map[types.JID]types.ContactInfo{
		statusOwnPN:                     {FullName: "Me"},
		statusOwnLID:                    {FullName: "Me"},
		lidDevice("200000000000099", 0): {PushName: "not in the address book"},
	}}
	for _, jid := range st.contacts {
		contacts.contacts[jid] = types.ContactInfo{FullName: "Contact"}
	}
	device.Contacts = contacts
	cli := NewClient(device, log)
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		switch node.AttrGetter().String("xmlns") {
		case "status":
			if st.noPrivacy {
				return iqResult(node)
			}
			var users []waBinary.Node
			for _, jid := range st.list {
				users = append(users, waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}})
			}
			return iqResult(node, waBinary.Node{Tag: "privacy", Content: []waBinary.Node{
				{Tag: "list", Attrs: waBinary.Attrs{"type": st.privacy, "default": "true"}, Content: users},
			}})
		case "usync":
			if st.serverFail {
				return iqError(node)
			}
			var users []waBinary.Node
			for _, jid := range requestedUSync(node) {
				user := waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{"jid": jid}}
				if lid, ok := st.onServer[jid.User]; ok {
					user.Content = []waBinary.Node{{Tag: "lid", Attrs: waBinary.Attrs{"val": lid}}}
				} else if st.lidErr == jid.User {
					user.Content = []waBinary.Node{lidErrorNode()}
				}
				users = append(users, user)
			}
			if st.lidErr == "all" {
				return usyncLIDError(node)
			}
			return usyncResult(node, users...)
		}
		return iqResult(node)
	})
	return cli, sent
}

func sameJIDs(got []types.JID, want ...types.JID) bool {
	byUser := func(a, b types.JID) int { return strings.Compare(a.String(), b.String()) }
	return slices.Equal(slices.SortedFunc(slices.Values(got), byUser), slices.SortedFunc(slices.Values(want), byUser))
}

func TestStatusAudience(t *testing.T) {
	known := func() map[string]string {
		return map[string]string{alicePN.User: aliceLID.User, bobPN.User: bobLID.User}
	}
	withDevice := alicePN
	withDevice.Device = 3
	for name, test := range map[string]struct {
		statusAudienceTest
		want []types.JID
	}{
		"contacts are sent as LIDs": {
			statusAudienceTest{privacy: "contacts", contacts: []types.JID{alicePN, carolLID}, mapped: known()},
			[]types.JID{aliceLID, carolLID},
		},
		"contact saved by phone number and LID": {
			statusAudienceTest{privacy: "contacts", contacts: []types.JID{alicePN, aliceLID}, mapped: known()},
			[]types.JID{aliceLID},
		},
		"unknown LID of a contact is looked up": {
			statusAudienceTest{privacy: "contacts", contacts: []types.JID{alicePN}, onServer: map[string]types.JID{alicePN.User: aliceLID}},
			[]types.JID{aliceLID},
		},
		"contact without LID is left out": {
			statusAudienceTest{privacy: "contacts", contacts: []types.JID{alicePN, bobLID}},
			[]types.JID{bobLID},
		},
		"excluded phone number, contact by phone number": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{alicePN, bobPN}, mapped: known()},
			[]types.JID{bobLID},
		},
		"excluded phone number, contact by LID": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{aliceLID, bobPN}, mapped: known()},
			[]types.JID{bobLID},
		},
		"excluded LID, contact by phone number": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{aliceLID}, contacts: []types.JID{alicePN, bobPN}, mapped: known()},
			[]types.JID{bobLID},
		},
		"excluded LID, contact by both": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{aliceLID}, contacts: []types.JID{alicePN, aliceLID, bobPN}, mapped: known()},
			[]types.JID{bobLID},
		},
		"excluded phone number with a device": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{withDevice}, contacts: []types.JID{aliceLID, bobLID}, mapped: known()},
			[]types.JID{bobLID},
		},
		"unknown LID of an excluded phone number is looked up": {
			statusAudienceTest{
				privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{aliceLID, bobLID, carolLID},
				onServer: map[string]types.JID{alicePN.User: aliceLID},
			},
			[]types.JID{bobLID, carolLID},
		},
		"excluded phone number without LID may be any contact without phone number": {
			statusAudienceTest{
				privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{aliceLID, bobLID},
				mapped: map[string]string{bobPN.User: bobLID.User},
			},
			[]types.JID{bobLID},
		},
		"server error for the LID of one contact": {
			statusAudienceTest{
				privacy: "contacts", contacts: []types.JID{alicePN, bobPN, carolLID},
				onServer: map[string]types.JID{bobPN.User: bobLID}, lidErr: alicePN.User,
			},
			[]types.JID{bobLID, carolLID},
		},
		"server error for the LID of an excluded phone number": {
			statusAudienceTest{
				privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{alicePN, aliceLID, bobPN},
				onServer: map[string]types.JID{bobPN.User: bobLID}, lidErr: alicePN.User,
			},
			[]types.JID{bobLID},
		},
		"excluded LID without phone number": {
			statusAudienceTest{
				privacy: "blacklist", list: []types.JID{aliceLID}, contacts: []types.JID{alicePN, bobPN, carolLID},
				mapped: map[string]string{bobPN.User: bobLID.User},
			},
			[]types.JID{bobLID, carolLID},
		},
		"own account is never excluded": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{statusOwnPN}, contacts: []types.JID{bobPN}, mapped: known()},
			[]types.JID{bobLID},
		},
		"whitelist": {
			statusAudienceTest{privacy: "whitelist", list: []types.JID{alicePN, aliceLID, carolLID}, contacts: []types.JID{bobPN}, mapped: known()},
			[]types.JID{aliceLID, carolLID},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cli, _ := test.client(t, waLog.Noop)
			got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID)
			if err != nil {
				t.Fatal(err)
			}
			if want := append(test.want, statusOwnLID); !sameJIDs(got, want...) {
				t.Fatalf("audience = %v, want %v", got, want)
			}
		})
	}
}

func TestStatusAudienceErrorsFailTheSend(t *testing.T) {
	for name, test := range map[string]statusAudienceTest{
		"LID map": {
			privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{aliceLID}, storeErr: errors.New("db closed"),
		},
		"phone number map": {
			privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{aliceLID}, reverseErr: true,
		},
		"server lookup": {
			privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{aliceLID}, serverFail: true,
		},
		"LID query answered with an error": {
			privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{bobLID}, mapped: map[string]string{bobPN.User: bobLID.User}, lidErr: "all",
		},
		"no privacy settings in the answer": {
			noPrivacy: true, contacts: []types.JID{aliceLID},
		},
		"unknown privacy type": {
			privacy: "something-new", list: []types.JID{alicePN}, contacts: []types.JID{aliceLID},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cli, sent := test.client(t, waLog.Noop)
			if got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID); err == nil {
				t.Fatalf("no error, audience = %v", got)
			}
			if _, err := cli.SendMessage(context.Background(), types.StatusBroadcastJID, &waE2E.Message{Conversation: new("hi")}); err == nil {
				t.Fatal("no error from SendMessage")
			}
			if slices.ContainsFunc(sent.nodes, func(node *waBinary.Node) bool { return node.Tag == "message" }) {
				t.Fatal("status was sent")
			}
		})
	}
}

// The same person in another form of the JID, in the list and in the contacts.
func TestStatusExclusionMatchesOtherForms(t *testing.T) {
	forms := []types.JID{
		alicePN, aliceLID, pnDevice(alicePN.User, 3), lidDevice(aliceLID.User, 3),
		{User: alicePN.User, Server: types.LegacyUserServer},
		{User: alicePN.User, Device: 3, Server: types.LegacyUserServer},
		{User: alicePN.User + ":3", Server: types.LegacyUserServer},
		{User: alicePN.User, RawAgent: 1, Device: 3, Server: types.DefaultUserServer},
		{User: alicePN.User, Server: types.HostedServer},
		{User: alicePN.User, Device: HostedDeviceID, Server: types.HostedServer},
		{User: aliceLID.User, Server: types.HostedLIDServer},
		{User: aliceLID.User, Device: HostedDeviceID, Server: types.HostedLIDServer},
	}
	for _, excluded := range forms {
		for _, contact := range forms {
			test := statusAudienceTest{
				privacy: "blacklist", list: []types.JID{excluded}, contacts: []types.JID{contact, bobPN},
				mapped: map[string]string{alicePN.User: aliceLID.User, bobPN.User: bobLID.User},
			}
			cli, _ := test.client(t, waLog.Noop)
			got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID)
			if err != nil || !sameJIDs(got, bobLID, statusOwnLID) {
				t.Errorf("excluded %#v, contact %#v: audience = %v, %v", excluded, contact, got, err)
			}
		}
		for privacy, test := range map[string]statusAudienceTest{
			"contacts":  {contacts: []types.JID{excluded}},
			"whitelist": {list: []types.JID{excluded}},
		} {
			test.privacy, test.mapped = privacy, map[string]string{alicePN.User: aliceLID.User}
			cli, _ := test.client(t, waLog.Noop)
			got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID)
			if err != nil || !sameJIDs(got, aliceLID, statusOwnLID) {
				t.Errorf("%s with %#v: audience = %v, %v", privacy, excluded, got, err)
			}
		}
	}
}

// formLIDs returns the JIDs of a LID store in another form. With oneWay it has
// no LID for the phone number of alice.
type formLIDs struct {
	*lidMapStub
	form   func(types.JID) types.JID
	oneWay bool
}

func (f formLIDs) GetManyLIDsForPNs(ctx context.Context, pns []types.JID) (map[types.JID]types.JID, error) {
	found, err := f.lidMapStub.GetManyLIDsForPNs(ctx, pns)
	for pn, lid := range found {
		found[pn] = f.form(lid)
	}
	if f.oneWay {
		delete(found, alicePN)
	}
	return found, err
}

func (f formLIDs) GetManyPNsForLIDs(ctx context.Context, lids []types.JID) (map[types.JID]types.JID, error) {
	found, err := f.lidMapStub.GetManyPNsForLIDs(ctx, lids)
	for lid, pn := range found {
		found[lid] = f.form(pn)
	}
	return found, err
}

// A LID store may return its JIDs in any form.
func TestStatusExclusionMatchesOtherFormsOfTheStore(t *testing.T) {
	hosted := map[string]string{types.HiddenUserServer: types.HostedLIDServer, types.DefaultUserServer: types.HostedServer}
	for name, form := range map[string]func(types.JID) types.JID{
		"agent":  func(jid types.JID) types.JID { jid.RawAgent = 1; return jid },
		"device": func(jid types.JID) types.JID { jid.Device = 3; return jid },
		"hosted": func(jid types.JID) types.JID { jid.Server = hosted[jid.Server]; return jid },
		"hosted device": func(jid types.JID) types.JID {
			return types.JID{User: jid.User, Device: HostedDeviceID, Server: hosted[jid.Server]}
		},
		"device in the user": func(jid types.JID) types.JID { jid.User += ":3"; return jid },
	} {
		for _, excluded := range []types.JID{alicePN, aliceLID} {
			for _, contact := range []types.JID{alicePN, aliceLID} {
				for _, oneWay := range []bool{false, true} {
					test := statusAudienceTest{
						privacy: "blacklist", list: []types.JID{excluded}, contacts: []types.JID{contact, bobPN, bobLID},
						mapped: map[string]string{alicePN.User: aliceLID.User, bobPN.User: bobLID.User},
					}
					cli, _ := test.client(t, waLog.Noop)
					cli.Store.LIDs = formLIDs{newLIDMapStub(test.mapped), form, oneWay}
					got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID)
					if err != nil || !sameJIDs(got, bobLID, statusOwnLID) {
						t.Errorf("%s, excluded %v, contact %v, one way %v: audience = %v, %v", name, excluded, contact, oneWay, got, err)
					}
				}
			}
		}
	}
}

// A status that would reach none of the people it is meant for is not sent. One
// that is meant for nobody is.
func TestStatusForUnresolvedAudience(t *testing.T) {
	bot := types.NewJID("200000000000002", types.BotServer)
	for name, test := range map[string]struct {
		statusAudienceTest
		fails bool
	}{
		"contacts without LID":  {statusAudienceTest{privacy: "contacts", contacts: []types.JID{alicePN, bobPN}}, true},
		"whitelist without LID": {statusAudienceTest{privacy: "whitelist", list: []types.JID{alicePN}}, true},
		"unsupported whitelist": {statusAudienceTest{privacy: "whitelist", list: []types.JID{bot}}, true},
		"contacts who may be excluded": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{alicePN}, contacts: []types.JID{bobLID, carolLID}}, true,
		},
		"one excluded, the other without LID": {
			statusAudienceTest{privacy: "blacklist", list: []types.JID{aliceLID}, contacts: []types.JID{aliceLID, bobPN}}, true,
		},
		"no contacts":                           {statusAudienceTest{privacy: "contacts"}, false},
		"no contacts, one excluded without LID": {statusAudienceTest{privacy: "blacklist", list: []types.JID{alicePN}}, false},
		"everybody excluded":                    {statusAudienceTest{privacy: "blacklist", list: []types.JID{alicePN, bobLID}, contacts: []types.JID{alicePN, bobLID}}, false},
		"empty whitelist":                       {statusAudienceTest{privacy: "whitelist", contacts: []types.JID{alicePN}}, false},
		"only myself":                           {statusAudienceTest{privacy: "whitelist", list: []types.JID{statusOwnPN}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			cli, _ := test.client(t, waLog.Noop)
			got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID)
			if (err != nil) != test.fails || !test.fails && !sameJIDs(got, statusOwnLID) {
				t.Fatalf("audience = %v, %v", got, err)
			}
		})
	}
}

// An exclusion that names nobody known fails the send; a contact is left out.
func TestStatusWithUnknownJIDForm(t *testing.T) {
	for name, jid := range map[string]any{
		"bot": types.NewJID("200000000000002", types.BotServer), "interop": types.NewJID("200000000000002", types.InteropServer),
		"group": types.NewJID("120363000000000000", types.GroupServer), "no user": types.NewJID("", types.DefaultUserServer),
		"not a number": types.NewJID("+15550000002", types.DefaultUserServer), "two devices": types.NewJID("15550000002:3:4", types.DefaultUserServer),
		"text": "15550000002", "missing": nil,
	} {
		t.Run(name, func(t *testing.T) {
			test := statusAudienceTest{privacy: "blacklist", contacts: []types.JID{aliceLID, bobLID}}
			cli, _ := test.client(t, waLog.Noop)
			user := waBinary.Node{Tag: "user", Attrs: waBinary.Attrs{}}
			if jid != nil {
				user.Attrs["jid"] = jid
			}
			installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
				return iqResult(node, waBinary.Node{Tag: "privacy", Content: []waBinary.Node{
					{Tag: "list", Attrs: waBinary.Attrs{"type": test.privacy, "default": "true"}, Content: []waBinary.Node{user}},
				}})
			})
			if got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID); err == nil {
				t.Fatalf("no error, audience = %v", got)
			}
			if jid, ok := jid.(types.JID); ok {
				test = statusAudienceTest{privacy: "contacts", contacts: []types.JID{jid, bobLID}}
				cli, _ = test.client(t, waLog.Noop)
				got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID)
				if err != nil || !sameJIDs(got, bobLID, statusOwnLID) {
					t.Fatalf("audience = %v, %v", got, err)
				}
			}
		})
	}
}

type warnRecorder struct {
	waLog.Logger
	lines []string
}

func (l *warnRecorder) Warnf(msg string, args ...any) {
	l.lines = append(l.lines, fmt.Sprintf(msg, args...))
}

func TestStatusAudienceLogsHowManyWereLeftOut(t *testing.T) {
	test := statusAudienceTest{
		privacy: "blacklist", list: []types.JID{pnDevice("15550000009", 0)}, contacts: []types.JID{alicePN, bobPN, carolLID, pnDevice("15550000005", 0)},
		mapped: map[string]string{"15550000005": "200000000000005"},
	}
	log := &warnRecorder{Logger: waLog.Noop}
	cli, _ := test.client(t, log)
	got, err := cli.getBroadcastListParticipants(context.Background(), types.StatusBroadcastJID)
	if err != nil || !sameJIDs(got, lidDevice("200000000000005", 0), statusOwnLID) {
		t.Fatalf("audience = %v, %v", got, err)
	}
	text := strings.Join(log.lines, "\n")
	if len(log.lines) != 2 || !strings.Contains(text, "2 contacts") || !strings.Contains(text, "1 contacts") {
		t.Fatalf("warnings = %q", log.lines)
	}
	for _, jid := range []types.JID{alicePN, bobPN, carolLID} {
		if strings.Contains(text, jid.User) {
			t.Fatalf("warning names a contact: %q", text)
		}
	}
}

// The stanza goes to the devices of the LIDs, and the own LID is the sender.
func TestStatusIsSentToLIDs(t *testing.T) {
	ctx := context.Background()
	test := statusAudienceTest{
		privacy: "blacklist", list: []types.JID{bobPN}, contacts: []types.JID{alicePN, bobLID},
		mapped: map[string]string{alicePN.User: aliceLID.User, bobPN.User: bobLID.User},
	}
	cli, sent := test.client(t, waLog.Noop)
	cli.Store.SenderKeys = &senderKeyStub{keys: make(map[string][]byte)}
	for _, jid := range []types.JID{aliceLID, bobLID, statusOwnLID, alicePN, statusOwnPN} {
		peer, _ := newSignalTestDevice(jid, &store.NoopStore{})
		if err := session.NewBuilderFromSignal(cli.Store, jid.SignalAddress(), pbSerializer).ProcessBundle(ctx, signalTestBundle(t, peer, 0)); err != nil {
			t.Fatal(err)
		}
		putBoundedCache(ensureMap(&cli.userDevicesCache), jid, deviceCache{devices: []types.JID{jid}}, maxUserDeviceCacheEntries)
	}
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond) // no ack arrives
	defer cancel()
	resp, err := cli.SendMessage(ctx, types.StatusBroadcastJID, &waE2E.Message{Conversation: new("hi")})
	var message *waBinary.Node
	for _, node := range sent.nodes {
		if node.Tag == "message" {
			message = node
		}
	}
	if message == nil {
		t.Fatalf("status was not sent: %v", err)
	}
	participants := message.GetChildByTag("participants")
	got := make([]types.JID, 0, 2)
	for _, to := range participants.GetChildrenByTag("to") {
		got = append(got, to.AttrGetter().JID("jid"))
	}
	if !slices.Equal(got, []types.JID{aliceLID, statusOwnLID}) {
		t.Fatalf("recipients = %v", got)
	}
	if resp.Sender != cli.getOwnLID() {
		t.Fatalf("sender = %v", resp.Sender)
	}
}
