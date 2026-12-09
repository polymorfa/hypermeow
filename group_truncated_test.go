package whatsmeow

import (
	"context"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

// WAWebGroupQueryJob.queryAllGroups: the participating list can hold <group truncated="true" size=N/>
// stubs, which WAWebQueryAndUpdateGroupMetadataJob refetches with a batched <query><group jid/></query>.
func TestGetJoinedGroupsRefetchesTruncatedGroups(t *testing.T) {
	id := types.JID{User: "15550000000", Device: 7, Server: types.DefaultUserServer}
	device, _, _ := newPQTestDevice(id, &store.NoopStore{})
	cli := NewClient(device, waLog.Noop)

	member := waBinary.Node{Tag: "participant", Attrs: waBinary.Attrs{"jid": types.NewJID("15550000001", types.DefaultUserServer)}}
	fullGroup := func(id, subject string) waBinary.Node {
		return waBinary.Node{
			Tag:     "group",
			Attrs:   waBinary.Attrs{"id": id, "subject": subject, "creation": "1700000000", "s_t": "1700000000", "addressing_mode": "lid"},
			Content: []waBinary.Node{member},
		}
	}

	var batchQuery *waBinary.Node
	sent := installIQResponder(t, cli, func(node *waBinary.Node) *waBinary.Node {
		child := node.GetChildren()[0]
		switch child.Tag {
		case "participating":
			return iqResult(node, waBinary.Node{Tag: "groups", Content: []waBinary.Node{
				fullGroup("120363000000000001", "Small group"),
				{Tag: "group", Attrs: waBinary.Attrs{"id": "120363000000000002", "truncated": "true", "size": "3000"}},
			}})
		case "query":
			batchQuery = &child
			return iqResult(node, waBinary.Node{Tag: "groups", Content: []waBinary.Node{
				fullGroup("120363000000000002", "Big group"),
			}})
		}
		return iqResult(node)
	})

	groups, err := cli.GetJoinedGroups(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(sent.iqs()) != 2 || batchQuery == nil {
		t.Fatalf("expected the participating query and one batch query, got %d IQs", len(sent.iqs()))
	}
	if jids := batchQuery.GetChildrenByTag("group"); len(jids) != 1 || jids[0].AttrGetter().JID("jid").User != "120363000000000002" {
		t.Fatalf("unexpected batch query: %s", batchQuery.String())
	}
	names := map[string]string{}
	for _, group := range groups {
		names[group.JID.User] = group.Name
	}
	if len(groups) != 2 || names["120363000000000001"] != "Small group" || names["120363000000000002"] != "Big group" {
		t.Fatalf("unexpected groups: %v", names)
	}
}
