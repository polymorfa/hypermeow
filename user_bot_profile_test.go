package whatsmeow

import (
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

func textNode(tag, content string) waBinary.Node {
	return waBinary.Node{Tag: tag, Content: []byte(content)}
}

func TestParseBotProfilesSkipsBotWithoutProfile(t *testing.T) {
	list := &waBinary.Node{Tag: "list", Content: []waBinary.Node{
		{
			Tag:   "user",
			Attrs: waBinary.Attrs{"jid": types.NewJID("867051314767696", types.BotServer)},
			Content: []waBinary.Node{{Tag: "bot", Content: []waBinary.Node{{
				Tag:   "profile",
				Attrs: waBinary.Attrs{"persona_id": "867051314767696$1"},
				Content: []waBinary.Node{
					textNode("name", "Meta AI"),
					textNode("attributes", ""),
					textNode("description", "Ask me anything"),
					textNode("category", ""),
					{Tag: "commands", Content: []waBinary.Node{
						textNode("description", "Commands"),
						{Tag: "command", Content: []waBinary.Node{textNode("name", "/imagine"), textNode("description", "Create images")}},
					}},
					{Tag: "prompts", Content: []waBinary.Node{
						{Tag: "prompt", Content: []waBinary.Node{textNode("emoji", "*"), textNode("text", "Give me ideas")}},
					}},
				},
			}}}},
		},
		{
			// a bot with no public profile comes back as an empty <bot/>
			Tag:     "user",
			Attrs:   waBinary.Attrs{"jid": types.NewJID("1807055946647697", types.BotServer)},
			Content: []waBinary.Node{{Tag: "bot"}},
		},
	}}

	profiles := parseBotProfiles(list)
	if len(profiles) != 1 {
		t.Fatalf("expected 1 profile, got %d", len(profiles))
	}
	got := profiles[0]
	if got.Name != "Meta AI" || got.PersonaID != "867051314767696$1" || got.CommandsDescription != "Commands" {
		t.Fatalf("unexpected profile: %+v", got)
	}
	if len(got.Commands) != 1 || got.Commands[0].Name != "/imagine" || len(got.Prompts) != 1 || got.Prompts[0] != "* Give me ideas" {
		t.Fatalf("unexpected commands/prompts: %+v", got)
	}
}
