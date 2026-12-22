// Copyright (c) 2026 Rajeh Taher
//
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"encoding/json"
	"reflect"
	"testing"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/store"
	"github.com/polymorfa/hypermeow/types"
)

func newTestNewsletterClient(t *testing.T, respond func(node *waBinary.Node) *waBinary.Node) (*Client, *[]waBinary.Node) {
	t.Helper()
	ownID := types.NewJID("15550001111", types.DefaultUserServer)
	ownLID := types.NewJID("10000001111", types.HiddenUserServer)
	cli := NewClient(&store.Device{ID: &ownID, LID: ownLID}, nil)
	var sent []waBinary.Node
	cli.testSendHook = func(payload []byte) error {
		unpacked, err := waBinary.Unpack(payload)
		if err != nil {
			return err
		}
		node, err := waBinary.Unmarshal(unpacked)
		if err != nil {
			return err
		}
		sent = append(sent, *node)
		if respond != nil {
			if resp := respond(node); resp != nil {
				cli.receiveResponse(context.Background(), resp)
			}
		}
		return nil
	}
	return cli, &sent
}

func makeMexIQResult(req *waBinary.Node, body string) *waBinary.Node {
	return &waBinary.Node{
		Tag: "iq",
		Attrs: waBinary.Attrs{
			"id":   req.AttrGetter().String("id"),
			"type": "result",
			"from": types.ServerJID,
		},
		Content: []waBinary.Node{{
			Tag:     "result",
			Content: []byte(body),
		}},
	}
}

func assertMexRequest(t *testing.T, node waBinary.Node, wantQueryID string) map[string]any {
	t.Helper()
	if node.Tag != "iq" {
		t.Fatalf("tag = %q, want iq", node.Tag)
	}
	ag := node.AttrGetter()
	if got := ag.String("xmlns"); got != "w:mex" {
		t.Fatalf("xmlns = %q, want w:mex", got)
	}
	if got := ag.String("type"); got != "get" {
		t.Fatalf("type = %q, want get", got)
	}
	if got := ag.JID("to"); got != types.ServerJID {
		t.Fatalf("to = %v, want %v", got, types.ServerJID)
	}
	query, ok := node.GetOptionalChildByTag("query")
	if !ok {
		t.Fatal("missing <query> child")
	}
	if got := query.AttrGetter().String("query_id"); got != wantQueryID {
		t.Fatalf("query_id = %q, want %q", got, wantQueryID)
	}
	raw, ok := query.Content.([]byte)
	if !ok {
		t.Fatalf("query content type = %T, want []byte", query.Content)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal query payload: %v", err)
	}
	vars, ok := payload["variables"].(map[string]any)
	if !ok {
		t.Fatalf("missing variables object in %s", raw)
	}
	return vars
}

func TestGetNewsletterDirectoryList(t *testing.T) {
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_newsletters_directory_list": {
					"page_info": {
						"hasNextPage": true,
						"hasPreviousPage": false,
						"startCursor": "cur-start",
						"endCursor": "cur-end"
					},
					"result": [{
						"id": "120363000000000001@newsletter",
						"thread_metadata": {
							"creation_time": "1700000000",
							"invite": "INV123",
							"handle": "dailynews",
							"subscribers_count": "4200",
							"name": {"id": "1", "text": "Daily News", "update_time": "1700000000000000"},
							"description": {"id": "2", "text": "News updates", "update_time": "1700000000000000"},
							"picture": {"id": "pic-1", "direct_path": "/v/pic", "type": "PREVIEW"},
							"verification": "VERIFIED"
						},
						"status_metadata": {
							"last_status_server_id": "55",
							"last_status_sent_time": "1700000100"
						}
					}]
				}
			}
		}`)
	})

	page, err := cli.GetNewsletterDirectoryList(context.Background(), &GetNewsletterDirectoryListParams{
		View:                types.NewsletterDirectoryViewTrending,
		CountryCodes:        []string{"US"},
		Categories:          []types.NewsletterDirectoryCategory{types.NewsletterDirectoryCategoryNews},
		Limit:               25,
		StartCursor:         "cur-0",
		FetchStatusMetadata: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(*sent) != 1 {
		t.Fatalf("sent %d nodes, want 1", len(*sent))
	}
	vars := assertMexRequest(t, (*sent)[0], "26125047313831973")
	wantVars := map[string]any{
		"fetch_status_metadata": true,
		"input": map[string]any{
			"view": "TRENDING",
			"filters": map[string]any{
				"country_codes": []any{"US"},
				"categories":    []any{"NEWS"},
			},
			"limit":        float64(25),
			"start_cursor": "cur-0",
		},
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}
	if page.PageInfo == nil || !page.PageInfo.HasNextPage || page.PageInfo.EndCursor != "cur-end" {
		t.Fatalf("unexpected page_info: %+v", page.PageInfo)
	}
	if len(page.Newsletters) != 1 {
		t.Fatalf("got %d newsletters, want 1", len(page.Newsletters))
	}
	nl := page.Newsletters[0]
	if nl.ID.String() != "120363000000000001@newsletter" || nl.ThreadMeta.Handle != "dailynews" || nl.ThreadMeta.SubscriberCount != 4200 || nl.ThreadMeta.VerificationState != types.NewsletterVerificationStateVerified {
		t.Fatalf("unexpected newsletter metadata: %+v", nl)
	}
	if nl.ThreadMeta.Picture == nil || nl.ThreadMeta.Picture.DirectPath != "/v/pic" {
		t.Fatalf("unexpected picture: %+v", nl.ThreadMeta.Picture)
	}
	if nl.StatusMeta == nil || nl.StatusMeta.LastStatusServerID != "55" || nl.StatusMeta.LastStatusSentTime.Unix() != 1700000100 {
		t.Fatalf("unexpected status metadata: %+v", nl.StatusMeta)
	}
}

func TestGetNewsletterDirectoryListDefaultsAndErrors(t *testing.T) {
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{"data":{"xwa2_newsletters_directory_list":{"page_info":null,"result":[]}}}`)
	})
	page, err := cli.GetNewsletterDirectoryList(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Newsletters) != 0 {
		t.Fatalf("got %d newsletters, want 0", len(page.Newsletters))
	}
	vars := assertMexRequest(t, (*sent)[0], "26125047313831973")
	input := vars["input"].(map[string]any)
	if input["view"] != "RECOMMENDED" {
		t.Fatalf("default view = %v, want RECOMMENDED", input["view"])
	}
	if _, hasCursor := input["start_cursor"]; hasCursor {
		t.Fatalf("unexpected start_cursor in %#v", input)
	}

	if _, err := cli.GetNewsletterDirectoryList(context.Background(), &GetNewsletterDirectoryListParams{View: "INVALID"}); err == nil {
		t.Fatal("expected invalid view error")
	}
	if _, err := cli.GetNewsletterDirectoryList(context.Background(), &GetNewsletterDirectoryListParams{Categories: []types.NewsletterDirectoryCategory{"UNKNOWN"}}); err == nil {
		t.Fatal("expected invalid category error")
	}
	if _, err := cli.GetNewsletterDirectoryList(context.Background(), &GetNewsletterDirectoryListParams{Limit: -1}); err == nil {
		t.Fatal("expected negative limit error")
	}

	for _, body := range []string{`{"data":{}}`, `{"data":{"xwa2_newsletters_directory_list":null}}`, `{"data":{"xwa2_newsletters_directory_list":{"page_info":null}}}`, `{"data":{"xwa2_newsletters_directory_list":"bad"}}`} {
		badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
			return makeMexIQResult(req, body)
		})
		if _, err := badCli.GetNewsletterDirectoryList(context.Background(), nil); err == nil {
			t.Fatalf("expected error for malformed body %s", body)
		}
	}
}

func TestSearchNewsletterDirectory(t *testing.T) {
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_newsletters_directory_search": {
					"page_info": {"hasNextPage": false, "hasPreviousPage": false, "startCursor": "", "endCursor": ""},
					"result": [{
						"id": "120363000000000002@newsletter",
						"thread_metadata": {
							"name": {"id": "1", "text": "Sports Hub", "update_time": "1700000000000000"},
							"verification": "UNVERIFIED"
						}
					}]
				}
			}
		}`)
	})

	page, err := cli.SearchNewsletterDirectory(context.Background(), SearchNewsletterDirectoryParams{
		SearchText: "sports",
		Categories: []types.NewsletterDirectoryCategory{types.NewsletterDirectoryCategorySports},
		Limit:      10,
	})
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "26301059626252132")
	wantVars := map[string]any{
		"fetch_status_metadata": false,
		"input": map[string]any{
			"search_text": "sports",
			"categories":  []any{"SPORTS"},
			"limit":       float64(10),
		},
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}
	if len(page.Newsletters) != 1 || page.Newsletters[0].ThreadMeta.Name.Text != "Sports Hub" {
		t.Fatalf("unexpected search result: %+v", page)
	}

	if _, err := cli.SearchNewsletterDirectory(context.Background(), SearchNewsletterDirectoryParams{SearchText: "   "}); err == nil {
		t.Fatal("expected empty search text error")
	}
	badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{"data":{"xwa2_newsletters_directory_search":null}}`)
	})
	if _, err := badCli.SearchNewsletterDirectory(context.Background(), SearchNewsletterDirectoryParams{SearchText: "sports"}); err == nil {
		t.Fatal("expected error for null search response")
	}
}

func TestGetNewsletterDirectoryCategoriesPreview(t *testing.T) {
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_newsletters_directory_category_preview": {
					"result": [{
						"category": "NEWS",
						"category_title": "News & Information",
						"newsletters": [{
							"id": "120363000000000003@newsletter",
							"thread_metadata": {
								"name": {"id": "1", "text": "World Desk", "update_time": "1700000000000000"},
								"verification": "VERIFIED"
							}
						}]
					}]
				}
			}
		}`)
	})

	previews, err := cli.GetNewsletterDirectoryCategoriesPreview(context.Background(), &GetNewsletterDirectoryCategoriesPreviewParams{
		Categories:       []types.NewsletterDirectoryCategory{types.NewsletterDirectoryCategoryNews, types.NewsletterDirectoryCategorySports},
		CountryCode:      "GB",
		PerCategoryLimit: 5,
	})
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "35266481849605779")
	wantVars := map[string]any{
		"fetch_status_metadata": false,
		"input": map[string]any{
			"categories":         []any{"NEWS", "SPORTS"},
			"country_code":       "GB",
			"per_category_limit": float64(5),
		},
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}
	if len(previews) != 1 || previews[0].Category != types.NewsletterDirectoryCategoryNews || previews[0].CategoryTitle != "News & Information" || len(previews[0].Newsletters) != 1 {
		t.Fatalf("unexpected category previews: %+v", previews)
	}

	badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{"data":{"xwa2_newsletters_directory_category_preview":null}}`)
	})
	if _, err := badCli.GetNewsletterDirectoryCategoriesPreview(context.Background(), nil); err == nil {
		t.Fatal("expected error for null preview response")
	}
}

func TestGetSimilarNewsletters(t *testing.T) {
	cli, sent := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{
			"data": {
				"xwa2_newsletters_similar": {
					"result": [{
						"id": "120363000000000004@newsletter",
						"state": {"type": "ACTIVE"},
						"thread_metadata": {
							"name": {"id": "1", "text": "Related Channel", "update_time": "1700000000000000"},
							"picture": {"id": "p4", "type": "PREVIEW", "direct_path": "/v/p4"},
							"verification": "VERIFIED"
						}
					}]
				}
			}
		}`)
	})

	target := types.NewJID("120363000000000001", types.NewsletterServer)
	similar, err := cli.GetSimilarNewsletters(context.Background(), target, &GetSimilarNewslettersParams{
		Limit: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	vars := assertMexRequest(t, (*sent)[0], "26217043484590756")
	wantVars := map[string]any{
		"fetch_status_metadata": false,
		"input": map[string]any{
			"newsletter_id": "120363000000000001@newsletter",
			"limit":         float64(8),
			"country_codes": []any{},
		},
	}
	if !reflect.DeepEqual(vars, wantVars) {
		t.Fatalf("variables = %#v, want %#v", vars, wantVars)
	}
	if len(similar) != 1 || similar[0].ID.String() != "120363000000000004@newsletter" || similar[0].State.Type != types.NewsletterStateActive {
		t.Fatalf("unexpected similar newsletters: %+v", similar)
	}

	if _, err := cli.GetSimilarNewsletters(context.Background(), types.NewJID("123", types.GroupServer), nil); err == nil {
		t.Fatal("expected non-newsletter JID error")
	}
	badCli, _ := newTestNewsletterClient(t, func(req *waBinary.Node) *waBinary.Node {
		return makeMexIQResult(req, `{"data":{"xwa2_newsletters_similar":{"result":null}}}`)
	})
	if _, err := badCli.GetSimilarNewsletters(context.Background(), target, nil); err == nil {
		t.Fatal("expected error for missing similar result")
	}
}
