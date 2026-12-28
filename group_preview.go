// Copyright (c) 2026 Rajeh Taher
// Licensed under the MIT License. See LICENSE-MIT for details.

package whatsmeow

import (
	"context"
	"fmt"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
)

// GetGroupPictureFromInvite requests the image associated with a private group invitation.
func (cli *Client) GetGroupPictureFromInvite(ctx context.Context, jid, inviter types.JID, code string, expiration int64) (*types.ProfilePictureInfo, error) {
	if !isGroupJID(jid) || !isGroupUser(inviter) || code == "" || expiration <= 0 {
		return nil, fmt.Errorf("invalid private invitation")
	}
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "w:profile:picture", Type: iqGet, To: types.ServerJID, Target: jid,
		Content: []waBinary.Node{{
			Tag: "picture", Attrs: waBinary.Attrs{"query": "url", "type": "image"},
			Content: []waBinary.Node{{Tag: "add_request", Attrs: waBinary.Attrs{"admin": inviter, "code": code, "expiration": expiration}}},
		}},
	})
	if err != nil {
		return nil, err
	}
	return parseInvitePicture(resp)
}

// GetGroupPictureFromLink requests a preview using a group invite link or code.
func (cli *Client) GetGroupPictureFromLink(ctx context.Context, jid types.JID, code string) (*types.ProfilePictureInfo, error) {
	code = stripURLPrefix(code, InviteLinkPrefix)
	if !isGroupJID(jid) || code == "" {
		return nil, fmt.Errorf("invalid group invitation")
	}
	resp, err := cli.sendGroupIQ(ctx, iqGet, jid, waBinary.Node{
		Tag: "picture", Attrs: waBinary.Attrs{"query": "url", "type": "preview", "invite": code},
	})
	if err != nil {
		return nil, err
	}
	return parseInvitePicture(resp)
}

func parseInvitePicture(resp *waBinary.Node) (*types.ProfilePictureInfo, error) {
	picture, ok := resp.GetOptionalChildByTag("picture")
	if !ok {
		return nil, &ElementMissingError{Tag: "picture", In: "group invite picture response"}
	}
	ag := picture.AttrGetter()
	info := &types.ProfilePictureInfo{ID: ag.String("id"), URL: ag.String("url"), Type: ag.String("type"), DirectPath: ag.String("direct_path")}
	if !ag.OK() || info.ID == "" || info.URL == "" || info.Type == "" || info.DirectPath == "" {
		return nil, fmt.Errorf("invalid group invitation picture")
	}
	return info, nil
}

// GetSubGroupInfo previews a subgroup without joining it. Pass types.EmptyJID
// for joinedSubGroup if no other joined subgroup is available as a hint.
func (cli *Client) GetSubGroupInfo(ctx context.Context, community, subgroup, joinedSubGroup types.JID) (*types.GroupInfo, error) {
	if !isGroupJID(community) || !isGroupJID(subgroup) || community == subgroup {
		return nil, fmt.Errorf("invalid community or subgroup JID")
	}
	attrs := waBinary.Attrs{"type": "sub_group", "jid": subgroup}
	if !joinedSubGroup.IsEmpty() {
		if !isGroupJID(joinedSubGroup) || joinedSubGroup == community {
			return nil, fmt.Errorf("invalid subgroup hint")
		}
		attrs["sub_group_jid"] = joinedSubGroup
	}
	resp, err := cli.sendGroupIQ(ctx, iqGet, community, waBinary.Node{Tag: "query_linked", Attrs: attrs})
	if err != nil {
		return nil, err
	}
	linked, ok := resp.GetOptionalChildByTag("linked_group")
	if !ok || linked.Attrs["jid"] != subgroup {
		return nil, fmt.Errorf("missing or mismatched linked group")
	}
	group, ok := linked.GetOptionalChildByTag("group")
	if !ok || group.Attrs["id"] != subgroup.User {
		return nil, fmt.Errorf("missing or mismatched subgroup metadata")
	}
	ag := group.AttrGetter()
	size := ag.Int64("size")
	if !ag.OK() || size < 1 || size > 19999 {
		return nil, fmt.Errorf("invalid subgroup size")
	}
	for _, child := range group.GetChildren() {
		if child.Tag == "participant" {
			size--
			jid, ok := child.Attrs["jid"].(types.JID)
			if size < 0 || !ok || !isGroupUser(jid) {
				return nil, fmt.Errorf("invalid subgroup participant")
			}
		}
	}
	info, err := cli.parseGroupNode(&group)
	if err != nil {
		return nil, err
	}
	info.LinkedParentJID = community
	cli.storeContactUsernamesBestEffort(ctx, groupContactUsernames(info))
	return info, nil
}
