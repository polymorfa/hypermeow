// Copyright (c) 2021 Tulir Asokan
//
// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at http://mozilla.org/MPL/2.0/.

package whatsmeow

import (
	"context"
	"fmt"
	"time"

	waBinary "github.com/polymorfa/hypermeow/binary"
	"github.com/polymorfa/hypermeow/types"
	waLog "github.com/polymorfa/hypermeow/util/log"
)

//type MediaConnIP struct {
//	IP4 net.IP
//	IP6 net.IP
//}

// MediaConnHost represents a single media host from the media_conn response.
type MediaConnHost struct {
	Hostname string
	//IPs      []MediaConnIP

	// Fallback is true when the server marks the host with type="fallback".
	Fallback bool
	// FallbackHostname is the host's own fallback from its fallback_hostname attribute.
	FallbackHostname string
	// UploadTypes lists the MMS types the host accepts for upload. Empty means every type.
	UploadTypes []string
}

// SupportsUpload reports whether the host accepts uploads of the given MMS type, such as "document".
func (host MediaConnHost) SupportsUpload(mmsType string) bool {
	if len(host.UploadTypes) == 0 {
		return true
	}
	for _, uploadType := range host.UploadTypes {
		if uploadType == mmsType {
			return true
		}
	}
	return false
}

// MediaConn contains a list of WhatsApp servers from which attachments can be downloaded from.
type MediaConn struct {
	Auth       string
	AuthTTL    int
	TTL        int
	MaxBuckets int
	FetchedAt  time.Time
	Hosts      []MediaConnHost
}

// Expiry returns the time when the MediaConn expires.
func (mc *MediaConn) Expiry() time.Time {
	return mc.FetchedAt.Add(time.Duration(mc.TTL) * time.Second)
}

func (cli *Client) refreshMediaConn(ctx context.Context, force bool) (*MediaConn, error) {
	if cli == nil {
		return nil, ErrClientIsNil
	}
	now := time.Now()
	if !force {
		cli.mediaConnLock.RLock()
		cached := cli.mediaConnCache
		if cached != nil && now.Before(cached.Expiry()) {
			cli.mediaConnLock.RUnlock()
			return cached, nil
		}
		cli.mediaConnLock.RUnlock()
	}
	cli.mediaConnLock.Lock()
	defer cli.mediaConnLock.Unlock()
	now = time.Now()
	if cli.mediaConnCache == nil || force || !now.Before(cli.mediaConnCache.Expiry()) {
		var err error
		cli.mediaConnCache, err = cli.queryMediaConn(ctx)
		if err != nil {
			return nil, err
		}
	}
	return cli.mediaConnCache, nil
}

func (cli *Client) queryMediaConn(ctx context.Context) (*MediaConn, error) {
	resp, err := cli.sendIQ(ctx, infoQuery{
		Namespace: "w:m",
		Type:      "set",
		To:        types.ServerJID,
		Content:   []waBinary.Node{{Tag: "media_conn"}},
	})
	if err != nil {
		return nil, fmt.Errorf("failed to query media connections: %w", err)
	} else if len(resp.GetChildren()) == 0 || resp.GetChildren()[0].Tag != "media_conn" {
		return nil, fmt.Errorf("failed to query media connections: unexpected child tag")
	}
	return parseMediaConn(resp.GetChildren()[0], cli.Log)
}

// parseMediaConn reads the media_conn element. Host types, fallback hostnames and
// upload rules follow WAMediaConnParser.js:15-48 and WAWebQueryMediaConnsJob.js:33-50
// in whatsapp-1057172481: a host without an upload list accepts every type.
func parseMediaConn(respMC waBinary.Node, log waLog.Logger) (*MediaConn, error) {
	var mc MediaConn
	ag := respMC.AttrGetter()
	mc.FetchedAt = time.Now()
	mc.Auth = ag.String("auth")
	mc.TTL = ag.Int("ttl")
	mc.AuthTTL = ag.Int("auth_ttl")
	mc.MaxBuckets = ag.Int("max_buckets")
	if !ag.OK() {
		return nil, fmt.Errorf("failed to parse media connections: %+v", ag.Errors)
	}
	for _, child := range respMC.GetChildren() {
		if child.Tag != "host" {
			log.Warnf("Unexpected child in media_conn element: %s", &child)
			continue
		}
		cag := child.AttrGetter()
		host := MediaConnHost{
			Hostname:         cag.String("hostname"),
			Fallback:         cag.OptionalString("type") == "fallback",
			FallbackHostname: cag.OptionalString("fallback_hostname"),
		}
		if !cag.OK() {
			return nil, fmt.Errorf("failed to parse media connection host: %+v", cag.Errors)
		}
		if upload, ok := child.GetOptionalChildByTag("upload"); ok {
			for _, uploadType := range upload.GetChildren() {
				host.UploadTypes = append(host.UploadTypes, uploadType.Tag)
			}
		}
		mc.Hosts = append(mc.Hosts, host)
	}
	return &mc, nil
}
