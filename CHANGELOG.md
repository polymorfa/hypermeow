<!--
Copyright (c) 2026 Rajeh Taher
Licensed under the MIT License. See LICENSE-MIT for details.
-->

# Changelog

All notable HyperMeow changes are documented here. HyperMeow uses commit pseudo-versions from its reviewed `main` branch.

## [Unreleased]

### Added

- Update the protobuf schema to WhatsApp Web 2.3000.1060740457. New are the group root key and membership form messages, draft sync, payment details and gifts, status templates and Pix keys, poll option dates, the event cover image origin, the companion recovery messages, the certificate profile fields and the current app state actions. Fields and names that WhatsApp removed or renamed stay available.
- `Client.ReportChat` reports a user or group to WhatsApp, with up to five messages picked by the caller. It sends the contents of those messages to WhatsApp and does not block, leave or delete anything.
- `SetStatusMuted` and `appstate.BuildStatusMute` mute the status updates of a contact. `events.StatusAudience` reports changes to who can see the status updates of the user.
- `GetAccountDisclosures` reads the policy notices of the account. `events.AccountNotice` and `events.AccountTOS` report notices that were answered on another device. Nothing is accepted automatically.
- Add `Client.GetNewChatQuota` and `events.NewChatQuotaUpdate` for the limit of new chats that WhatsApp gives some accounts, with the counts as sent (-1 is no limit) and the subscription. Add `Client.GetAccountReachoutTimelock` to read the restriction that `events.NotifyAccountReachoutTimelock` reports. Both are informational and do not affect sending.
- Report account notifications that were ignored before: `events.DefaultDisappearingTimer` when the timer for new chats changes on another device (fetched when the notification only says that it changed), `events.ContactNumberChange` when a contact changes their number, and `events.LIDChange` when a LID changes. The library does not move sessions or merge contacts for them. `Client.GetDefaultDisappearingTimer` reads the setting.
- Add `Client.GetPrivacyExceptions` and `Client.UpdatePrivacyExceptions` for the contacts excluded from the group add, last seen, about and profile picture settings ("my contacts except"). A list carries its hash, so a change made on another device in between returns `ErrPrivacyExceptionsConflict` with the current list instead of overwriting it.
- `JoinGroupWithLinkResult`, `JoinGroupWithInviteResult` and `JoinSubGroup` say whether the user joined or is waiting for approval.
- `events.GroupMembershipRequest` reports join requests that were made, cancelled or rejected. `GetGroupRequestParticipants` also returns the usernames, who made the request, how, and the community it came from.
- `events.GroupInfo` reports more changes: member add, link and history sharing modes, forwarding limits, growth locks, suspension appeals, revoked invitations, roles in linked groups and every linked or unlinked group. `types.GroupInfo` has the matching settings, and `SetGroupNoFrequentlyForwarded` changes the forwarding limit.
- `GetCommunitySubGroups`, `GetSubGroupParticipantCounts`, `GetSubGroupInfo` and `GetSubGroupSuggestions` read the groups of a community. `events.SubGroupSuggestionChange` reports suggestions that were made, withdrawn or moved to a new number.
- `LeaveCommunity` leaves a community, and `RemoveCommunityParticipants` removes members from all of its groups with a result for each member.
- `GetGroupPictureFromInvite` and `GetGroupPictureFromLink` get a group's picture before joining.
- `events.GroupsDirty` reports groups that WhatsApp says are out of date. They are fetched again the next time they are needed.
- `Client.BuildQuoteContext` builds the context of a reply, and `WrapMessage` adds the envelopes that WhatsApp Web uses for view-once media, captioned documents and group mentions.
- `BuildForward` makes a copy of a message to forward, with the right forwarding score and the timer of the destination chat. `CanForwardMessage` checks it first. `WithDisappearingSetting` sets a chat's timer on any message context.
- `Client.BuildCaptionEdit` edits the caption of an image, video or document. `ApplyMessageEdit` applies a received text or caption edit to the original message and refuses older ones.
- `Client.SendComment` sends an encrypted comment on a community announcement.
- `BuildPin` and `BuildKeepInChat` build pins (seven days unless set) and kept messages. `Client.ParsePinUpdate` and `Client.ParseKeepInChatUpdate` read received ones.
- `ValidatePollCreation` and `ValidateVoiceNote` check a text poll or an Ogg Opus voice note before it is sent. Nothing calls them automatically.
- Add `Client.ConnectGate`, which decides whether an accepted login may start serving. While it runs, the read loop and keepalives continue and other nodes wait in wire order before any handler sees them. A refusal, more than 256 waiting nodes or `Client.ConnectGateTimeout` (five minutes unless set) closes the connection without an automatic reconnect.
- Add `Client.UploadStream` and `Client.UploadEncryptedStream`, which upload media from an `UploadSource` without holding the file in memory. `UploadStream` reads the source twice, to hash and then to upload, and refuses a source that changed in between. Documents whose encrypted length is above 50 MiB go up in WhatsApp Web's chunked form: one request per byte range, then a finalize request with `final_hash`. Only the current chunk is held in memory. Other media go up in one streamed request. On js/wasm, Go's Fetch transport reads each request body into memory before sending it, so there a single request holds the whole encrypted file and only the chunked form bounds memory. Each request has a timeout and a stall watchdog. Failed requests are retried as WhatsApp Web retries them, including its move to the fallback upload host. `FormatUploadURL` and `NewUploadMediaID` build upload URLs and media IDs as WhatsApp Web does. `MediaConnHost` now carries the host's fallback marker, fallback hostname and accepted upload types.
- Add post-quantum (PQXDH) Signal for 1:1 chats, matching WhatsApp Web. `Client.GetPQSignalGates` supplies the served `pq_keys_upload`, `pq_1on1_message_enabled`, `pq_batch_upload_size` and `pq_max_keys_on_server` values; without it, nothing changes on the wire. When enabled, the client uploads signed ML-KEM-1024 prekeys and a last-resort key, replenishes them on `<pq_count>`, requests PQ bundles for 1:1 chat fanouts to LID devices, keeps PQ sessions beside classic ones (`store.WithPQSession`), marks PQ ciphertexts with `session_type="pq"` and adds `<pqkey>` to 1:1 retry receipts. Groups, sender keys, status, peer and bot messages stay classic. Incoming PQ messages decrypt whenever a matching Kyber key exists. `Client.EnsurePQPreKeys` runs the upload on demand. Shadow, remote-key and Messenger clients stay classic. SQL-backed stores upgrade to schema version 22, which adds `whatsmeow_kyber_pre_keys` and `whatsmeow_kyber_state`; custom stores opt in by implementing `store.KyberPreKeyStore`.
- Check the server's prekey digest before the third and later retry receipts, as WhatsApp Web does. `Client.ValidatePreKeyDigest` requests the digest, compares the registration ID, signed prekey, listed one-time prekeys and hash (SHA-1, or SHA-256 with the Kyber last-resort key and listed Kyber prekeys), and uploads new prekeys on a mismatch. The retry path runs it in the background, one check at a time.
- Add call-link guest registration and login with one-call in-memory Signal stores.

- Opt-in concurrent WebSocket connections through `SocketConfig.RaceURLs`, with asynchronous loser cleanup and support for native and JS/WASM builds. See [connection options](README.md#connection-options).
- `Client.DisablePostConnectPassiveIQ` to skip the post-connect passive/active IQ when the login payload already declares an active connection.
- Persist hosted (coexistence) pairing as `store.Device.IsHosted` and report it on `events.PairSuccess.IsHosted`. SQL-backed stores upgrade to schema version 20, which adds `whatsmeow_device.is_hosted` (default `false`).
- Add `types.AEAAccountType` (`not_set`, `e2ee`, `hybrid_e2ee`, `non_e2ee`) on `BusinessProfile`, `UserInfo` and `IsOnWhatsAppResponse`, read from `<aea_account_type>` in business profile and usync business results. `GetBusinessProfile` is the reliable source: `GetUserInfo` and `IsOnWhatsApp` do not request the business profile, so their field is set only when the server includes it.
- Add `VerifiedName.Serial`, `Issuer`, `PrivacyMode`, `IsAPI` and `IsBusinessApp`, typed actual-actor and host-storage values, and `MessageInfo.BizPrivacyMode` from `<biz>` on business messages.
- Add `UndecryptableMessage.IsHostedUnavailable` for `<unavailable hosted="true"/>`.

### Fixed

- Answer pings from the server, as WhatsApp Web does. The server closed the stream when a ping got no answer. A ping is also answered while `Client.ConnectGate` holds the connection.
- Fetch a user's device list again after the server refuses prekeys for one of their companions with error 406. An unlinked companion used to stay cached, so every message to that user repeated the refused request. Each companion causes at most one refresh per hour, and a refused primary device never does.
- Return an error from `Client.SetPrivacySetting` when the server refuses the change with a category error. `events.PrivacySettings` now fills `NewSettings`, handling a change no longer modifies settings that were already returned, and a notification without the new values fetches them.
- `Client.UpdateBlocklist` can block a LID whose phone number is not known. Like WhatsApp Web, it then sends the username, the display name the server gave for the LID or `unknown_identifier`. Blocks with a known phone number and unblocks are unchanged.
- Handle every action in a group notification, in order, as its own event. One action that can't be read no longer hides the others.
- Return an error when the server's answer to a group join is not a success, instead of reporting that the user joined.
- Send played receipts with a timestamp in milliseconds, and as `played-self` in channels and in private chats when read receipts are off.
- Leave out reporting tokens for messages to yourself, pins, deletions and member label changes, as WhatsApp Web does. Message secrets are still sent.
- Send round videos, locations, live locations and group invitations with the media type that WhatsApp Web uses.
- Stop reading a media upload response after 64 KiB. `Upload`, `UploadReader` and the newsletter uploads return an error for a larger response instead of decoding a body of any size.
- Keep provider response text out of displayed guest registration errors while retaining explicit diagnostics.

- Bound guest Signal identities, sessions and sender keys before retaining peer data.

- Redact malformed call-link and registration URLs from returned errors, including reflected redirect locations.

- Reject guest registration redirects and bound guest prekey uploads and retained keys.

- Preserve guest identity-reader trust and deletion fences during identity verification.

- Migrate an established hosted PN session when the peer starts sending from its hosted LID. SQL-backed migration uses literal address-prefix ranges so hosted underscores cannot select or delete another account's keys.
- Use one Signal address for a hosted device 99 when decrypting its messages, sending to it and answering its retry receipts: `<lid>:99@hosted.lid` when the account's LID is known, otherwise `<pn>:99@hosted`. Hosted sessions no longer collide with a regular device 99, and sessions stored under the PN hosted address move to the LID hosted address. `MessageInfo.Sender` still reports hosted senders on the regular servers.
- Redact shared-device and root secrets from app-state mutations in trace logs.
- Decode newsletter milestone positions from either quoted or numeric integers without losing precision.
- Preserve reported newsletter counter presence, explicit zeros and distinct view definitions. Omit malformed or ambiguous observations, including duplicate view definitions, instead of reporting fabricated zeros or truncated reaction lists.
- Copy group-cache metadata under its lock before send-permission checks, including participant and admin slices, so notifications cannot race those reads.
- Stop automatic reconnect and emit `CATRefreshError` to generic and connection-scoped observers when a 413/414 failure cannot refresh its token, including when `RefreshCAT` is unset. The missing callback returns `ErrCATRefreshUnavailable` instead of retrying unchanged credentials.
- Protect the unified-session interval check during concurrent sends.
- Apply participant-hash device-cache invalidation to LID, hosted and bot recipients in both send paths.
- Keep connection handler completion pending until an active handler exits, and process retired stream errors before automatic reconnect decisions. Manual disconnect retains its five-second wait bound.
- Keep the newest pairing secret through bursts of rotation notifications and refresh the active QR code.
- Report the destination in `SendFBMessage` responses and decrypt full bot edits using their target message ID.
- Dispatch full-sync fetch errors after releasing the app-state sync lock so callbacks can retry.
- Preserve rich-response JSON objects and type names during round trips, and return malformed known-value decoding errors.

- Sending a message wrapped in `AssociatedChildMessage` (for example the HD half of an image or video dual upload) now derives the stanza `type` and enc `mediatype` from the child, as WhatsApp Web does, so an HD image child is sent as `type="media"` with `mediatype="image"` instead of `type="text"`. Retry receipts use the same attributes.

### Changed

- `SendMessage` refuses an outgoing `buttonsMessage`, plain or inside a view-once or ephemeral wrapper, with `ErrButtonsMessageUnsupported`. WhatsApp Web drops a `buttonsMessage` that carries native flow business metadata, and the phone apps don't render one from a non-hosted sender. Send buttons as an `interactiveMessage` with native flow buttons, for example with `BuildBusinessNativeFlowButtonsMessage`. Receiving `buttonsMessage` and `buttonsResponseMessage` is unchanged.
- Interactive native flow and carousel messages always send `<native_flow name="mixed">` in their `<biz>` node. WhatsApp Web accepts `mixed` for any button set and still checks each flow from the buttons. The button name copied before was not always the flow name WhatsApp Web derives, for example `review_and_pay` is `order_details`.

- `MediaConnHost` is no longer comparable, because its new `UploadTypes` field is a slice. Code that compares hosts with `==` or uses them as map keys must compare or key them by `Hostname`.
- Sync upstream protocol definitions and runtime changes through `c88388f983b4bc43dfd0bcc2b46969fcde82d61f`, including optional group-send permission checks, bot LID sending, unified-session sends, app-state rate-limit backoff, handshake timeout reconnects, video streaming sidecars, verified business names in `GetUserInfo` and dependency updates, while retaining HyperMeow's module path, Signal fork, bounded caches, and strict stanza tag decoding. `ResolveLID` wraps `ErrRecipientNotOnWhatsApp` when the server returns no LID.
- Require Go 1.26 and select Go 1.27.2 as the preferred toolchain.
- Add `SendResponse.Chat`, `Client.PreKeysUploaded`, pairing-secret rotation events, rich-response types, and bot root-secret methods on `store.ChatSettingsStore`. SQL-backed stores upgrade to schema version 19.
- Deprecate `SetGroupDescription` in favor of `SetGroupTopic`.

- `events.Message.UnwrapRaw` opens `AssociatedChildMessage`, as WhatsApp Web opens it as a future-proof wrapper, and sets the new `IsAssociatedChild` flag. The wrapper's `MessageContextInfo` (including `messageAssociation` and its parent key) is overlaid onto the child's context field by field, wrapper fields winning, as WhatsApp Web does; `RawMessage` is left unmodified. Consumers that inspected `Message.AssociatedChildMessage` after unwrapping must check `IsAssociatedChild` or `RawMessage` instead.

- Synchronized native disconnect callback ownership during concurrent socket stop/close.

- `RemoteSignal` implementations must provide `PreparePreKeyUpload` and `AcknowledgePreKeyUpload`. Remote prekey uploads recover the full durable pending batch across restarts and count changes, acknowledge exact ordered snapshots across ID wrap, and retry lost ACK responses without generating replacement keys. Fresh retry-receipt generation remains separate. See [remote Signal stores](README.md#remote-signal-stores).

### Added

- Added connection lifecycle observers with the original `ConnectContext` for Connected, Disconnected, QR, LoggedOut and StreamReplaced. Existing generic event delivery remains unchanged; delayed lifecycle events retain their original context.

- Added remote Signal keys: `NewRemoteSignalClient` runs a linked device whose Signal private keys, sessions and message plaintext live in an external store reached through `RemoteSignal`. The client keeps its socket, receipts, retry receipts, prekey uploads and QR pairing, hands each received payload to the store, receives only delivery metadata (`events.RemoteMessage`), and transmits stanzas the store built with `SendPrebuiltStanza`. The store also handles identity changes (`ForgetIdentity`) and phone-number-to-LID session moves (`MigratePNToLID`). Pair-code pairing, local `SendMessage` and `SendFBMessage` return `ErrRemoteSignalUnsupported` for such clients, and `PreRetryCallback` receives a nil message.

### Documentation

- Added an evidence-backed comparison with upstream WhatsMeow.
- Consolidated the root white-box test suite into themed files without removing tests or changing coverage.
- Consolidated handwritten business-app features into `business.go` without changing the exported API.
- Moved committed benchmark reports and heap profiles into `benchmark/barback/testdata/results`; fresh run output remains under the ignored `benchmark/barback/results` workspace.
- Retracted every published semantic version; use `@main` for reviewed commits.
- Established `main` as the sole production source; `dev` remains experimental.

## First public release - 2026-08-10

The first HyperMeow release combines the reviewed `dev` train with upstream WhatsMeow protocol updates through protobuf revision `v1044834443`.

### Added

- Published the standalone `github.com/polymorfa/hypermeow` module while retaining the upstream `whatsmeow` package names.
- Added raw-node compatibility hooks for integrations that need protocol-level observation.
- Added business linked-account and feature-eligibility reads.
- Added business profile, cover photo, product, collection, catalog, cart, visibility, appeal, and merchant-compliance mutations.
- Added validated business message builders for product lists, orders, addresses, lists, and native Flows.
- Added native Flow response metadata handling and exact preservation of JSON number lexemes.
- Added newsletter deletion through generated MEX bindings.
- Added quick-reply app-state actions and events.
- Added atomic label replacement and configurable label/full-sync event emission.
- Added independent history-sync receipt, persistence, and media-deletion controls.
- Added phone-number consent request/share message builders.
- Added LID identity verification-code generation.
- Added username persistence and PN/username-to-LID alias resolution across contacts, groups, notifications, and group membership changes.
- Added optional batched reverse-LID lookup support with bounded query chunks and negative caching.
- Added a reproducible Barback/PostgreSQL benchmark suite for DM, group, history, media, mixed messages, client memory, saturation, phone consent, business operations, and security codes.

### Changed

- Made LIDs the primary Signal identity while retaining phone numbers and usernames as aliases when available.
- Reworked retry-message storage to allocate lazily and retain encoded payloads instead of full protobuf object graphs.
- Added bounded group, device, contact, identity, migration, retry, app-state-key, and PN-to-LID caches with durable stores remaining authoritative.
- Batched PostgreSQL session, identity, message-secret, and alias operations while retaining atomic fallbacks for generic SQL drivers.
- Avoided empty PN-to-LID database transactions and added PostgreSQL pattern indexes for migration-prefix lookups.
- Shared the default HTTP transport across clients while preserving isolation for custom proxy and HTTP-client configuration.
- Preserved the newest history-sync nonce through asynchronous persistence without blocking event delivery.

### Reliability

- Hardened malformed and odd-length binary node decoding.
- Serialized device save/delete operations and made overlapping history-sync nonce writes monotonic.
- Exposed participant-hash mismatches instead of silently accepting inconsistent group state.
- Added bounded handler queues and guarded reconnect behavior at overflow.
- Replaced unsupported Signal-store panics with returned errors.
- Added explicit error handling for receipt misuse, CBC invariant failures, missing signed prekeys, upload read failures, partial writes, and temporary-file cleanup.
- Added compatibility checks and Docker build support for archived WhatsMeow and pre-optimization Barback baselines after the module-path migration.

### Security and privacy

- Redacted business access tokens, cookies, nonces, profile fields, and linked-account payloads from binary-node logs.
- Added strict validation for business payload lengths, prices, product/section counts, mixed native-flow metadata, UTF-8, and trailing JSON.
- Added privacy-cache completeness and bounded failure behavior.
- Added atomic Signal identity insertion and deletion-generation fencing to prevent stale prekey fetches from restoring deleted identities.

### Performance evidence

- The frozen three-repeat system matrix completed 45 bounded workloads with no send failures, queue overflows, or temporary files left behind.
- Against the recorded upstream revision, HyperMeow reduced allocation in all five system scenarios, reduced group-128 send p95 by 79.3%, reduced group-128 client CPU by 58.2%, and reduced group-128 SQL calls by 97.9%.
- The isolated 2,000-client constructor benchmark measured 4,240 bytes of Go heap per HyperMeow client versus 78,929 bytes upstream, a 94.6% reduction in disconnected fixed state.
- The encrypted ping-pong test sustained 1,700 healthy pairs per second versus 900 upstream under the same bounded local environment.

See the [system comparison](benchmark/barback/testdata/results/system-comparison.md), [RAM hardening report](benchmark/barback/testdata/results/ram-hardening.md), and [saturation report](benchmark/barback/testdata/results/maxrate-ping-pong.md) for revisions, limits, caveats, and raw evidence.

### Compatibility notes

- Applications must migrate imports from `go.mau.fi/whatsmeow` to `github.com/polymorfa/hypermeow`.
- A single binary must not link both modules because they register identical generated protobuf descriptors.
- The Polymorfa Signal dependency changes exported Signal parameter types relative to upstream; other exported differences in this release are additive.
