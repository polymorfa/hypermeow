<!--
Copyright (c) 2026 Rajeh Taher
Licensed under the MIT License. See LICENSE-MIT for details.
-->

# Changelog

All notable HyperMeow changes are documented here. HyperMeow uses commit pseudo-versions from its reviewed `main` branch.

## [Unreleased]

### Added

- Add chat themes, the colors and wallpaper everyone in a group or private chat sees. `Client.SetChatTheme` and `Client.ClearChatTheme` change them, `Client.BuildChatTheme` only builds the message, and `Client.UploadChatWallpaper` uploads a custom picture. `events.ChatTheme` reports a change by anyone in the chat, and `Client.ParseChatTheme` reads one from a stored message. Theme messages are now sent as `media` with `mediatype="chat_theme"`, which phones require. `MediaChatWallpaperImage` is a new media type.
- Add `Client.BuildQuizCreation` for channel quizzes and `GetPollCreation`, which reads a poll or quiz from any version of the poll field. Channel polls and quizzes are now sent with the `polltype` and `contenttype` metadata of WhatsApp's channel schema, and poll versions 2, 3, 5 and 6 are sent as polls instead of text.
- Decrypt options that people add to a poll, which used the wrong key, and add `BuildPollAddOption` and `DecryptPollAddOption`.
- Send the flow name with responses to native flow buttons in individual chats, as WhatsApp Web does.
- Add typed app-state builders and events for chat lock (`appstate.BuildLockChat`, `appstate.BuildChatLockSettings`, `events.LockChat`, `events.ChatLockSettings`), requiring an explicit lock state and redacting chat-lock secret code hashes from trace logs.
- Add typed app-state builder and event for favorite chats (`appstate.BuildFavorites`, `events.Favorites`).
- Add typed app-state builders and event for chat notes (`appstate.GenerateNoteID`, `appstate.BuildNoteEdit`, `appstate.BuildNoteDelete`, `events.NoteEdit`).
- Add typed app-state builder and event for thread pinning (`appstate.BuildThreadPin`, `events.ThreadPin`).
- Add typed app-state builders and events for label reordering and label sublists (`appstate.BuildLabelReordering`, `appstate.BuildLabelSublist`, `appstate.BuildLabelSublistRemove`, `events.LabelReordering`, `events.LabelSublist`), including `MutationInfo.Operation` support for `REMOVE` mutations and `EmitLabelEventsOnFullSync` selection.
- Add typed app-state builder and event for call logs (`appstate.BuildCallLog`, `events.CallLog`), supporting both `SET` and `REMOVE` decode.
- Add scheduled messages. `SendRequestExtra.ScheduledAt` sends a text, image or video message that recipients see at that time, in a direct chat or a group. `Client.UnscheduleMessage` cancels it with the returned `SendResponse.RevealKeyID`. `SendRequestExtra.RevealKeyID` sets that ID, so it can be stored before sending. A chat at its limit returns `ErrScheduledMessageLimitReached`.
- Add `Client.DeleteCommunity` to deactivate a parent community group via `delete_parent`.
- Add `Client.CreateSubGroupSuggestion`, `Client.SuggestExistingSubGroups`, and `Client.UpdateSubGroupSuggestions` to create, approve, reject, and cancel community subgroup suggestions.
- Add `Client.BatchGetGroupInfo` to fetch full, truncated, or per-group error metadata for multiple groups in a single `w:g2` query.
- Add `Client.RevokeGroupRequestCode` to revoke pending group invite v4 add-request codes for one or more participants.
- Add `Client.CancelGroupMembershipRequests` to cancel pending group membership approval requests.
- Add `Client.GetGroupProfilePictures` to query parent community and subgroup profile pictures in batches with optional membership hint, size, URL/blob mode, and per-picture partial status codes.
- Add `Client.TransferCommunityOwnership` via generated MEX binding (`TransferCommunityOwnership`) and `events.CommunityOwnerUpdate` for inbound `NotificationCommunityOwnerUpdate` MEX notifications.
- Add group reports to admins: `Client.SetGroupAllowAdminReports`, `Client.ReportGroupMessageToAdmins` and `Client.GetGroupAdminReports`, with `AllowAdminReports` on `types.GroupInfo` and `events.GroupInfo` and `events.GroupInfo.AdminReportReceived`.
- Report members who change their phone number in a group as `events.GroupInfo.Modify`, and update the cached member and admin lists.
- Add group member tags: `Client.SetGroupMemberTag`, `Client.ClearGroupMemberTag` and `events.GroupMemberTag`.
- Add `appstate.BuildGroupHistoryToggle` and `events.GroupHistoryToggle` for the per-group history sharing setting.
- Report the details WhatsApp sends when it accepts or refuses a login on `events.Connected`, `events.LoggedOut`, `events.TemporaryBan` and `events.ConnectFailure`, such as the message and link shown for a ban.
- Add `GetProfilePictureParams.Type`, which can also fetch a `cover` picture.
- Add `events.AppStateDeleteAllData` for server notifications that ask to delete all synced data.
- Add events for the synced locale, time format, link preview and `settings_sync` settings, and builders to change the last two.
- Add `Client.RecentMessageBufferSize` to change how many sent messages are kept in memory for retry receipts.
- Add `BuildAlbumMessage` and `BuildAlbumChildMessage` to send photos and videos as an album.
- Add `BuildMusicMessage` to send music messages, and send them with the `music` media type.
- Support advanced chat privacy: `SetGroupLimitSharing`, `BuildLimitSharingMessage` for individual chats, `GroupInfo.LimitSharingEnabled` and `events.GroupLimitSharing`.
- Support calendar events: `BuildEventCreation`, `BuildEventEdit`, `BuildEventCancel` and `BuildEventResponse`, and `DecryptEventEdit` and `DecryptEventResponse` for incoming ones.
- Add events for shared event notifications (such as `events.EventInvite`, `events.EventUpdate` and `events.EventRSVP`) and for scheduled messages (`events.ScheduledMessagePost` and `events.ScheduledMessageReveal`).
- Support channel statuses: publish, revoke, fetch, react to and mark them as viewed.
- Add `GetTextStatusList` and events for changed text statuses. `SetStatusMessage` now returns an error when the server refuses the update.
- Add newsletter tools: `UpdateNewsletter`, admin invites, profiles and ownership, followers, pinned messages, insights and blocking users.
- Add events for newsletter admin, state, metadata and setting changes.
- Create, follow, unfollow and mute newsletters with the current WhatsApp Web queries.

- Browse and search the channel directory, and find similar channels.
- Support channel questions and their responses, list poll voters and reaction senders, and label AI content and paid partnerships.
- Fetch channel enforcements and reports, and appeal them.
- Add `events.CallNack` for `<ack class="call">` stanzas that carry an error and that no request is waiting for, with `types.CallNackCode` constants for the codes WhatsApp Web knows, such as 412 for a linked group call membership mismatch.
- Add `events.CallTransfer` for incoming `<call><transfer/></call>` signalling stanzas.
- Add `BasicCallMeta.IsCallEnded`, `TerminateReason` and `TerminateTransactionID`, read from call stanzas about a call that has already ended, such as an offer that arrives after the caller hung up.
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

- Set `decrypt-fail="hide"` on the same messages as WhatsApp Web, including on group messages and retries. Revokes and poll updates without a vote no longer carry it.
- Send status reactions only to the devices of the person who posted the status and your own other devices, as WhatsApp Web does. They were encrypted for the whole status audience. A reaction without a valid participant in its key is now an error.
- Send `<meta view_once="true"/>` with view-once images, videos and audio, as WhatsApp Web does. Retries to your own devices keep the message and media type.
- Include the content of view-once, document-with-caption, edited and other nested messages in reporting tokens. Malformed message data no longer causes a panic there.
- Send `media_id` with business cover photo uploads, as WhatsApp Web does.
- Send link previews as `url` media when `MatchedText` is set, as WhatsApp Web does. `Title` was checked before, so a preview without a title went out as plain text.
- Return `UploadResponse.StreamingSidecar` for audio uploads as well as video.
- Stop asking the phone to resend messages that WhatsApp Web never asks for: hosted, view-once, bot and peer messages, messages the sender dropped (`events.UnavailableTypeSenderDrop`), messages that hide decryption failures, and messages older than 14 days.
- Emit `events.LoggedOut` and delete the session on stream error 516 and on any `<conflict>` type except `replaced`, as WhatsApp Web does. Before, only code 401 with `device_removed` did.
- Keep the stored app state sync key when a key share has the same ID, as WhatsApp Web does, and skip shares without key data.
- Ignore `refresh_code` notifications during phone number pairing. They were handled as the end of the pairing and logged an error.
- Ask the server for batches of offline messages after connecting, as WhatsApp Web does in pull mode. Requests wait for room in the handler queue and stop when the server reports the end of the offline messages.
- Upload 812 prekeys whenever the server reports a low count, as WhatsApp Web does, instead of 50 when fewer than five are left. `WantedPreKeyCount` is now 812. The upload waits for offline messages to arrive and runs once at a time.
- Give new devices a registration ID between 1 and 16380, as WhatsApp Web does. It could be any 32-bit number, including 0.
- `Client.NewsletterSendReaction` waits for the server and returns `ErrServerReturnedError` when the reaction is rejected.
- Stop resending a message once a device has asked for it five times, as WhatsApp Web does. The retry receipt is still acknowledged.
- Start a new session when a device keeps asking for a resend and the session has not changed since the second retry, as WhatsApp Web does. Before, that could take an hour.
- Include the reason for the failed decryption in retry receipts, with the same codes as WhatsApp Web.
- Send status read receipts with `class="status"`, and as `read-self` for your own statuses, as WhatsApp Web does.
- Request missing app state keys again when the first request could not be sent, instead of waiting 24 hours.
- Start a session with your own phone when there is none yet, so that requests to it, for example for app state keys, no longer fail.
- Decrypt edits, reactions, poll votes and event responses that were encrypted for the other address (phone number or LID) of a sender.
- Request missing keys for single app state mutations too, not only for the patch they are in.
- Guard `sqlstore` schema upgrades v19 through v22 against already-present columns and tables on PostgreSQL and SQLite, so upgrading databases that already contain `whatsmeow_chat_settings.wasa_root_secret_id` (or later v20–v22 schema additions) succeeds with the same final schema.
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

- Update the default WhatsApp Web version to 2.3000.1057172481.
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
