# Fedi's patches

This fork is upstream [matrix-rust-sdk](https://github.com/matrix-org/matrix-rust-sdk) plus the patches below. The Fedi app is built from it.

- **Based on:** upstream commit `56bc59112` (20 October 2026).
- **To list the patches:** `git log --no-merges 56bc59112..HEAD`
- **Rule:** every new patch adds its entry to this file in the same change. When a rebase drops or replaces a patch, update its entry and the base commit above.

Each entry says why Fedi needs the patch, what it changes, and when it can be dropped. Where the commit gave no reason, the entry says that the reason was worked out later from the code. "Upstream" in "Drop when" means upstream `main` at `cfcc75424` (22 December 2026).

## Can be dropped when the base moves

| Patch | Why |
| --- | --- |
| [Latest event in stored chunks](#latest-event-in-stored-chunks) | Picked from upstream |
| [Calls whose focus has only an SFU URL](#calls-whose-focus-has-only-an-sfu-url) | Upstream supports this now |
| [Timeline updates in the wrong order](#timeline-updates-in-the-wrong-order) | Upstream fixed the same problem |
| [Slower checks while offline](#slower-checks-while-offline) | Picked from upstream |
| [Chat updates from 0.20.1](#chat-updates-from-0201) | Picked from upstream |
| [QR login tests that hang](#qr-login-tests-that-hang) | Picked from upstream |
| [Older unicode-normalization](#older-unicode-normalization) | Fedi's dependencies no longer need it |

## Dependencies

### Older unicode-normalization

`0882d9c6a`

- **Why:** upstream asks for 0.1.25 or later. `bip39` 2.1.0, which Fedi used when the patch was written, requires exactly 0.1.22, so Cargo could not resolve both. The commit gives no reason; this one was worked out later from the code.
- **Change:** accepts any 0.1 version.
- **Drop when:** now. `bip39` 2.2 lifted the limit, and Fedi uses 2.2.

### Older wasm-bindgen and rusqlite

`ca1d2c90e`

- **Why:** Fedi pins `wasm-bindgen` to the version of its CLI (0.2.114), and `js-sys`, `web-sys` and `wasm-bindgen-test` are released in lockstep with it. Fedi also uses arti, through `fedimint-connectors`, which needs `rusqlite` 0.37. Only one version of `rusqlite` can link sqlite3.
- **Change:** lowers the minimum versions of the wasm-bindgen crates, and moves `rusqlite` from 0.40 to 0.37. The `fallible_uint` and `cache` features are removed from the `rusqlite` dependency.
- **Drop when:** for wasm-bindgen, Fedi's CLI is at least the version upstream asks for. For `rusqlite`, arti uses the same version as upstream.

### Ruma fork

`458d69c6f`, then moved to newer revisions by `fae2066f5`, `517d68a5f` and `ed58ffc1f`

- **Why:** Fedi needs changes to Ruma that upstream Ruma does not have.
- **Change:** takes Ruma from [fedibtc/ruma](https://github.com/fedibtc/ruma) instead of upstream. The fork adds:
  - **Serde derives on request and response types** (`be8a8a908`). Fedi's bridge passes some Ruma responses, such as user profiles and media previews, to the app as JSON. The commit gives no reason; this one was worked out later from the code.
  - **Uploads without a copy** (`ebfcecea1`). See [Less memory for uploads](#less-memory-for-uploads).
  - **`m.room.retention`** (`9a7bbcfc3`). See [Message retention](#message-retention).
  - **LiveKit focus changes**, picked from upstream Ruma. See [Calls whose focus has only an SFU URL](#calls-whose-focus-has-only-an-sfu-url).
  - **An update of the identifier code** (`4fa0a4a69`), ported from upstream Ruma `b2cb9b43`.
- **Drop when:** the first three are in upstream Ruma or no longer needed. For the serde derives, it is enough that Fedi's bridge uses its own types.

## Media

### Less memory for uploads

`a93d54fe4`, `5411e81a4`, `24ebe578f`

- **Why:** sending an attachment held several copies of the file in memory, which adds up for large files.
- **Change:**
  - `a93d54fe4` passes the data to Ruma as `Bytes`, so that it can be shared instead of copied. It needs the Ruma fork.
  - `5411e81a4` adds `encrypt_attachment_in_place`, which overwrites the file data with the encrypted data instead of filling a second buffer. `Client::upload_encrypted_file` now takes a `Vec<u8>` instead of a reader.
  - `24ebe578f` copies the data in `send_attachment` only if it will be stored in the cache.
- **Drop when:** Ruma takes `Bytes` for uploads and upstream encrypts without a second buffer. Upstream does neither yet.

## Web build

### Errors are Send and Sync on wasm

`d56b6c850`

- **Why:** on wasm, upstream's `Error::UnknownError` and `CrossProcessLockError::TryLock` hold errors that are not `Send + Sync`. The SDK's error type then isn't either, and `?` cannot turn it into an `anyhow::Error`. Fedi does that in code it shares between the phone and web apps. The commit gives no reason; this one was worked out later from the code.
- **Change:** requires `Send + Sync` on every platform, and removes the separate wasm variants.
- **Drop when:** upstream requires `Send + Sync` on wasm too.

### Invite state of a joined room in IndexedDB

`d9d3a9105`

- **Why:** on an encrypted store, the state of an invite was not deleted when the room was joined, because the key to delete was computed for the wrong table. The store returns invite state first, so a joined room kept reporting what its invite said, for example an `m.room.create` without `origin_server_ts`.
- **Change:** deletes with the right key. It also drops all invite state and members of a room that is no longer invited or knocked, as the SQLite store does. This repairs stores that already have the problem.
- **Drop when:** upstream fixes the IndexedDB store. It still has the bug.

## Login and session

### Log in again when the session expires

`33f1f55b2`

- **Why:** upstream can only refresh an expired session with a refresh token. If there is none, or the server rejects it, the session is lost. Fedi derives the Matrix password deterministically, so it can log in again in the background.
- **Change:** adds `MatrixAuth::set_session_reauth_callback`. When the refresh is not possible, the SDK asks the callback for a login request, logs in with the same device ID, replaces the tokens and retries the request that failed. It refuses a response for another user or device.
- **Drop when:** upstream has a way to log in again without losing the device.

### Read the stored device before login

`1d8676c45`

- **Why:** the SDK stores the device keys before Fedi can save the session. If the app is stopped in between, Fedi must log in again as the same device, as a new device ID would not match the stored keys.
- **Change:** adds `Client::stored_olm_account_meta`, which returns the user and device ID in the crypto store without activating a session. A store that can't be read gives an error, not "no account".
- **Drop when:** upstream has a way to read these IDs before login.

## Encryption

### Don't share cross-signing keys on request

`199afda1f`

- **Why:** Fedi never sends its private cross-signing keys to the user's other devices. Upstream answers valid requests for them and has no setting to turn this off.
- **Change:** adds `ClientBuilder::with_cross_signing_secret_sharing`, and the same setting on `OlmMachine` and its builder. The default is on, as upstream. Fedi turns it off. Other secrets, such as the backup key, and secrets that are pushed explicitly are not affected.
- **Drop when:** upstream has such a setting.

### Store a new Olm session together with its room key

`333336f2f`

- **Why:** the session created by a first Olm message was stored before the room key in that message. If the app was killed in between, the server sent the message again, but the session could no longer decrypt it. The room key was lost, and with it every message that uses it.
- **Change:** stores new sessions, room keys and the sync position in one write. The commit message lists the related changes to the session cache and to how devices are written.
- **Drop when:** upstream fixes [issue 7653](https://github.com/matrix-org/matrix-rust-sdk/issues/7653). It is still open.

### Create only one key backup

`e413b0a91`

- **Why:** on a new account, the automatic setup and `Recovery::enable` can run at the same time, both find no backup, and create one each. The secret store can then hold the key of the backup that got replaced, and a new device can't read old messages.
- **Change:** holds a lock from the check until the backup is created.
- **Drop when:** upstream makes the check and the creation one step. It doesn't yet.

### Read the stored backup key

`621f9c77e`

- **Why:** Fedi repairs accounts that were left with two backups by the problem above. For that it compares the backup key on the device with the current backup and with the key in the secret store.
- **Change:** adds `Backups::stored_decryption_key`, which returns the key and the version of its backup.
- **Drop when:** Fedi removes the repair, or upstream has such a method.

### Send call keys to devices we don't know yet

`07dc5e8c8`

- **Why:** a widget names the devices a message is for. If nothing had queried the devices of a user yet, for example when two people start with a call, the message was not sent to them. Element Call ignores this failure, so the other side never got the media key and could not hear or see the caller.
- **Change:** queries the devices of those users once, for at most five seconds, and sends again to the devices that were unknown. Only joined members of the room are queried.
- **Drop when:** upstream queries unknown devices, or Element Call sends the key again. Upstream doesn't yet.

### Chat updates from 0.20.1

21 commits, `66cc134a0` to `f3431e9a6`

- **Why:** they are part of upstream's release 0.20.1, which is newer than our base.
- **Change:** picks the upstream commits with their tests. Each commit message names its upstream commit.
- **Drop when:** the base includes upstream release 0.20.1.

### Upload the device keys from one task at a time

`8ec1f2bc5`

- **Why:** on a new account, the automatic setup of cross-signing and the sync both upload the device keys, one of them without the signature of the user's identity. If the server handles that one last, the signature is lost and nothing uploads it again. The user's other devices then don't trust this one, and ignore the backup key it sends them.
- **Change:** holds a lock from creating the upload request until its response is handled, so the second task finds the keys uploaded. It doesn't help if a request is cancelled on the device and still reaches the server later.
- **Drop when:** upstream coordinates the two uploads. It doesn't yet.

### Keep our identity verified when a late response comes

`7d409567d`

- **Why:** while a device verifies its own identity, the handling of an older `/keys/query` response could store an unverified copy of the identity afterwards. The device then ignored the backup key that the user's other device sends to it.
- **Change:** only one task at a time writes identities, and it compares with the stored one first. With the same master key, the identity stays verified. With another one, it is a verification violation.
- **Drop when:** upstream fixes this.

### Get the backup key even if the saved cross-signing keys are old

`b56203e52`

- **Why:** `SecretStore::import_secrets` stopped when the cross-signing keys in secret storage did not match the public ones of the account. It then never got to the backup key, which was still good, and old messages could not be read.
- **Change:** it now imports both, and reports the cross-signing error afterwards. `Recovery::recover_and_fix_backup` still stops at that error, so that it does not delete a backup in that case.
- **Drop when:** upstream imports the two independently.

### Export only the cross-signing keys

`54280c5f1`

- **Why:** Fedi repairs restored accounts whose secret storage holds old cross-signing keys. `SecretStore::export_secrets` would replace the backup key there as well.
- **Change:** adds `SecretStore::export_cross_signing_keys`, which uploads only the cross-signing keys, and only if they differ from the saved ones.
- **Drop when:** Fedi removes the repair, or upstream has such a method.

## Direct messages

### Keep m.direct complete when joining an invite

`4084a1195`, `bce458ba7`

- **Why:** `m.direct` is the list of the user's direct message rooms. Joining an invite could go wrong in two ways:
  - The SDK updated an old local copy of the list, which removed a direct message room created moments before.
  - If a sync processed the join before the `/join` request returned, the new room was never added.
- **Change:** `4084a1195` makes `Room::set_is_direct` read the list from the server, under the lock that `Account::mark_as_dm` uses. `bce458ba7` checks whether the invite is direct before it sends `/join`.
- **Drop when:** upstream fixes both. It still has both.

### A room marked as direct is one at once

- **Why:** after a direct invite was accepted, `m.direct` was only updated on the server. Until a sync brought it back, the device didn't count the room as a chat with that person, and the app started a second one when the person was opened.
- **Change:** when the server has accepted a new `m.direct`, `Account::mark_as_dm` and `Room::set_is_direct` make the same change to the copy on the device, and update which rooms are direct. They change that copy and don't replace it, because a sync may have brought something newer.
- **Limit:** if `m.direct` changes twice while one sync response is on its way, that response can bring the first version, and the second change is missing on the device until the next one.
- **Drop when:** upstream does this too. It doesn't yet.

## Joining

### A request to join that can't reach the room ends soon

The commit that adds this entry

- **Why:** when someone asks to join a room that the homeserver doesn't know, and there is no other server it can ask, Synapse can answer with a 502. The SDK retries a 502 for up to 15 minutes, so the app showed a spinner for that long, although the answer can't change.
- **Change:** `Client::knock` stops after 3 tries, and returns the server's last answer. As with every request that has such a limit, a network failure is now tried again too, within the same 3 tries.
- **Drop when:** upstream limits how long a knock is retried. It doesn't yet.

## Sending

### Don't block new messages while a redaction is sent

`6619bc02d`

- **Why:** if a message is deleted while it is being sent, the SDK redacts it once it is out. It held the store lock during that request, so on a slow network new messages in the room could not be queued until the request had finished.
- **Change:** sends these redactions after releasing the lock.
- **Drop when:** upstream stops holding the lock during the request. It still does.

## Sync

### Slower checks while offline

`29b7a364b`

- **Why:** while offline, the sync service asks the homeserver for `/versions` until it answers. On wasm, a failed request is not retried with a growing delay as on other platforms, so the web app sent about 10 checks a second for as long as it was offline.
- **Change:** waits 1 second instead of 100 milliseconds after a failed check.
- **Drop when:** the base includes upstream `f5098a9f6`, from which this was picked. That base also has `ebdf4c648`, which sends the check without an access token. Synapse can let browsers cache that response, and a cached answer makes the sync service believe that it is online: it then syncs, fails and starts over without a pause. Before you move the base, make this check skip the browser's cache (`no-store`) on wasm.

### An answered invite doesn't come back

- **Why:** the server can answer a sync before it handles a join, and that answer can arrive after the join has finished. The room then went back to being an invite until the next answer. In that time, messages and calls were refused, a message already waiting to be sent got stuck, and the stored members were lost. A declined invite could come back the same way.
- **Change:** the client remembers the `bump_stamp` of an invite that it accepted or declined. It reads the stamp before it sends the request, and first waits for a sync response that is being processed: a new room is visible before its stamp and the rest of its invite are saved. Synapse sends the position of the invite's event there. An invite whose stamp isn't higher than the remembered one was already answered, and is ignored. A new invite has a higher stamp.
- **Limit:** an invite that comes without a `bump_stamp`, or to a room that this client didn't know when it joined, still counts. On a server whose stamps don't only grow, a new invite could be ignored.
- **Drop when:** upstream ignores such invites. It doesn't yet.

### The state of a joined room is requested when the server leaves it out

- **Why:** Synapse counts a room as sent once it has sent the invite. If the room is missing from the response that covers the join, for example because it is outside the list's range at that moment, the next response with the room only has what changed since the invite. The room then never gets the rest of its state, such as the power levels, the join rules and the time it was created.
- **Change:** before a response is processed, a joined room that is not `initial` and has no full `m.room.create` gets its required state, except for members, from a separate sliding sync request with its own `conn_id`. If that fails, the next response with the room tries again, which also repairs rooms that already have the problem.
- **Limit:** the sync waits for this request, for at most 10 seconds.
- **Drop when:** Synapse sends the whole state after a join in all cases. Version 1.165.0 doesn't.

### A stop right after the start ends the sync

- **Why:** the sync service asks each of its two sync loops to stop once. If they hadn't begun, nobody heard that, and `SyncService::stop()` never returned. Whoever logs out or closes the app at that moment would wait forever.
- **Change:** both loops listen as soon as their stream is made, and the supervisor only takes a stop once both listen.
- **Drop when:** upstream's `stop()` returns right after `start()`. It doesn't yet at `cfcc75424`. The test is `test_sync_service_stops_right_after_start`.

## Event cache and timeline

### Callback for stored events

`563c7fe99`

- **Why:** Fedi sends payments and stable balance transfers as chat messages, and records them in its own database when the message reaches the event cache. The commit gives no reason; this one was worked out later from the code.
- **Change:** adds `EventCache::add_event_handler`. The handler gets every event that is written to the event cache. It runs just before the write, and can get the same event more than once.
- **Drop when:** upstream has a hook that covers the same events, or Fedi no longer needs it.

### Load a room's older events in the background

`7ff398ff7`, `a5b625e8f`, and the commit that adds this line

- **Why:** Fedi's search in all chats needs the messages of the last months in the event cache. Fedi's payment code is a callback for stored events (the patch above) and acts on each message it gets, so messages that are only loaded for the search must not reach it.
- **Change:** adds `EventCache::backfill_room`, which loads older events until a condition is met, and `EventCache::stop_backfills`, which waits until none of them uses the store any more. It only writes to the store: a room that is open, as all one-to-one chats are in Fedi, gets no update, and finds the events when it is scrolled up. Only `subscribe_to_room_generic_updates` tells of them. For that, `LinkedChunk` learns that a chunk was added before the ones it has loaded. The callbacks of `add_event_handler` don't get these events, except for those that are decrypted later. `add_event_handler_with_cause` has callbacks that get all events and learn why: received, backfilled, loaded from the store by a pagination (or brought once more by a sync), or decrypted later. With it, Fedi acts on a backfilled event once a pagination gets to it, as if it came from the server then. The back-pagination queue gets a priority for it, below the others, which interrupt it.
- **Drop when:** upstream can load older events in the background and tells them apart from new ones in a callback, or Fedi's search no longer needs them.

### Latest event in stored chunks

`92ad93858` (tests), `5e97c8a34` (fix)

- **Why:** the latest event of a room was searched only in memory. Events loaded in the background are unloaded right away, so the search found nothing and loaded them again, in a loop.
- **Change:** continues the search in the stored events, until a gap or the start of the room.
- **Drop when:** the base includes upstream `8d5b7e225` and `3176d4cc7`, from which these were picked. Upstream also limits the search to a number of stored chunks (`8de215a0a`), which this fork does not have.

### Latest event that the server has deleted

The commit that adds this entry

- **Why:** a store update or a cleared cache empties the stored events of a room, but not its latest event, which is stored elsewhere. If the server has deleted the message in the meantime, the room list showed it forever, while the opened room was empty.
- **Change:** once a pagination has reached the start of the room, as the server knows it, a latest event that isn't among the room's events is erased. Before, a pagination that found nothing didn't recompute the latest event, and an event that can't be the latest one was enough to keep the old value. Only a pagination tells: without one, the server may still have the message, even if the stored events have no gap. A room that sync hasn't mentioned since the start isn't listened to: the app has to call `LatestEvents::listen_to_room` when it opens one.
- **Drop when:** upstream erases such a latest event.

### Unsent latest event after a restart

The commit that adds this entry

- **Why:** since the patch above, an unsent latest event that was restored after a restart was only replaced by an event with a later time. When the message had been sent and the clock of the device was ahead of the server's, the room list went on showing it as unsent.
- **Change:** as long as the latest event is an unsent one from before the restart, looks up the last message that the send queue still has stored. A message that was cancelled while it was being sent doesn't count, an edited one counts with its new text. If there is one, that is the latest event, unless the room has a newer one. If there is none, the latest event is computed again from the room, whatever the times are. This happens when the value is restored, after an update of the event cache, and after an update of the send queue.
- **Drop when:** upstream fills its buffer of local events from the send queue after a restart, or the patch above is dropped.

### Room list after missed updates

The commit that adds this entry

- **Why:** the latest events and the room list follow the changes through channels that hold a limited number of updates. When many rooms changed at once, updates were missed. The task that computes the latest events then stopped until the next start of the app, as if the channel had been closed. The room list kept the old place of the rooms whose updates it missed.
- **Change:** after missed updates, the task goes on. If they came from the event cache, the rooms that are listened to and have stored events get their latest event computed again; if they were about the room info, the invites do. The room list refreshes all its rooms. Missed updates of the send queue are not made up for: a room can keep showing a message as unsent, as its latest event.
- **Drop when:** upstream handles missed updates in both places.

### Latest event after a late room key

The commit that adds this entry

- **Why:** a room is listened to for its latest event once a sync mentions it. After a restart, the room key of a message can come without that. The message was then decrypted, but it didn't become the latest event, so the room list kept the room at its old place.
- **Change:** a room is listened to as soon as one of its events is decrypted late. If the event is only in the store, before the loaded events, an update is sent for it too.
- **Drop when:** upstream does the same.

### Latest event that can't be decrypted

The commit that adds this entry

- **Why:** a message that can't be decrypted (yet) was not the latest event of its room. The room list kept the room at its old place with its old message, although something new had come.
- **Change:** such an event is the latest one of its room, unless its relation, which is in the clear, says that it is an edit, a reaction or one of Fedi's silent events. Once it is decrypted, the latest event is updated, or given up if it can't be one, like the response to a poll. Summaries of threads still skip events that can't be decrypted.
- **Drop when:** upstream lets apps choose this. It skips such events on purpose.

### First pinned message after a late room key

`d01b6baab`

- **Why:** a new list of pinned events, or of a thread, dropped the store update that creates its first chunk whenever a late room key made any event of the room readable. The first message pinned after that couldn't be saved, and didn't show until the app restarted.
- **Change:** the pinned events keep their pending store updates, and a thread drops them only after replacing an event.
- **Drop when:** upstream fixes it. It hasn't yet, as of `760b18645` (26 December 2026).

### Blocking a user keeps the stored events

The commit that adds this entry

- **Why:** when the list of ignored users changed, all the stored events of all the rooms were deleted, and loaded again from the server. The events that the server has deleted since, as its retention policy does with old messages, were lost.
- **Change:** nothing is deleted. The events of ignored users stay in the store, and are hidden where they are read: the timeline, replies and thread summaries that quote them, the latest event and the unread counts. State events are never hidden. `Client::is_from_ignored_user` tells an app that reads the event cache directly which events to hide. When a user isn't ignored anymore, the events are shown again. Those that the server held back in the meantime are not requested.
- **Drop when:** upstream keeps the stored events when the list changes.

### Outdated pagination overwrites the status

`cd73ecace`

- **Why:** a sync can unload older events while a pagination is running. The pagination could then still report that the start of the room had been reached, and older messages did not load until the next time the room was unloaded.
- **Change:** a pagination sets the status only if the status is still about that pagination. Otherwise it starts again.
- **Drop when:** upstream fixes this. It still sets the status unconditionally.

### Timeline updates in the wrong order

`7721ff356`

- **Why:** a sync and a load from the store sent their timeline updates after releasing the lock on the state. The updates could arrive in the wrong order, and the timeline could show events that the cache had unloaded.
- **Change:** sends the updates while the lock is held.
- **Drop when:** the base includes upstream `a3c981c84` and `716c8f44a`, which fix the same problem.

### Sent messages wait for the server's order

The commit that adds this entry

- **Why:** the send queue added every message the server had accepted to the end of the room's events in the event cache. But a sync that was on its way could still bring older messages, or the sent ones in another order. The cache kept its own order for good, also after a restart: with several messages sent quickly on a slow network, people in a chat saw them in different orders.
- **Change:** the event cache keeps sent events in a separate stored list, `LinkedChunkId::Sent`, until a sync or a pagination brings them. The events of a room then only ever have the order of the server.
  - The timeline shows the sent events at its end, as local echoes that are already sent. They are still there after a restart.
  - A limited sync can leave a sent event in a gap. The event then leaves the list with the next sync that has new events, and a pagination brings it back at its place.
  - The send queue stores the event before it forgets the request, so that the event is always in one of the two. It also does so if the room has no events yet, and for a message that is deleted while it is being sent.
  - The latest event of a room is the last sent one until the server's version arrives, and then that version, although it has the same ID.
  - `RoomEventCache::events` and `subscribe` don't include the sent events. Use `events_with_sent_events` or `subscribe_with_sent_events`. `find_event` finds both.
- **In a rebase:** keep `insert_sent_event_from_send_queue` from adding events to the room's linked chunk, which is what upstream does since `40738ae11`. Upstream's `test_local_echo_to_send_event_has_encryption_info` and `test_toggling_reaction` expect that a sent event stops being local without a sync; ours don't.
- **Drop when:** upstream no longer adds sent events to the room's events before a sync brings them.

### Abort a send without a redaction

The commit that adds this entry

- **Why:** `SendHandle::abort` redacts an event that is being sent once it's out. For a canceled chat payment the app wants to tell the recipient instead, and needs to know how the send ended.
- **Change:** adds `SendHandle::abort_unless_being_sent`, which says whether the event was removed, is being sent, or isn't in the queue any more.
- **Drop when:** upstream can abort only what isn't being sent. It doesn't yet.

### Keep the reactions of a deleted message

The commit that adds this entry

- **Why:** some apps delete a message but leave a placeholder that people can still react to, such as Fedi's view-once photos. The timeline dropped a deleted message's reactions and ignored later ones, though the server keeps them.
- **Change:** a redacted timeline item keeps its reactions, and later ones are added or removed as usual. Undoing a local redaction keeps the reactions that changed meanwhile.
- **Drop when:** upstream does the same, or no app of ours shows reactions on deleted messages.

### Fedi's group tips and chat app updates don't count as unread

`c1091987f`, and the commit that adds this line

- **Why:** when someone tips a message in a group, Fedi sends a marker event of type `xyz.fedi.tip`, which doesn't count as unread. A device that can't decrypt the marker, for example because it joined later, sees an encrypted event, which does count. The same goes for the updates of an app in a chat, such as the moves of a game, of type `xyz.fedi.chatapp.update`.
- **Change:** events with an `xyz.fedi.tip` or `xyz.fedi.chatapp.update` relation never count as unread. The relation is not encrypted.
- **Drop when:** Fedi stops sending these events, or upstream lets an app choose which events count.

### Message retention

`fae2066f5`, `a9a6e8f7f`

- **Why:** Fedi's disappearing messages set the retention policy of a room. Synapse only enforces policies of type `m.room.retention`, while upstream Ruma sends and requests `org.matrix.msc1763.retention`. Fedi also shows a change of the policy in the timeline.
- **Change:** `fae2066f5` uses a Ruma revision that sends and requests `m.room.retention`, and still accepts the other type. `a9a6e8f7f` gives the event its own variant, `AnyOtherStateEventContentChange::RoomRetention`, so that the timeline exposes its content. It also rewraps comments in about 40 files, which can be left out in a rebase.
- **Drop when:** Ruma uses the stable type, and upstream's timeline exposes the content of the event.

### Calls whose focus has only an SFU URL

`517d68a5f`

- **Why:** Element Call can name the media server (SFU) of a call by `url` only. Ruma required two other fields, so the member could not be parsed and the room showed no active call.
- **Change:** uses a Ruma revision with the upstream fixes, and adapts the tests.
- **Drop when:** the base includes upstream `3f0c0888a`, `8949d196c` and `5a3b7b258`. Keep the test for a focus with only a `url` if upstream has none.

## CI

### Check script for changes to this fork

`baa425eed`, `a83884d34`

- **Why:** changes to this fork are checked before they are merged.
- **Change:** adds a script under `.config` that runs the unit tests of every crate under `crates/`, and the tests in `testing/matrix-sdk-integration-testing` with a local Synapse, with a pinned toolchain. It also checks that the SDK compiles for the web app. Synapse is the version that `coverage.yml` uses: with 1.164 and 1.165, ten of these tests fail.
- **Drop when:** never, as long as the fork is maintained.

### QR login tests that hang

`e975d2e37`, `730963d82`

- **Why:** in two tests of the QR code login, one side could wait forever for a message that the other never sent. In some runs the test only ended when it was killed after 3 minutes.
- **Change:** the tests cancel only after the other side is done. Only test code changes.
- **Drop when:** the base includes upstream `4b6229c65` and `07e3b4a9b`.
