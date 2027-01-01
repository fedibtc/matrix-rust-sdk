// Copyright 2026 The Matrix.org Foundation C.I.C.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Tests for a sync response that is handled only in part, because the process
//! was killed or a write to the store didn't complete, or while another task
//! uses the same store.

use std::{future::Future, iter, pin::pin, time::Duration};

use assert_matches::assert_matches;
use futures_util::FutureExt;
use matrix_sdk_common::deserialized_responses::ProcessedToDeviceEvent;
use matrix_sdk_test::{async_test, ruma_response_from_json};
use ruma::{
    OwnedUserId, RoomId, SecondsSinceUnixEpoch, TransactionId, UserId,
    api::client::to_device::send_event_to_device::v3::Response as ToDeviceResponse,
    events::{AnyToDeviceEvent, dummy::ToDeviceDummyEventContent},
    room_id,
    serde::Raw,
    time::SystemTime,
    user_id,
};
use serde_json::{Value, json};

use super::{alice_device_id, alice_id, bob_device_id, to_device_requests_to_content};
use crate::{
    DecryptionSettings, Device, EncryptionSettings, LocalTrust, OlmMachine, OlmMachineBuilder,
    TrustRequirement,
    machine::{
        EncryptionSyncChanges,
        test_helpers::{
            build_session_for_pair, prepare_machine_test_helper, store_each_others_device_data,
        },
    },
    store::{
        memorystore::integration_tests::{PausePoint, PersistentMemoryStore},
        types::{Changes, DeviceChanges},
    },
    utilities::json_convert,
};

/// More than the number of writes that handling a sync response takes.
const MAX_WRITES: usize = 5;

/// Alice, who has a new Olm session with Bob that she didn't use yet, and Bob,
/// whose store survives a restart.
struct Pair {
    alice: OlmMachine,
    bob: OlmMachine,
    bob_store: PersistentMemoryStore,
}

impl Pair {
    async fn new(alice: &UserId, bob: &UserId, use_fallback_key: bool) -> Self {
        let bob_store = PersistentMemoryStore::new();
        let bob = load_machine(bob, &bob_store).await;
        let one_time_keys = prepare_machine_test_helper(&bob, use_fallback_key).await;
        let alice = OlmMachine::new(alice, alice_device_id()).await;
        store_each_others_device_data(&alice, &bob).await;
        let (alice, bob) = build_session_for_pair(alice, bob, one_time_keys).await;

        Self { alice, bob, bob_store }
    }

    /// Restart Bob: forget everything that isn't in his store.
    async fn restart_bob(&mut self) {
        self.bob = load_machine(self.bob.user_id(), &self.bob_store).await;
    }

    /// Alice shares a new room key with Bob.
    async fn share_room_key(&self, room_id: &'static RoomId) -> RoomKey {
        let requests = self
            .alice
            .share_room_key(room_id, iter::once(self.bob.user_id()), EncryptionSettings::default())
            .await
            .unwrap();
        let session =
            self.alice.inner.group_session_manager.get_outbound_group_session(room_id).unwrap();

        RoomKey {
            event: to_device_event(
                self.alice.user_id().to_owned(),
                to_device_requests_to_content(requests),
            ),
            room_id,
            session_id: session.session_id().to_owned(),
        }
    }

    /// Let Bob handle a sync response, but stop him before he completes more
    /// than the given number of writes.
    ///
    /// Returns whether he handled all of it.
    fn receive_and_stop(&self, events: &[Raw<AnyToDeviceEvent>], writes: usize) -> bool {
        self.bob_store.stop_after_writes(Some(writes));
        let completed = receive(&self.bob, events).now_or_never().is_some();
        self.bob_store.stop_after_writes(None);

        completed
    }

    async fn bob_has(&self, key: &RoomKey) -> bool {
        self.bob
            .store()
            .get_inbound_group_session(key.room_id, &key.session_id)
            .await
            .unwrap()
            .is_some()
    }
}

struct RoomKey {
    event: Raw<AnyToDeviceEvent>,
    room_id: &'static RoomId,
    session_id: String,
}

async fn load_machine(user_id: &UserId, store: &PersistentMemoryStore) -> OlmMachine {
    load_machine_with_queue(user_id, store, &[]).await
}

async fn load_machine_with_queue(
    user_id: &UserId,
    store: &PersistentMemoryStore,
    to_device_queue: &[&str],
) -> OlmMachine {
    OlmMachineBuilder::new(user_id, bob_device_id())
        .with_crypto_store(store.clone())
        .with_to_device_queue(to_device_queue.iter().map(|t| t.to_string()).collect())
        .build()
        .await
        .unwrap()
}

fn to_device_event(sender: OwnedUserId, content: impl serde::Serialize) -> Raw<AnyToDeviceEvent> {
    json_convert(&json!({ "sender": sender, "type": "m.room.encrypted", "content": content }))
        .unwrap()
}

async fn receive(
    machine: &OlmMachine,
    events: &[Raw<AnyToDeviceEvent>],
) -> Vec<ProcessedToDeviceEvent> {
    machine
        .receive_sync_changes(
            EncryptionSyncChanges {
                to_device_events: events.to_vec(),
                changed_devices: &Default::default(),
                one_time_keys_counts: &Default::default(),
                unused_fallback_keys: None,
                next_batch_token: Some("next".to_owned()),
            },
            &DecryptionSettings { sender_device_trust_requirement: TrustRequirement::Untrusted },
        )
        .await
        .unwrap()
        .0
}

fn room_one() -> &'static RoomId {
    room_id!("!one:example.org")
}

fn room_two() -> &'static RoomId {
    room_id!("!two:example.org")
}

/// Alice sends Bob two room keys, both as pre-key messages of the same new Olm
/// session. Bob is stopped before a write, and then receives them again.
async fn check_room_keys_in_new_olm_session(use_fallback_key: bool, restart: bool) {
    let mut lost = Vec::new();

    for writes in 0..MAX_WRITES {
        let mut pair = Pair::new(alice_id(), super::user_id(), use_fallback_key).await;
        let keys = [pair.share_room_key(room_one()).await, pair.share_room_key(room_two()).await];
        let events = [keys[0].event.clone(), keys[1].event.clone()];

        let completed = pair.receive_and_stop(&events, writes);
        assert!(completed || writes < MAX_WRITES - 1, "MAX_WRITES is too low");
        if restart {
            pair.restart_bob().await;
        }

        // Once the position is stored, the server doesn't send the events
        // again, so the keys must be there already.
        if pair.bob.store().next_batch_token().await.unwrap().is_none() {
            receive(&pair.bob, &events).await;
        }
        for key in &keys {
            if !pair.bob_has(key).await {
                lost.push((writes, key.room_id));
            }
        }

        // Receiving them once more must not break anything either.
        receive(&pair.bob, &events).await;
        for key in &keys {
            if !pair.bob_has(key).await {
                lost.push((writes, key.room_id));
            }
        }
    }

    assert!(lost.is_empty(), "lost room keys, by number of completed writes: {lost:?}");
}

#[async_test]
async fn test_room_keys_in_new_olm_session_survive_kill_with_one_time_key() {
    check_room_keys_in_new_olm_session(false, true).await;
}

#[async_test]
async fn test_room_keys_in_new_olm_session_survive_kill_with_fallback_key() {
    check_room_keys_in_new_olm_session(true, true).await;
}

#[async_test]
async fn test_room_keys_in_new_olm_session_survive_incomplete_write_without_restart() {
    check_room_keys_in_new_olm_session(false, false).await;
}

/// A rejected event must not cause the state of an existing Olm session to be
/// stored before the room key that the session decrypted earlier.
#[async_test]
async fn test_room_key_followed_by_rejected_event_survives_kill() {
    for writes in 0..MAX_WRITES {
        let mut pair = Pair::new(alice_id(), super::user_id(), false).await;
        receive(&pair.bob, &[pair.share_room_key(room_one()).await.event]).await;

        let key = pair.share_room_key(room_two()).await;
        // Decrypts, but is rejected because of the wrong sender.
        let mut rejected: Value = json_convert(&dummy_event(&pair.alice, &pair.bob).await).unwrap();
        rejected["sender"] = json!("@mallory:example.org");
        let events = [key.event.clone(), json_convert(&rejected).unwrap()];

        // The position of the first sync is stored already, so always send the
        // events again.
        pair.receive_and_stop(&events, writes);
        pair.restart_bob().await;
        receive(&pair.bob, &events).await;

        assert!(pair.bob_has(&key).await, "lost the room key after {writes} writes");
    }
}

/// Changing our own device while we handle a sync response must not reset the
/// state of an Olm session that both we and somebody else use.
#[async_test]
async fn test_own_device_change_during_sync_does_not_reset_olm_session() {
    let mut pair = Pair::new(alice_id(), super::user_id(), false).await;
    receive(&pair.bob, &[pair.share_room_key(room_one()).await.event]).await;

    // Bob decrypts and rejects an event, but doesn't store the session yet.
    let mut rejected: Value = json_convert(&dummy_event(&pair.alice, &pair.bob).await).unwrap();
    rejected["sender"] = json!("@mallory:example.org");
    let events = [json_convert(&rejected).unwrap()];
    let first = {
        let resume = pair.bob_store.pause_next_write(PausePoint::BeforeWrite);
        let mut receive = pin!(receive(&pair.bob, &events));
        assert!(run_until_blocked(&mut receive).await.is_none());

        // Meanwhile, his own device changes, and he sends something to Alice.
        let store = pair.bob.store();
        let own_device =
            store.get_device_data(pair.bob.user_id(), bob_device_id()).await.unwrap().unwrap();
        store
            .save_changes(Changes {
                devices: DeviceChanges { changed: vec![own_device], ..Default::default() },
                ..Default::default()
            })
            .await
            .unwrap();
        let first = dummy_event(&pair.bob, &pair.alice).await;

        resume.send(()).unwrap();
        receive.await;
        first
    };

    // If the state was reset, he uses the same message key again.
    pair.restart_bob().await;
    let second = dummy_event(&pair.bob, &pair.alice).await;

    for event in [first, second] {
        let events = receive(&pair.alice, &[event]).await;
        assert_matches!(&events[..], [ProcessedToDeviceEvent::Decrypted { .. }]);
    }
}

/// `m.dummy` can't be queued, as the machine handles it itself.
const QUEUED: &[&str] = &["org.example.custom", "m.dummy"];

/// Bob's machine is killed before a write, at every possible one. The
/// application then finds each event of its types once, in order.
#[async_test]
async fn test_queued_events_survive_kill_exactly_once() {
    for writes in 0..MAX_WRITES {
        let mut pair = Pair::new(alice_id(), super::user_id(), false).await;
        pair.bob = load_machine_with_queue(pair.bob.user_id(), &pair.bob_store, QUEUED).await;

        let custom = |nonce: u32| json!({ "nonce": nonce });
        let key = pair.share_room_key(room_one()).await;
        let events = [
            encrypted_event(&pair.alice, &pair.bob, "org.example.custom", custom(1)).await,
            key.event.clone(),
            json_convert(&json!({
                "sender": alice_id(), "type": "org.example.custom", "content": custom(2),
            }))
            .unwrap(),
            dummy_event(&pair.alice, &pair.bob).await,
            encrypted_event(&pair.alice, &pair.bob, "org.example.other", custom(0)).await,
            encrypted_event(&pair.alice, &pair.bob, "org.example.custom", custom(3)).await,
        ];

        let completed = pair.receive_and_stop(&events, writes);
        assert!(completed || writes < MAX_WRITES - 1, "MAX_WRITES is too low");
        pair.bob = load_machine_with_queue(pair.bob.user_id(), &pair.bob_store, QUEUED).await;

        // The server sends the events again only if the position wasn't stored.
        if pair.bob.store().next_batch_token().await.unwrap().is_none() {
            receive(&pair.bob, &events).await;
        }

        pair.restart_bob().await;
        let store = pair.bob.store();
        let mut received = Vec::new();
        while let Some(queued) = store.queued_to_device_events().await.unwrap().first() {
            let content: Value = queued.event.get_field("content").unwrap().unwrap();
            let sender = queued.encryption_info.as_ref().map(|info| info.sender.clone());
            received.push((content["nonce"].as_u64().unwrap(), sender));
            store.remove_oldest_queued_to_device_event().await.unwrap();
        }

        let alice = Some(alice_id().to_owned());
        assert_eq!(
            received,
            [(1, alice.clone()), (2, None), (3, alice)],
            "stopped after {writes} writes"
        );
        assert!(pair.bob_has(&key).await);
    }
}

/// The application removes an event while a sync adds one.
#[async_test]
async fn test_removing_a_queued_event_keeps_one_that_arrives() {
    let mut pair = Pair::new(alice_id(), super::user_id(), false).await;
    pair.bob = load_machine_with_queue(pair.bob.user_id(), &pair.bob_store, QUEUED).await;
    let custom = |nonce: u32| {
        json_convert(&json!({
            "sender": alice_id(), "type": "org.example.custom", "content": { "nonce": nonce },
        }))
        .unwrap()
    };
    receive(&pair.bob, &[custom(1)]).await;

    // The sync is about to write.
    let store = pair.bob.store().clone();
    let resume = pair.bob_store.pause_next_write(PausePoint::BeforeWrite);
    let events = [custom(2)];
    let mut sync = pin!(receive(&pair.bob, &events));
    assert!(run_until_blocked(&mut sync).await.is_none());

    // The removal reads and writes the queue, so it must wait.
    let mut remove = pin!(store.remove_oldest_queued_to_device_event());
    assert!(run_until_blocked(&mut remove).await.is_none());

    resume.send(()).unwrap();
    sync.await;
    remove.await.unwrap();

    let queued = store.queued_to_device_events().await.unwrap();
    let content: Value = queued[0].event.get_field("content").unwrap().unwrap();
    assert_eq!((queued.len(), &content["nonce"]), (1, &json!(2)));
}

/// Without the option, the events are only returned.
#[async_test]
async fn test_events_are_not_queued_by_default() {
    let pair = Pair::new(alice_id(), super::user_id(), false).await;
    let event = encrypted_event(&pair.alice, &pair.bob, "org.example.custom", json!({})).await;

    assert_eq!(receive(&pair.bob, &[event]).await.len(), 1);
    assert!(pair.bob.store().queued_to_device_events().await.unwrap().is_empty());
}

async fn dummy_event(sender: &OlmMachine, recipient: &OlmMachine) -> Raw<AnyToDeviceEvent> {
    encrypted_event(sender, recipient, "m.dummy", ToDeviceDummyEventContent::new()).await
}

async fn encrypted_event(
    sender: &OlmMachine,
    recipient: &OlmMachine,
    event_type: &str,
    content: impl serde::Serialize + std::fmt::Debug,
) -> Raw<AnyToDeviceEvent> {
    let device =
        sender.get_device(recipient.user_id(), recipient.device_id(), None).await.unwrap().unwrap();
    let (session, content, _) = device.encrypt(event_type, content).await.unwrap();
    sender.store().save_sessions(&[session]).await.unwrap();

    to_device_event(sender.user_id().to_owned(), content)
}

/// The cleartext sender key of an event decides whose Olm sessions we try. A
/// session from the same sync response is no exception.
#[async_test]
async fn test_new_olm_session_is_not_used_for_another_sender_key() {
    let pair = Pair::new(alice_id(), super::user_id(), false).await;
    let first = pair.share_room_key(room_one()).await;
    let second = pair.share_room_key(room_two()).await;

    let mallory = OlmMachine::new(user_id!("@mallory:example.org"), alice_device_id()).await;
    let mut spoofed: Value = json_convert(&second.event).unwrap();
    spoofed["content"]["sender_key"] = json!(mallory.identity_keys().curve25519.to_base64());

    let mut events = vec![first.event.clone()];
    for sender in [alice_id(), mallory.user_id()] {
        spoofed["sender"] = json!(sender);
        events.push(json_convert(&spoofed).unwrap());
    }
    events.push(second.event.clone());

    // If a spoofed event was decrypted using Alice's session, this would use up
    // the key of the message, and Bob couldn't decrypt the real event anymore.
    receive(&pair.bob, &events).await;

    for key in [&first, &second] {
        let session = pair
            .bob
            .store()
            .get_inbound_group_session(key.room_id, &key.session_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(session.sender_key(), pair.alice.identity_keys().curve25519);
    }
}

/// Receiving an event twice in one sync response isn't a reason to replace the
/// new Olm session that it created.
#[async_test]
async fn test_duplicate_event_does_not_unwedge_new_olm_session() {
    // The two devices belong to the same user.
    let pair = Pair::new(alice_id(), alice_id(), false).await;
    let key = pair.share_room_key(room_one()).await;

    // Bob also has an old session with Alice's device.
    let mut old_session = {
        let mut alice = pair.alice.store().load_account().await.unwrap().unwrap();
        let mut bob = pair.bob.store().load_account().await.unwrap().unwrap();
        bob.create_session_for_test_helper(&mut alice).await.0
    };
    old_session.creation_time = SecondsSinceUnixEpoch::from_system_time(
        SystemTime::now() - Duration::from_secs(2 * 60 * 60),
    )
    .unwrap();
    pair.bob.store().save_sessions(&[old_session]).await.unwrap();

    receive(&pair.bob, &[key.event.clone(), key.event.clone()]).await;

    assert!(pair.bob_has(&key).await);
    assert!(pair.bob.get_missing_sessions(iter::empty()).await.unwrap().is_none());
}

/// Poll a future until it completes or waits for something that doesn't happen.
async fn run_until_blocked<F: Future + Unpin>(future: &mut F) -> Option<F::Output> {
    for _ in 0..100 {
        if let Some(output) = (&mut *future).now_or_never() {
            return Some(output);
        }
        tokio::task::yield_now().await;
    }

    None
}

/// Storing a new Olm session also stores a copy of the sender's device. This
/// must not undo a change that somebody else makes at the same time.
async fn check_device_change_during_write<F: Future<Output = ()>>(
    change_device: impl FnOnce(OlmMachine, Device) -> F,
) -> Pair {
    let pair = Pair::new(alice_id(), super::user_id(), false).await;
    let key = pair.share_room_key(room_one()).await;
    let device = pair.bob.get_device(alice_id(), alice_device_id(), None).await.unwrap().unwrap();

    {
        let resume = pair.bob_store.pause_next_write(PausePoint::BeforeWrite);
        let events = [key.event.clone()];
        let mut receive = pin!(receive(&pair.bob, &events));
        assert!(run_until_blocked(&mut receive).await.is_none());

        let mut change = pin!(change_device(pair.bob.clone(), device));
        let changed = run_until_blocked(&mut change).await;

        resume.send(()).unwrap();
        receive.await;
        if changed.is_none() {
            change.await;
        }
    }

    assert!(pair.bob_has(&key).await);
    pair
}

#[async_test]
async fn test_new_olm_session_does_not_restore_deleted_device() {
    let pair = check_device_change_during_write(|bob, _| async move {
        let response = ruma_response_from_json(&json!({ "device_keys": { alice_id(): {} } }));
        bob.receive_keys_query_response(&TransactionId::new(), &response).await.unwrap();
    })
    .await;

    assert!(pair.bob.get_device(alice_id(), alice_device_id(), None).await.unwrap().is_none());
}

#[async_test]
async fn test_new_olm_session_does_not_reset_local_trust() {
    let pair = check_device_change_during_write(|_, device| async move {
        device.set_local_trust(LocalTrust::BlackListed).await.unwrap();
    })
    .await;

    let device = pair.bob.get_device(alice_id(), alice_device_id(), None).await.unwrap().unwrap();
    assert!(device.is_blacklisted());
}

/// Once the new Olm session is stored, we share our room keys with that device
/// again. This has to use the new session, even if we are still busy with the
/// sync response.
#[async_test]
async fn test_room_key_is_not_shared_again_using_old_olm_session() {
    let pair = Pair::new(alice_id(), super::user_id(), false).await;

    // Bob has an old session that Alice doesn't know. He shares a room key using
    // it, so Alice can't decrypt that.
    let mut old_session = {
        let mut alice = pair.alice.store().load_account().await.unwrap().unwrap();
        // Don't use one of the keys that Alice has stored already.
        alice.mark_keys_as_published();
        let mut bob = pair.bob.store().load_account().await.unwrap().unwrap();
        bob.create_session_for_test_helper(&mut alice).await.0
    };
    old_session.creation_time = SecondsSinceUnixEpoch::from_system_time(
        SystemTime::now() - Duration::from_secs(2 * 60 * 60),
    )
    .unwrap();
    pair.bob.store().save_sessions(&[old_session]).await.unwrap();

    let mut requests = share_with_alice(&pair).await;
    assert_eq!(requests.len(), 1);

    // Bob receives a new session from Alice, and shares the room key again
    // while he is busy with that.
    let resume = pair.bob_store.pause_next_write(PausePoint::AfterWrite);
    let events = [pair.share_room_key(room_two()).await.event];
    let mut receive = pin!(receive(&pair.bob, &events));
    assert!(run_until_blocked(&mut receive).await.is_none());

    let mut share = pin!(share_with_alice(&pair));
    let shared = run_until_blocked(&mut share).await;

    resume.send(()).unwrap();
    receive.await;
    requests.extend(match shared {
        Some(requests) => requests,
        None => share.await,
    });
    requests.extend(share_with_alice(&pair).await);

    for event in requests {
        receive_event(&pair.alice, event).await;
    }

    let session = pair.bob.inner.group_session_manager.get_outbound_group_session(room_one());
    assert!(
        pair.alice
            .store()
            .get_inbound_group_session(room_one(), session.unwrap().session_id())
            .await
            .unwrap()
            .is_some(),
        "Alice never got a room key that she can decrypt"
    );
}

async fn receive_event(machine: &OlmMachine, event: Raw<AnyToDeviceEvent>) {
    receive(machine, &[event]).await;
}

/// Bob shares his room key for the first room with Alice, if he thinks that she
/// needs it.
async fn share_with_alice(pair: &Pair) -> Vec<Raw<AnyToDeviceEvent>> {
    let requests = pair
        .bob
        .share_room_key(room_one(), iter::once(alice_id()), EncryptionSettings::default())
        .await
        .unwrap();
    let mut events = Vec::new();

    for request in requests {
        pair.bob.mark_request_as_sent(&request.txn_id, &ToDeviceResponse::new()).await.unwrap();
        events.push(to_device_event(
            pair.bob.user_id().to_owned(),
            to_device_requests_to_content(vec![request]),
        ));
    }

    events
}
