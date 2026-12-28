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

//! What a timeline shows of the users our user ignores.

use std::{sync::Arc, time::Duration};

use matrix_sdk::{
    Client,
    cross_process_lock::CrossProcessLockConfig,
    store::StoreConfig,
    test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
};
use matrix_sdk_base::store::MemoryStore;
use matrix_sdk_test::{ALICE, BOB, JoinedRoomBuilder, async_test, event_factory::EventFactory};
use matrix_sdk_ui::timeline::{
    LatestEventValue, MsgLikeContent, RoomExt, Timeline, TimelineDetails,
};
use ruma::{
    EventId, OwnedUserId, event_id,
    events::room::{
        encrypted::EncryptedEventScheme,
        message::{RoomMessageEventContent, RoomMessageEventContentWithoutRelation},
    },
    room_id,
};
use tokio::time::sleep;

/// The messages of the timeline: the text, the number of reactions, and the
/// text of the replied-to message, if any.
async fn messages(timeline: &Timeline) -> Vec<String> {
    timeline
        .items()
        .await
        .iter()
        .filter_map(|item| {
            let event = item.as_event()?;
            let text = |content: &MsgLikeContent| match content.as_message() {
                Some(message) => message.body().to_owned(),
                None => "undecryptable".to_owned(),
            };
            let content = event.content().as_msglike()?;

            let mut description = text(content);
            if !event.reactions().is_empty() {
                description.push_str(&format!(" +{}", event.reactions().len()));
            }
            if let Some(in_reply_to) = &content.in_reply_to {
                description.push_str(&match &in_reply_to.event {
                    TimelineDetails::Ready(event) => {
                        format!(" (to: {})", text(event.content.as_msglike()?))
                    }
                    _ => " (to: ?)".to_owned(),
                });
            }
            Some(description)
        })
        .collect()
}

/// Sync a new list of ignored users.
async fn ignore(
    server: &MatrixMockServer,
    client: &Client,
    users: impl IntoIterator<Item = OwnedUserId>,
) {
    server
        .mock_sync()
        .ok_and_run(client, |sync_builder| {
            sync_builder.add_global_account_data(EventFactory::new().ignored_user_list(users));
        })
        .await;
    sleep(Duration::from_millis(200)).await;
}

#[async_test]
async fn test_messages_of_an_ignored_user_are_hidden_until_they_are_not_ignored() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;
    let room_id = room_id!("!a98sd12bjh:example.org");
    let f = EventFactory::new();

    let from_alice = event_id!("$from_alice");
    let from_bob = event_id!("$from_bob");
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("alice").sender(*ALICE).event_id(from_alice))
                .add_timeline_event(f.text_msg("bob").sender(*BOB).event_id(from_bob))
                .add_timeline_event(f.reaction(from_alice, "👎").sender(*BOB))
                .add_timeline_event(f.text_msg("reply").reply_to(from_bob).sender(*ALICE))
                .add_timeline_event(
                    f.event(ruma::events::room::encrypted::RoomEncryptedEventContent::new(
                        EncryptedEventScheme::MegolmV1AesSha2(
                            ruma::events::room::encrypted::MegolmV1AesSha2ContentInit {
                                ciphertext: "unknown".to_owned(),
                                sender_key: "unknown".to_owned(),
                                device_id: "unknown".into(),
                                session_id: "unknown".to_owned(),
                            }
                            .into(),
                        ),
                        None,
                    ))
                    .sender(*BOB),
                ),
        )
        .await;

    let everything = ["alice +1", "bob", "reply (to: bob)", "undecryptable"];
    let timeline = room.timeline().await.unwrap();
    assert_eq!(messages(&timeline).await, everything);

    ignore(&server, &client, [BOB.to_owned()]).await;
    assert_eq!(messages(&timeline).await, ["alice", "reply (to: ?)"]);

    assert!(timeline.edit_revisions(from_bob).await.unwrap().is_empty());

    // A new timeline hides them too.
    let new_timeline = room.timeline().await.unwrap();
    assert_eq!(messages(&new_timeline).await, ["alice", "reply (to: ?)"]);

    // Messages of other users still arrive, at their place.
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(f.text_msg("later").sender(*ALICE)),
        )
        .await;
    sleep(Duration::from_millis(200)).await;
    assert_eq!(messages(&timeline).await, ["alice", "reply (to: ?)", "later"]);

    ignore(&server, &client, []).await;
    assert_eq!(
        messages(&timeline).await,
        ["alice +1", "bob", "reply (to: bob)", "undecryptable", "later"]
    );
}

/// A message that isn't sent yet stays when the timeline is built again, and
/// the others are at their place before it.
#[async_test]
async fn test_unsent_messages_when_the_ignored_users_change() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;
    server.mock_room_state_encryption().plain().mount().await;
    let room_id = room_id!("!a98sd12bjh:example.org");
    let f = EventFactory::new();

    let from_bob = event_id!("$from_bob");
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("alice").sender(*ALICE))
                .add_timeline_event(f.text_msg("bob").sender(*BOB).event_id(from_bob)),
        )
        .await;
    let timeline = room.timeline().await.unwrap();

    client.send_queue().set_enabled(false).await;
    timeline
        .send_reply(
            RoomMessageEventContentWithoutRelation::text_plain("unsent reply"),
            from_bob.to_owned(),
        )
        .await
        .unwrap();
    sleep(Duration::from_millis(200)).await;
    assert_eq!(messages(&timeline).await, ["alice", "bob", "unsent reply (to: bob)"]);

    ignore(&server, &client, [BOB.to_owned()]).await;
    assert_eq!(messages(&timeline).await, ["alice", "unsent reply (to: ?)"]);

    timeline.send(RoomMessageEventContent::text_plain("unsent").into()).await.unwrap();
    sleep(Duration::from_millis(200)).await;

    ignore(&server, &client, []).await;
    server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(f.text_msg("bob").sender(*BOB).event_id(from_bob))
                .add_timeline_event(f.text_msg("later").sender(*ALICE)),
        )
        .await;
    sleep(Duration::from_millis(200)).await;

    let shown = messages(&timeline).await;
    assert_eq!(shown[..3], ["alice", "bob", "later"]);
    assert_eq!(shown.len(), 5, "{shown:?}");
}

/// Older messages that are loaded stay loaded.
#[async_test]
async fn test_a_long_timeline_stays_loaded_when_the_ignored_users_change() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;
    let f = EventFactory::new().sender(*ALICE);

    let events = (0..300).map(|i| {
        let event_id = EventId::parse(format!("${i}")).unwrap();
        f.text_msg(i.to_string()).event_id(&event_id).into_raw_sync()
    });
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id!("!a98sd12bjh:example.org")).add_timeline_bulk(events),
        )
        .await;
    let timeline = room.timeline().await.unwrap();
    let before = messages(&timeline).await;
    assert_eq!(before.len(), 300);

    ignore(&server, &client, [BOB.to_owned()]).await;
    assert_eq!(messages(&timeline).await, before);
}

/// The start of the room is still known.
#[async_test]
async fn test_the_start_of_the_timeline_stays_when_the_ignored_users_change() {
    let server = MatrixMockServer::new().await;
    let client = server.client_builder().build().await;
    let room_id = room_id!("!a98sd12bjh:example.org");
    let f = EventFactory::new().room(room_id);

    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id)
                .set_timeline_limited()
                .set_timeline_prev_batch("before")
                .add_timeline_event(f.text_msg("second").sender(*ALICE)),
        )
        .await;
    server
        .mock_room_messages()
        .ok(RoomMessagesResponseTemplate::default().events(vec![f.text_msg("first").sender(*BOB)]))
        .mock_once()
        .mount()
        .await;

    let timeline = room.timeline().await.unwrap();
    assert!(timeline.paginate_backwards(20).await.unwrap());
    let has_start = async || timeline.items().await.iter().any(|item| item.is_timeline_start());
    assert!(has_start().await);
    assert_eq!(messages(&timeline).await, ["first", "second"]);

    ignore(&server, &client, [BOB.to_owned()]).await;
    assert_eq!(messages(&timeline).await, ["second"]);
    assert!(has_start().await);

    ignore(&server, &client, []).await;
    assert_eq!(messages(&timeline).await, ["first", "second"]);
    assert!(has_start().await);
}

/// The client stops before it could compute the latest event again: the one it
/// has stored is of a user who is now ignored.
#[async_test]
async fn test_stored_latest_event_of_an_ignored_user() {
    let server = MatrixMockServer::new().await;
    let store = Arc::new(MemoryStore::new());
    let new_client = async || {
        let store = store.clone();
        server
            .client_builder()
            .on_builder(move |builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::SingleProcess).state_store(store),
                )
            })
            .build()
            .await
    };
    let room_id = room_id!("!a98sd12bjh:example.org");
    let f = EventFactory::new();

    let client = new_client().await;
    let room = server
        .sync_room(
            &client,
            JoinedRoomBuilder::new(room_id).add_timeline_event(f.text_msg("bob").sender(*BOB)),
        )
        .await;
    sleep(Duration::from_millis(200)).await;
    assert!(matches!(room.latest_event().await, LatestEventValue::Remote { .. }));

    // The task that computes it can't write the new value.
    let latest_event = client
        .latest_events()
        .await
        .unwrap()
        .listen_and_subscribe_to_room(room_id)
        .await
        .unwrap()
        .unwrap();
    let paused = latest_event.read().await;
    ignore(&server, &client, [BOB.to_owned()]).await;
    drop((room, client));
    drop(paused);

    let client = new_client().await;
    let room = client.get_room(room_id).unwrap();
    assert!(matches!(room.latest_event().await, LatestEventValue::None));
}
