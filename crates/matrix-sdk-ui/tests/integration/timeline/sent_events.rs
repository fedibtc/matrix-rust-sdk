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

//! What a timeline shows of the events our user has sent, that no sync has
//! brought yet, when it's created again.

use std::{sync::Arc, time::Duration};

use matrix_sdk::{
    Client, Room, SqliteEventCacheStore,
    linked_chunk::{ChunkIdentifier, LinkedChunkId, Position, Update},
    test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
};
use matrix_sdk_base::event_cache::store::EventCacheStore as _;
use matrix_sdk_test::{BOB, JoinedRoomBuilder, async_test, event_factory::EventFactory};
use matrix_sdk_ui::timeline::{EventSendState, EventTimelineItem, RoomExt, Timeline};
use ruma::{
    EventId, MilliSecondsSinceUnixEpoch, RoomId, TransactionId, device_id, event_id,
    events::{
        reaction::ReactionEventContent,
        relation::{Annotation, Replacement},
        room::message::{
            Relation, RoomMessageEventContent, RoomMessageEventContentWithoutRelation,
        },
    },
    room_id, user_id,
};
use tempfile::tempdir;
use tokio::time::sleep;

fn room_id() -> &'static RoomId {
    room_id!("!a98sd12bjh:example.org")
}

fn own() -> EventFactory {
    EventFactory::new().room(room_id()).sender(user_id!("@example:localhost"))
}

fn other() -> EventFactory {
    EventFactory::new().room(room_id()).sender(*BOB)
}

fn joined() -> JoinedRoomBuilder {
    JoinedRoomBuilder::new(room_id())
}

async fn setup(server: &MatrixMockServer) -> (Client, Room) {
    let client = server.client_builder().build().await;
    let room = server.sync_joined_room(&client, room_id()).await;
    server.mock_room_state_encryption().plain().mount().await;

    (client, room)
}

/// Wait until the timeline is in the expected state.
///
/// Return its event items.
async fn wait_for(
    timeline: &Timeline,
    expected: impl Fn(&[EventTimelineItem]) -> bool,
) -> Vec<EventTimelineItem> {
    let mut items = Vec::new();

    for _ in 0..100 {
        items = timeline
            .items()
            .await
            .iter()
            .filter_map(|item| item.as_event().cloned())
            .collect::<Vec<_>>();

        if expected(&items) {
            return items;
        }

        sleep(Duration::from_millis(100)).await;
    }

    panic!("unexpected timeline: {items:#?}");
}

fn body(item: &EventTimelineItem) -> Option<&str> {
    item.content().as_message().map(|message| message.body())
}

/// Whether the timeline has exactly these messages.
fn has(messages: &[(&str, &EventId)]) -> impl Fn(&[EventTimelineItem]) -> bool {
    move |items| {
        items.len() == messages.len()
            && items.iter().zip(messages).all(|(item, (expected_body, event_id))| {
                body(item) == Some(expected_body) && item.event_id() == Some(event_id)
            })
    }
}

fn is_sent(item: &EventTimelineItem) -> bool {
    item.is_local_echo() && matches!(item.send_state(), Some(EventSendState::Sent { .. }))
}

fn text(body: &str) -> ruma::events::AnyMessageLikeEventContent {
    RoomMessageEventContent::text_plain(body).into()
}

/// Send a message in a timeline, and wait for the server to accept it.
async fn send(server: &MatrixMockServer, timeline: &Timeline, body: &str, event_id: &EventId) {
    server.mock_room_send().ok(event_id).mock_once().mount().await;
    timeline.send(text(body)).await.unwrap();
    wait_for(timeline, |items| items.iter().any(|item| item.event_id() == Some(event_id))).await;
}

#[async_test]
async fn test_sent_messages_are_shown_after_reopening() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let (a, b, m) = (event_id!("$a"), event_id!("$b"), event_id!("$m"));

    let before = MilliSecondsSinceUnixEpoch::now();
    let timeline = room.timeline().await.unwrap();
    send(&server, &timeline, "a", a).await;
    send(&server, &timeline, "b", b).await;
    let after = MilliSecondsSinceUnixEpoch::now();
    drop(timeline);
    sleep(Duration::from_millis(50)).await;

    let timeline = room.timeline().await.unwrap();
    let items = wait_for(&timeline, has(&[("a", a), ("b", b)])).await;
    assert!(items.iter().all(is_sent));
    // They have the time at which they were sent.
    assert!(items.iter().all(|item| before <= item.timestamp() && item.timestamp() <= after));

    // The sync decides the order, and replaces the local echo.
    server
        .sync_room(
            &client,
            joined()
                .add_timeline_event(other().text_msg("m").event_id(m))
                .add_timeline_event(own().text_msg("a").event_id(a)),
        )
        .await;
    let items = wait_for(&timeline, has(&[("m", m), ("a", a), ("b", b)])).await;
    assert!(items[1].is_remote_event());
    assert!(is_sent(&items[2]));

    server.sync_room(&client, joined().add_timeline_event(own().text_msg("b").event_id(b))).await;
    wait_for(&timeline, |items| {
        has(&[("m", m), ("a", a), ("b", b)])(items) && items[2].is_remote_event()
    })
    .await;
}

#[async_test]
async fn test_sent_aggregations_are_shown_after_restarting() {
    let dir = tempdir().unwrap();
    let server = MatrixMockServer::new().await;
    server.mock_room_state_encryption().plain().mount().await;
    let new_client =
        || server.client_builder().on_builder(|builder| builder.sqlite_store(dir.path(), None));
    let (a, b, c, m) = (event_id!("$a"), event_id!("$b"), event_id!("$c"), event_id!("$m"));
    let (edit, reaction, redaction) =
        (event_id!("$edit"), event_id!("$reaction"), event_id!("$redaction"));

    {
        let client = new_client().build().await;
        let room = server.sync_joined_room(&client, room_id()).await;
        let timeline = room.timeline().await.unwrap();

        server
            .sync_room(&client, joined().add_timeline_event(other().text_msg("m").event_id(m)))
            .await;
        wait_for(&timeline, has(&[("m", m)])).await;

        for (body, event_id) in [("a", a), ("b", b), ("c", c)] {
            send(&server, &timeline, body, event_id).await;
        }

        let item = |event_id: &'static EventId| {
            let timeline = &timeline;
            async move { timeline.item_by_event_id(event_id).await.unwrap() }
        };

        // Edit a sent message.
        server.mock_room_send().ok(edit).mock_once().mount().await;
        timeline
            .edit(
                &item(a).await.identifier(),
                matrix_sdk::room::edit::EditedContent::RoomMessage(
                    RoomMessageEventContentWithoutRelation::text_plain("a, edited"),
                ),
            )
            .await
            .unwrap();
        wait_for(&timeline, |items| body(&items[1]) == Some("a, edited")).await;

        // React to a synced message.
        server.mock_room_send().ok(reaction).mock_once().mount().await;
        timeline.toggle_reaction(&item(m).await.identifier(), "+1").await.unwrap();

        // Redact a sent message.
        server.mock_room_redact().ok(redaction).mock_once().mount().await;
        timeline.redact(&item(c).await.identifier(), None).await.unwrap();

        let (cache, _drop_handles) = client.event_cache().unwrap().room(room_id()).await.unwrap();
        for _ in 0..100 {
            if cache.events_with_sent_events().await.unwrap().1.len() == 6 {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(cache.events_with_sent_events().await.unwrap().1.len(), 6);
        // Let the send queue forget the last request.
        sleep(Duration::from_millis(300)).await;
    }

    let client = new_client().build().await;
    let room = server.sync_joined_room(&client, room_id()).await;
    let timeline = room.timeline().await.unwrap();

    let expected = |items: &[EventTimelineItem]| {
        items.len() == 4
            && has(&[("m", m), ("a, edited", a), ("b", b)])(&items[..3])
            && items[0].reactions().get("+1").is_some_and(|senders| senders.len() == 1)
            && items[3].event_id() == Some(c)
            && items[3].content().is_redacted()
    };
    let items = wait_for(&timeline, expected).await;
    assert!(items[1..].iter().all(is_sent));

    // Nothing changes once a sync brings them all.
    server
        .sync_room(
            &client,
            joined()
                .add_timeline_event(own().text_msg("a").event_id(a))
                .add_timeline_event(own().text_msg("b").event_id(b))
                .add_timeline_event(own().text_msg("c").event_id(c))
                .add_timeline_event(
                    own()
                        .text_msg("* a, edited")
                        .edit(a, RoomMessageEventContentWithoutRelation::text_plain("a, edited"))
                        .event_id(edit),
                )
                .add_timeline_event(own().reaction(m, "+1").event_id(reaction))
                .add_timeline_event(own().redaction(c).event_id(redaction)),
        )
        .await;
    wait_for(&timeline, |items| expected(items) && items.iter().all(|item| item.is_remote_event()))
        .await;

    let (cache, _drop_handles) = client.event_cache().unwrap().room(room_id()).await.unwrap();
    assert!(cache.events_with_sent_events().await.unwrap().1.is_empty());
}

#[async_test]
async fn test_reactions_to_a_reopened_sent_message() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let a = event_id!("$a");

    send(&server, &room.timeline().await.unwrap(), "a", a).await;
    let timeline = room.timeline().await.unwrap();
    let items = wait_for(&timeline, has(&[("a", a)])).await;
    let id = items[0].identifier();

    // Someone reacts, which a sync brings before our message.
    server
        .sync_room(
            &client,
            joined().add_timeline_event(other().reaction(a, "+1").event_id(event_id!("$r0"))),
        )
        .await;
    wait_for(&timeline, |items| items[0].reactions().get("+1").is_some()).await;

    // Our user reacts, and changes their mind.
    server.mock_room_send().ok(event_id!("$r1")).mock_once().mount().await;
    assert!(timeline.toggle_reaction(&id, "-1").await.unwrap());
    wait_for(&timeline, |items| {
        items[0].reactions().get("-1").is_some_and(|senders| {
            senders
                .values()
                .all(|info| matches!(info.send_state, Some(EventSendState::Sent { .. })))
        })
    })
    .await;

    server.mock_room_redact().ok(event_id!("$r2")).mock_once().mount().await;
    assert!(!timeline.toggle_reaction(&id, "-1").await.unwrap());
    let items = wait_for(&timeline, |items| items[0].reactions().get("-1").is_none()).await;
    assert!(is_sent(&items[0]));

    // And someone redacts the message.
    server
        .sync_room(
            &client,
            joined().add_timeline_event(other().redaction(a).event_id(event_id!("$r3"))),
        )
        .await;
    wait_for(&timeline, |items| items.len() == 1 && items[0].content().is_redacted()).await;
}

#[async_test]
async fn test_skipped_sent_messages_come_back_with_a_pagination() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let (a, m0, m1, m2) = (event_id!("$a"), event_id!("$m0"), event_id!("$m1"), event_id!("$m2"));
    let edit = event_id!("$edit");

    server.sync_room(&client, joined().add_timeline_event(own().text_msg("m0").event_id(m0))).await;
    let timeline = Arc::new(room.timeline().await.unwrap());
    wait_for(&timeline, has(&[("m0", m0)])).await;
    send(&server, &timeline, "a", a).await;

    server.mock_room_send().ok(edit).mock_once().mount().await;
    timeline
        .edit(
            &timeline.item_by_event_id(m0).await.unwrap().identifier(),
            matrix_sdk::room::edit::EditedContent::RoomMessage(
                RoomMessageEventContentWithoutRelation::text_plain("edited"),
            ),
        )
        .await
        .unwrap();
    wait_for(&timeline, |items| {
        body(&items[0]) == Some("edited")
            && matches!(items[0].edit_send_state(), Some(EventSendState::Sent { .. }))
    })
    .await;

    // The first limited sync keeps the message, the next one removes it.
    server
        .sync_room(
            &client,
            joined()
                .set_timeline_limited()
                .set_timeline_prev_batch("gap")
                .add_timeline_event(other().text_msg("m1").event_id(m1)),
        )
        .await;
    wait_for(&timeline, has(&[("m1", m1), ("a", a)])).await;

    server
        .sync_room(&client, joined().add_timeline_event(other().text_msg("m2").event_id(m2)))
        .await;
    wait_for(&timeline, has(&[("m1", m1), ("m2", m2)])).await;

    server
        .mock_room_messages()
        .match_from("gap")
        .ok(RoomMessagesResponseTemplate::default().events(vec![
            own()
                .text_msg("* edited")
                .edit(m0, RoomMessageEventContentWithoutRelation::text_plain("edited"))
                .event_id(edit)
                .into_raw_timeline(),
            own().text_msg("a").event_id(a).into_raw_timeline(),
            own().text_msg("m0").event_id(m0).into_raw_timeline(),
        ]))
        .mock_once()
        .mount()
        .await;
    timeline.paginate_backwards(20).await.unwrap();
    wait_for(&timeline, has(&[("edited", m0), ("a", a), ("m1", m1), ("m2", m2)])).await;
}

#[async_test]
async fn test_message_is_shown_once_if_it_is_sent_while_opening() {
    let server = MatrixMockServer::new().await;
    let (_client, room) = setup(&server).await;

    // Whatever the timing is, there is one item for each message, and it ends
    // up as sent.
    for i in 0..20 {
        let event_id = EventId::parse(format!("$e{i}")).unwrap();
        server.mock_room_send().ok(&event_id).mock_once().mount().await;
        let transaction_id =
            room.send_queue().send(text("a")).await.unwrap().transaction_id().to_owned();
        sleep(Duration::from_millis(i)).await;

        let timeline = room.timeline().await.unwrap();
        let is_message = |item: &&EventTimelineItem| {
            item.transaction_id() == Some::<&TransactionId>(&transaction_id)
        };
        wait_for(&timeline, |items| {
            items.len() == i as usize + 1
                && items.iter().filter(is_message).count() == 1
                && items.iter().all(is_sent)
        })
        .await;
    }
}

#[async_test]
async fn test_events_are_in_the_send_queue_and_already_sent() {
    let dir = tempdir().unwrap();
    let server = MatrixMockServer::new().await;
    server.mock_room_state_encryption().plain().mount().await;
    let new_client =
        || server.client_builder().on_builder(|builder| builder.sqlite_store(dir.path(), None));
    let (a, m0, m1, m2) = (event_id!("$a"), event_id!("$m0"), event_id!("$m1"), event_id!("$m2"));
    let (edit, reaction, redaction) =
        (event_id!("$edit"), event_id!("$reaction"), event_id!("$redaction"));
    let edited = || RoomMessageEventContentWithoutRelation::text_plain("edited");

    let transaction_ids = {
        let client = new_client().build().await;
        let room = server.sync_joined_room(&client, room_id()).await;
        server
            .sync_room(
                &client,
                joined()
                    .add_timeline_event(own().text_msg("m0").event_id(m0))
                    .add_timeline_event(own().text_msg("m1").event_id(m1))
                    .add_timeline_event(own().text_msg("m2").event_id(m2)),
            )
            .await;
        wait_for(&room.timeline().await.unwrap(), |items| items.len() == 3).await;

        client.send_queue().set_enabled(false).await;
        let queue = room.send_queue();

        let mut edit_content = RoomMessageEventContent::text_plain("* edited");
        edit_content.relates_to =
            Some(Relation::Replacement(Replacement::new(m0.to_owned(), edited())));

        [
            queue.send(text("a")).await.unwrap().transaction_id().to_owned(),
            queue.send(edit_content.into()).await.unwrap().transaction_id().to_owned(),
            queue
                .send(
                    ReactionEventContent::new(Annotation::new(m1.to_owned(), "+1".to_owned()))
                        .into(),
                )
                .await
                .unwrap()
                .transaction_id()
                .to_owned(),
            queue.redact(m2.to_owned(), None).await.unwrap().transaction_id().to_owned(),
        ]
    };

    // The client stopped right after the event cache has stored the sent
    // events, before the send queue has forgotten the requests.
    let events = [
        own().text_msg("a").event_id(a).into_event(),
        own().text_msg("* edited").edit(m0, edited()).event_id(edit).into_event(),
        own().reaction(m1, "+1").event_id(reaction).into_event(),
        own().redaction(m2).event_id(redaction).into_event(),
    ];
    let events = events
        .into_iter()
        .zip(&transaction_ids)
        .map(|(event, transaction_id)| {
            let mut json = event.raw().deserialize_as_unchecked::<serde_json::Value>().unwrap();
            json["unsigned"] = serde_json::json!({ "transaction_id": transaction_id });
            matrix_sdk::deserialized_responses::TimelineEvent::from_plaintext(
                ruma::serde::Raw::new(&json).unwrap().cast_unchecked(),
            )
        })
        .collect();
    {
        let store = SqliteEventCacheStore::open(dir.path(), None).await.unwrap();
        store
            .handle_linked_chunk_updates(
                LinkedChunkId::Sent(room_id()),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: events,
                    },
                ],
            )
            .await
            .unwrap();
    }

    let client = new_client().build().await;
    client.send_queue().set_enabled(false).await;
    let room = server.sync_joined_room(&client, room_id()).await;
    let timeline = room.timeline().await.unwrap();

    let expected = |items: &[EventTimelineItem]| {
        let sent =
            |state: Option<&EventSendState>| matches!(state, Some(EventSendState::Sent { .. }));

        items.len() == 4
            && body(&items[0]) == Some("edited")
            && sent(items[0].edit_send_state())
            && items[1].reactions().get("+1").is_some_and(|senders| {
                senders.len() == 1 && senders.values().all(|info| sent(info.send_state.as_ref()))
            })
            && items[2].content().is_redacted()
            && sent(items[2].redaction_send_state())
            && items[3].event_id() == Some(a)
            && is_sent(&items[3])
    };
    wait_for(&timeline, expected).await;

    // The send queue sends them again, and gets the same event IDs.
    for event_id in [a, edit, reaction] {
        server.mock_room_send().ok(event_id).mock_once().mount().await;
    }
    server.mock_room_redact().ok(redaction).mock_once().mount().await;
    let (_, mut updates) = room.send_queue().subscribe().await.unwrap();
    client.send_queue().set_enabled(true).await;

    for event_id in [a, edit, reaction, redaction] {
        let update = tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let matrix_sdk::send_queue::RoomSendQueueUpdate::SentEvent { event_id, .. } =
                    updates.recv().await.unwrap()
                {
                    return event_id;
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(update, event_id);
    }
    sleep(Duration::from_millis(300)).await;
    wait_for(&timeline, expected).await;
}

#[async_test]
async fn test_sent_message_in_an_encrypted_room() {
    let server = MatrixMockServer::new().await;
    server.mock_crypto_endpoints_preset().await;

    let user_id = user_id!("@alice:localhost");
    let client = server
        .client_builder_for_crypto_end_to_end(user_id, device_id!("ALICEDEVICE"))
        .build()
        .await;
    let f = EventFactory::new().room(room_id()).sender(user_id);
    let room = server.sync_room(&client, joined().add_state_event(f.room_encryption())).await;
    server.mock_get_members().ok(vec![f.member(user_id).into_raw()]).mount().await;

    let a = event_id!("$a");
    let (event_receiver, mock) = server.mock_room_send().ok_with_capture(a, user_id);
    mock.mock_once().mount().await;
    let timeline = room.timeline().await.unwrap();
    timeline.send(text("a")).await.unwrap();
    wait_for(&timeline, has(&[("a", a)])).await;
    drop(timeline);

    // The sent message can still be read.
    let timeline = room.timeline().await.unwrap();
    let items = wait_for(&timeline, has(&[("a", a)])).await;
    assert!(is_sent(&items[0]));

    // Then a sync brings the encrypted event.
    let event = event_receiver.await.unwrap();
    server.sync_room(&client, joined().add_timeline_event(event)).await;
    let items =
        wait_for(&timeline, |items| has(&[("a", a)])(items) && items[0].is_remote_event()).await;
    assert!(items[0].encryption_info().is_some());
}
