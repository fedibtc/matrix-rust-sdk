//! The events our user has sent, that neither a sync nor a pagination has
//! brought yet.

use std::time::Duration;

use matrix_sdk::{
    Client, Room,
    deserialized_responses::TimelineEvent,
    event_cache::{RoomEventCache, RoomEventCacheUpdate, Subscriber},
    store::StoreConfig,
    test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
};
use matrix_sdk_base::event_cache::store::MemoryStore;
use matrix_sdk_common::cross_process_lock::CrossProcessLockConfig;
use matrix_sdk_test::{
    BOB, JoinedRoomBuilder, LeftRoomBuilder, async_test, event_factory::EventFactory,
};
use ruma::{
    EventId, OwnedEventId, RoomId, event_id, events::room::message::RoomMessageEventContent,
    room_id, user_id,
};
use tokio::time::{sleep, timeout};

fn room_id() -> &'static RoomId {
    room_id!("!omelette:fromage.fr")
}

/// An event factory for the events of our user.
fn own() -> EventFactory {
    EventFactory::new().room(room_id()).sender(user_id!("@example:localhost"))
}

/// An event factory for the events of another user.
fn other() -> EventFactory {
    EventFactory::new().room(room_id()).sender(*BOB)
}

fn ids(events: Vec<TimelineEvent>) -> Vec<OwnedEventId> {
    events.iter().map(|event| event.event_id().unwrap().to_owned()).collect()
}

/// Assert which events are in the room, and which ones are remembered because
/// our user has sent them.
async fn assert_events(cache: &RoomEventCache, room: &[&EventId], sent: &[&EventId]) {
    let (room_events, sent_events) = cache.events_with_sent_events().await.unwrap();

    assert_eq!(ids(room_events), room, "events of the room");
    assert_eq!(ids(sent_events), sent, "sent events");
}

async fn setup(server: &MatrixMockServer) -> (Client, Room) {
    let client = server.client_builder().build().await;
    let room = server.sync_joined_room(&client, room_id()).await;
    server.mock_room_state_encryption().plain().mount().await;

    (client, room)
}

async fn cache_of(client: &Client) -> RoomEventCache {
    client.event_cache().unwrap().room(room_id()).await.unwrap().0
}

/// Send a message, and wait for the server to accept it.
async fn send(server: &MatrixMockServer, room: &Room, event_id: &EventId) {
    let (_, mut updates) = room.send_queue().subscribe().await.unwrap();

    server.mock_room_send().ok(event_id).mock_once().mount().await;
    room.send_queue().send(RoomMessageEventContent::text_plain("sent").into()).await.unwrap();

    wait_until_sent(&mut updates).await;
}

async fn wait_until_sent(
    updates: &mut tokio::sync::broadcast::Receiver<matrix_sdk::send_queue::RoomSendQueueUpdate>,
) {
    timeout(Duration::from_secs(10), async {
        while !matches!(
            updates.recv().await.unwrap(),
            matrix_sdk::send_queue::RoomSendQueueUpdate::SentEvent { .. }
        ) {}
    })
    .await
    .unwrap();
}

/// Sync some events, and wait for the event cache to handle them.
async fn sync(server: &MatrixMockServer, client: &Client, builder: JoinedRoomBuilder) {
    server.sync_room(client, builder).await;
    sleep(Duration::from_millis(300)).await;
}

fn joined() -> JoinedRoomBuilder {
    JoinedRoomBuilder::new(room_id())
}

/// Get the next removed events.
async fn next_removed(subscriber: &mut Subscriber<RoomEventCacheUpdate>) -> Vec<OwnedEventId> {
    timeout(Duration::from_secs(10), async {
        loop {
            if let RoomEventCacheUpdate::RemoveSentEvents { event_ids } =
                subscriber.recv().await.unwrap()
            {
                return event_ids;
            }
        }
    })
    .await
    .unwrap()
}

#[async_test]
async fn test_sync_decides_the_order() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let cache = cache_of(&client).await;
    let (a, b, m) = (event_id!("$a"), event_id!("$b"), event_id!("$m"));

    send(&server, &room, a).await;
    send(&server, &room, b).await;
    assert_events(&cache, &[], &[a, b]).await;

    // This response was built before the server had received `$b`.
    sync(
        &server,
        &client,
        joined()
            .add_timeline_event(other().text_msg("m").event_id(m))
            .add_timeline_event(own().text_msg("sent").event_id(a)),
    )
    .await;
    assert_events(&cache, &[m, a], &[b]).await;

    // The same event once more doesn't change anything.
    sync(&server, &client, joined().add_timeline_event(own().text_msg("sent").event_id(a))).await;
    assert_events(&cache, &[m, a], &[b]).await;

    sync(&server, &client, joined().add_timeline_event(own().text_msg("sent").event_id(b))).await;
    assert_events(&cache, &[m, a, b], &[]).await;
}

#[async_test]
async fn test_sync_is_faster_than_the_reply_of_the_server() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let cache = cache_of(&client).await;
    let (a, b) = (event_id!("$a"), event_id!("$b"));

    sync(
        &server,
        &client,
        joined()
            .add_timeline_event(own().text_msg("sent").event_id(a))
            .add_timeline_event(own().text_msg("sent").event_id(b)),
    )
    .await;

    send(&server, &room, a).await;
    assert_events(&cache, &[a, b], &[]).await;
}

#[async_test]
async fn test_skipped_events_are_removed_and_paginated() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let cache = cache_of(&client).await;
    let (_, mut subscriber) = cache.subscribe().await.unwrap();
    let (a, b, m0, m1, m2) =
        (event_id!("$a"), event_id!("$b"), event_id!("$m0"), event_id!("$m1"), event_id!("$m2"));

    sync(&server, &client, joined().add_timeline_event(other().text_msg("m").event_id(m0))).await;
    send(&server, &room, a).await;
    send(&server, &room, b).await;

    // A limited sync may have been built before the events were sent.
    sync(
        &server,
        &client,
        joined()
            .set_timeline_limited()
            .set_timeline_prev_batch("gap")
            .add_timeline_event(other().text_msg("m").event_id(m1)),
    )
    .await;
    assert_events(&cache, &[m1], &[a, b]).await;

    // A sync that brings nothing new says nothing about them.
    sync(
        &server,
        &client,
        joined().add_receipt(
            other()
                .read_receipts()
                .add(
                    m1,
                    *BOB,
                    ruma::events::receipt::ReceiptType::Read,
                    ruma::events::receipt::ReceiptThread::Unthreaded,
                )
                .into_event(),
        ),
    )
    .await;
    sync(&server, &client, joined().add_timeline_event(other().text_msg("m").event_id(m1))).await;
    assert_events(&cache, &[m1], &[a, b]).await;

    // But the next one does.
    sync(
        &server,
        &client,
        joined()
            .add_timeline_event(own().text_msg("sent").event_id(b))
            .add_timeline_event(other().text_msg("m").event_id(m2)),
    )
    .await;
    assert_events(&cache, &[m1, b, m2], &[]).await;
    assert_eq!(next_removed(&mut subscriber).await, [a]);

    // The event is still known, and a pagination brings it to its place.
    assert!(cache.find_event(a).await.unwrap().is_some());

    server
        .mock_room_messages()
        .match_from("gap")
        .ok(RoomMessagesResponseTemplate::default().events(vec![
            own().text_msg("sent").event_id(a).into_raw_timeline(),
            other().text_msg("m").event_id(m0).into_raw_timeline(),
        ]))
        .mock_once()
        .mount()
        .await;
    cache.pagination().run_backwards_once(20).await.unwrap();
    assert_events(&cache, &[m0, a, m1, b, m2], &[]).await;
}

#[async_test]
async fn test_pagination_brings_a_sent_event() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let cache = cache_of(&client).await;
    let (a, m0, m1) = (event_id!("$a"), event_id!("$m0"), event_id!("$m1"));

    send(&server, &room, a).await;
    sync(
        &server,
        &client,
        joined()
            .set_timeline_limited()
            .set_timeline_prev_batch("gap")
            .add_timeline_event(other().text_msg("m").event_id(m1)),
    )
    .await;

    server
        .mock_room_messages()
        .match_from("gap")
        .ok(RoomMessagesResponseTemplate::default().events(vec![
            own().text_msg("sent").event_id(a).into_raw_timeline(),
            other().text_msg("m").event_id(m0).into_raw_timeline(),
        ]))
        .mock_once()
        .mount()
        .await;
    cache.pagination().run_backwards_once(20).await.unwrap();
    assert_events(&cache, &[m0, a, m1], &[]).await;
}

#[async_test]
async fn test_redaction_of_a_sent_event() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let cache = cache_of(&client).await;
    let (a, m, r0, r1) = (event_id!("$a"), event_id!("$m"), event_id!("$r0"), event_id!("$r1"));

    sync(&server, &client, joined().add_timeline_event(own().text_msg("m").event_id(m))).await;
    send(&server, &room, a).await;

    // Our user redacts a message that was synced.
    let (_, mut updates) = room.send_queue().subscribe().await.unwrap();
    server.mock_room_redact().ok(r0).mock_once().mount().await;
    room.send_queue().redact(m.to_owned(), Some("a \"reason\"")).await.unwrap();
    wait_until_sent(&mut updates).await;

    assert_events(&cache, &[m], &[a, r0]).await;
    let (events, sent_events) = cache.events_with_sent_events().await.unwrap();
    assert!(events[0].raw().deserialize().unwrap().is_redacted());
    assert_eq!(
        sent_events[1].raw().get_field::<serde_json::Value>("content").unwrap().unwrap()["reason"],
        "a \"reason\""
    );

    // And someone redacts the one that wasn't.
    sync(&server, &client, joined().add_timeline_event(other().redaction(a).event_id(r1))).await;

    let (events, sent_events) = cache.events_with_sent_events().await.unwrap();
    assert_eq!(ids(events), [m, r1]);
    assert!(sent_events[0].raw().deserialize().unwrap().is_redacted());
}

#[async_test]
async fn test_restart_and_forget() {
    let server = MatrixMockServer::new().await;
    server.mock_room_state_encryption().plain().mount().await;

    let store = MemoryStore::new();
    let new_client = async || {
        let store = store.clone();
        server
            .client_builder()
            .on_builder(move |builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::SingleProcess)
                        .event_cache_store(store),
                )
            })
            .build()
            .await
    };
    let (a, b, c) = (event_id!("$a"), event_id!("$b"), event_id!("$c"));

    {
        let client = new_client().await;
        let room = server.sync_joined_room(&client, room_id()).await;
        send(&server, &room, a).await;
        send(&server, &room, b).await;
    }

    let client = new_client().await;
    let room = server.sync_joined_room(&client, room_id()).await;
    let cache = cache_of(&client).await;
    assert_events(&cache, &[], &[a, b]).await;

    // The first sync that brings something after a restart decides.
    sync(&server, &client, joined().add_timeline_event(own().text_msg("sent").event_id(b))).await;
    assert_events(&cache, &[b], &[]).await;

    // They can be added again after the list was empty.
    send(&server, &room, c).await;
    assert_events(&cache, &[b], &[c]).await;

    client.event_cache().unwrap().clear_all_rooms().await.unwrap();
    assert_events(&cache, &[], &[]).await;

    // Nothing is left in the store either.
    drop((client, room, cache));
    let client = new_client().await;
    server.sync_joined_room(&client, room_id()).await;
    assert_events(&cache_of(&client).await, &[], &[]).await;
}

#[async_test]
async fn test_leaving_the_room_forgets_the_sent_events() {
    let server = MatrixMockServer::new().await;
    let (client, room) = setup(&server).await;
    let cache = cache_of(&client).await;
    let (_, mut subscriber) = cache.subscribe().await.unwrap();
    let a = event_id!("$a");

    send(&server, &room, a).await;
    assert_events(&cache, &[], &[a]).await;

    server.sync_room(&client, LeftRoomBuilder::new(room_id())).await;
    assert_eq!(next_removed(&mut subscriber).await, [a]);
    assert_events(&cache, &[], &[]).await;
}
