use std::time::Duration;

use matrix_sdk::{
    Client, RoomState, SlidingSync, SlidingSyncList, SlidingSyncMode, assert_let_timeout,
    send_queue::RoomSendQueueUpdate, test_utils::mocks::MatrixMockServer,
};
#[cfg(feature = "e2e-encryption")]
use matrix_sdk_common::cross_process_lock::CrossProcessLockConfig;
use matrix_sdk_test::async_test;
use ruma::{RoomId, UserId, event_id, events::room::message::RoomMessageEventContent, room_id};
use serde_json::{Value, json};
use tokio::{task::JoinHandle, time::sleep};
use wiremock::ResponseTemplate;

/// `stamp` is the position of the invite in the server's event stream.
fn invite(own_user_id: &UserId, stamp: u64) -> Value {
    json!({
        "bump_stamp": stamp,
        "invite_state": [{
            "type": "m.room.member",
            "sender": "@alice:example.org",
            "state_key": own_user_id,
            "content": { "membership": "invite" },
        }],
    })
}

fn response(pos: &str, room_id: &RoomId, room: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({ "pos": pos, "rooms": { room_id: room } }))
}

async fn new_sliding_sync(client: &Client) -> SlidingSync {
    client
        .sliding_sync("rooms")
        .unwrap()
        .add_list(
            SlidingSyncList::builder("all")
                .sync_mode(SlidingSyncMode::new_selective().add_range(0..=10)),
        )
        .build()
        .await
        .unwrap()
}

/// Sync once, with an answer that comes at once.
async fn sync(server: &MatrixMockServer, sliding_sync: &SlidingSync, answer: ResponseTemplate) {
    let _scope = server.mock_sliding_sync().respond_with(answer).mount_as_scoped().await;
    sliding_sync.sync_once().await.unwrap();
}

/// Start a sync whose answer is on its way for a while. When this returns, the
/// server has received the request.
async fn start_slow_sync(
    server: &MatrixMockServer,
    sliding_sync: &SlidingSync,
    answer: ResponseTemplate,
) -> JoinHandle<()> {
    let received = sync_requests(server).await;
    server
        .mock_sliding_sync()
        .respond_with(answer.set_delay(Duration::from_millis(500)))
        .up_to_n_times(1)
        .mount()
        .await;

    let sliding_sync = sliding_sync.clone();
    let task = tokio::spawn(async move {
        sliding_sync.sync_once().await.unwrap();
    });
    while sync_requests(server).await == received {
        sleep(Duration::from_millis(5)).await;
    }
    task
}

async fn sync_requests(server: &MatrixMockServer) -> usize {
    let requests = server.server().received_requests().await.unwrap();
    requests.iter().filter(|request| request.url.path().ends_with("/sync")).count()
}

/// A client that has synced an invite to a room.
async fn invited_client(server: &MatrixMockServer, room_id: &RoomId) -> (Client, SlidingSync) {
    let client = server.client_builder().build().await;
    let sliding_sync = new_sliding_sync(&client).await;
    let answer = response("1", room_id, invite(client.user_id().unwrap(), 10));
    sync(server, &sliding_sync, answer).await;
    assert_eq!(client.get_room(room_id).unwrap().state(), RoomState::Invited);
    (client, sliding_sync)
}

#[async_test]
async fn test_accepted_invite_stays_accepted_when_an_older_response_comes() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!room:example.org");
    let (client, sliding_sync) = invited_client(&server, room_id).await;
    let own_user_id = client.user_id().unwrap();
    let room = client.get_room(room_id).unwrap();

    let slow_sync =
        start_slow_sync(&server, &sliding_sync, response("2", room_id, invite(own_user_id, 10)))
            .await;
    server.mock_room_join(room_id).ok().mount().await;
    room.join().await.unwrap();
    assert_eq!(room.state(), RoomState::Joined);
    slow_sync.await.unwrap();
    assert_eq!(room.state(), RoomState::Joined);

    // A new invite counts, for example after a kick.
    sync(&server, &sliding_sync, response("3", room_id, invite(own_user_id, 20))).await;
    assert_eq!(room.state(), RoomState::Invited);
}

#[async_test]
async fn test_messages_are_sent_when_an_older_response_comes_after_the_join() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!room:example.org");
    let (client, sliding_sync) = invited_client(&server, room_id).await;
    let own_user_id = client.user_id().unwrap();
    let room = client.get_room(room_id).unwrap();

    let slow_sync =
        start_slow_sync(&server, &sliding_sync, response("2", room_id, invite(own_user_id, 10)))
            .await;
    server.mock_room_join(room_id).ok().mount().await;
    room.join().await.unwrap();

    // The older response comes while the first message is being sent.
    server.mock_room_state_encryption().plain().mount().await;
    server
        .mock_room_send()
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_secs(1))
                .set_body_json(json!({ "event_id": "$first" })),
        )
        .up_to_n_times(1)
        .mount()
        .await;
    server.mock_room_send().ok(event_id!("$second")).mount().await;
    let queue = room.send_queue();
    let (_, mut updates) = queue.subscribe().await.unwrap();
    queue.send(RoomMessageEventContent::text_plain("first").into()).await.unwrap();
    queue.send(RoomMessageEventContent::text_plain("second").into()).await.unwrap();
    slow_sync.await.unwrap();

    let mut sent = Vec::new();
    while sent.len() < 2 {
        assert_let_timeout!(Duration::from_secs(5), Ok(update) = updates.recv());
        match update {
            RoomSendQueueUpdate::SentEvent { event_id, .. } => sent.push(event_id),
            RoomSendQueueUpdate::SendError { error, .. } => panic!("not sent: {error}"),
            _ => {}
        }
    }
    assert_eq!(sent, [event_id!("$first"), event_id!("$second")]);
}

#[async_test]
async fn test_declined_invite_stays_declined_when_an_older_response_comes() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!room:example.org");
    let (client, sliding_sync) = invited_client(&server, room_id).await;
    let own_user_id = client.user_id().unwrap();
    let room = client.get_room(room_id).unwrap();

    let slow_sync =
        start_slow_sync(&server, &sliding_sync, response("2", room_id, invite(own_user_id, 10)))
            .await;
    server.mock_room_leave().ok(room_id).mount().await;
    server.mock_room_forget().ok().mount().await;
    room.leave().await.unwrap();
    slow_sync.await.unwrap();

    assert!(client.get_room(room_id).is_none_or(|room| room.state() == RoomState::Left));
}

#[async_test]
async fn test_new_invite_counts_when_its_sync_started_before_the_last_one_was_declined() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!room:example.org");
    let (client, sliding_sync) = invited_client(&server, room_id).await;
    let own_user_id = client.user_id().unwrap();
    let room = client.get_room(room_id).unwrap();

    let slow_sync =
        start_slow_sync(&server, &sliding_sync, response("2", room_id, invite(own_user_id, 20)))
            .await;
    server.mock_room_leave().ok(room_id).mount().await;
    server.mock_room_forget().ok().mount().await;
    room.leave().await.unwrap();
    slow_sync.await.unwrap();

    assert_eq!(client.get_room(room_id).unwrap().state(), RoomState::Invited);
}

#[async_test]
async fn test_new_invite_counts_when_it_comes_before_the_last_one_is_declined() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!room:example.org");
    let (client, sliding_sync) = invited_client(&server, room_id).await;
    let own_user_id = client.user_id().unwrap();
    let room = client.get_room(room_id).unwrap();

    // The new invite comes while the response to the leave is on its way.
    server
        .mock_room_leave()
        .respond_with(
            ResponseTemplate::new(200)
                .set_delay(Duration::from_millis(500))
                .set_body_json(json!({})),
        )
        .mount()
        .await;
    server.mock_room_forget().ok().mount().await;
    let leave = tokio::spawn(async move { room.leave().await.unwrap() });
    sleep(Duration::from_millis(200)).await;
    sync(&server, &sliding_sync, response("2", room_id, invite(own_user_id, 20))).await;
    leave.await.unwrap();

    // The server sends it again, for example when the app opens the chat.
    sync(&server, &sliding_sync, response("3", room_id, invite(own_user_id, 20))).await;
    assert_eq!(client.get_room(room_id).unwrap().state(), RoomState::Invited);
}

// Without encryption, a notification client has no session.
#[cfg(feature = "e2e-encryption")]
#[async_test]
async fn test_invite_counts_after_a_failed_join() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!room:example.org");
    let (client, _) = invited_client(&server, room_id).await;
    let own_user_id = client.user_id().unwrap();

    server
        .mock_room_join(room_id)
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({
            "errcode": "M_UNKNOWN",
            "error": "Not available",
        })))
        .mount()
        .await;
    client.get_room(room_id).unwrap().join().await.unwrap_err();

    // This client has its own room store, so it needs the invite again.
    let client =
        client.notification_client(CrossProcessLockConfig::multi_process("test")).await.unwrap();
    let sliding_sync = new_sliding_sync(&client).await;
    sync(&server, &sliding_sync, response("2", room_id, invite(own_user_id, 10))).await;
    assert_eq!(client.get_room(room_id).unwrap().state(), RoomState::Invited);
}
