//! Events that are only sent while nobody but some users can read them, see
//! [`SendQueue::restrict_readers`].

use std::{assert_matches, time::Duration};

use matrix_sdk::{
    Client, Error, Room, RoomMemberships,
    send_queue::RoomSendQueueUpdate,
    test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
};
use matrix_sdk_test::{JoinedRoomBuilder, async_test, event_factory::EventFactory};
use ruma::{
    MilliSecondsSinceUnixEpoch, RoomId, UserId, event_id,
    events::{
        AnyMessageLikeEventContent,
        room::{
            member::{MembershipState, RoomMemberEvent},
            message::RoomMessageEventContent,
        },
    },
    owned_user_id, room_id,
    serde::Raw,
    user_id,
};
use serde_json::json;
use tokio::sync::{broadcast::Receiver, mpsc};
use wiremock::{
    Mock, Request, ResponseTemplate,
    matchers::{method, path_regex},
};

/// A message which only Bob may read.
fn message_for_bob() -> AnyMessageLikeEventContent {
    RoomMessageEventContent::text_plain("for Bob").into()
}

/// The member event of `user_id`.
fn member(room_id: &RoomId, user_id: &UserId, membership: MembershipState) -> Raw<RoomMemberEvent> {
    EventFactory::new().room(room_id).member(user_id).membership(membership).into_raw()
}

/// Alice, who sends [`message_for_bob()`] only if nobody but Bob can read it,
/// and Bob. Alice is in the room, and knows of Bob there.
async fn alice_and_bob(
    server: &MatrixMockServer,
    room_id: &RoomId,
    is_encrypted: bool,
) -> (Client, Client, Room) {
    server.mock_crypto_endpoints_preset().await;
    let (alice, bob) = server.set_up_alice_and_bob_for_encryption().await;
    alice.send_queue().restrict_readers(|event_type, content| {
        (event_type == "m.room.message" && content.json().get().contains("for Bob"))
            .then(|| [owned_user_id!("@bob:example.org")].into())
    });

    let encryption = server.mock_room_state_encryption().expect_any_access_token();
    if is_encrypted {
        encryption.encrypted().mount().await;
    } else {
        encryption.plain().mount().await;
    }

    let f = EventFactory::new().room(room_id);
    let room = server
        .sync_room(
            &alice,
            JoinedRoomBuilder::new(room_id)
                .add_state_event(f.member(alice.user_id().unwrap()))
                .add_state_event(f.member(bob.user_id().unwrap())),
        )
        .await;
    (alice, bob, room)
}

/// Has the homeserver answer with these members, besides Alice.
async fn mock_members(
    server: &MatrixMockServer,
    room_id: &RoomId,
    others: &[(&UserId, MembershipState)],
) {
    let alice = (user_id!("@alice:example.org"), MembershipState::Join);
    let members = [alice]
        .iter()
        .chain(others)
        .map(|(user_id, membership)| member(room_id, user_id, membership.clone()))
        .collect();
    server.mock_get_members().ok(members).mock_once().mount().await;
}

/// Has the homeserver take room keys after `delay`. Returns the requests.
async fn mock_room_keys(
    server: &MatrixMockServer,
    delay: Duration,
) -> mpsc::UnboundedReceiver<String> {
    let (sender, receiver) = mpsc::unbounded_channel();
    Mock::given(method("PUT"))
        .and(path_regex(r"^/_matrix/client/.*/sendToDevice/m.room.encrypted/.*"))
        .respond_with(move |request: &Request| {
            let _ = sender.send(String::from_utf8(request.body.clone()).unwrap());
            ResponseTemplate::new(200).set_body_json(json!({})).set_delay(delay)
        })
        .mount(server.server())
        .await;
    receiver
}

/// The next update that isn't about a new local echo.
async fn next_result(updates: &mut Receiver<RoomSendQueueUpdate>) -> RoomSendQueueUpdate {
    loop {
        let update =
            tokio::time::timeout(Duration::from_secs(10), updates.recv()).await.unwrap().unwrap();
        if !matches!(update, RoomSendQueueUpdate::NewLocalEvent(_)) {
            return update;
        }
    }
}

#[async_test]
async fn test_sent_to_its_reader() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!a:b.c");
    let (_alice, bob, room) = alice_and_bob(&server, room_id, true).await;
    let bob = bob.user_id().unwrap();

    // An invited reader can read it too.
    mock_members(&server, room_id, &[(bob, MembershipState::Invite)]).await;
    let mut room_keys = mock_room_keys(&server, Duration::ZERO).await;
    server
        .mock_room_send()
        .expect_any_access_token()
        .for_type("m.room.encrypted".into())
        .ok(event_id!("$1"))
        .mock_once()
        .mount()
        .await;

    let queue = room.send_queue();
    let (_, mut updates) = queue.subscribe().await.unwrap();
    queue.send(message_for_bob()).await.unwrap();

    assert_matches!(next_result(&mut updates).await, RoomSendQueueUpdate::SentEvent { .. });
    assert!(room_keys.recv().await.unwrap().contains(bob.as_str()));
}

#[async_test]
async fn test_not_sent_when_someone_else_was_invited() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!a:b.c");
    let (_alice, bob, room) = alice_and_bob(&server, room_id, true).await;

    // Only the homeserver knows that Carl was invited: no sync brought it.
    mock_members(
        &server,
        room_id,
        &[
            (bob.user_id().unwrap(), MembershipState::Join),
            (user_id!("@carl:example.org"), MembershipState::Invite),
        ],
    )
    .await;
    let _room_keys = mock_room_keys(&server, Duration::ZERO).await;
    server
        .mock_room_messages()
        .expect_any_access_token()
        .ok(RoomMessagesResponseTemplate::default())
        .mock_once()
        .mount()
        .await;

    let queue = room.send_queue();
    let (_, mut updates) = queue.subscribe().await.unwrap();
    let handle = queue.send(message_for_bob()).await.unwrap();
    queue.send(RoomMessageEventContent::text_plain("for all").into()).await.unwrap();

    // Sending it would fail with an error of the homeserver, which has no
    // endpoint for that yet.
    let update = next_result(&mut updates).await;
    let RoomSendQueueUpdate::SendError { error, is_recoverable, .. } = update else {
        panic!("not an error: {update:?}");
    };
    assert_matches!(&*error, Error::SendQueueWedgeError(_));
    assert!(!is_recoverable);

    // Once it's removed, the other one is sent, although Carl can read it.
    server
        .mock_room_send()
        .expect_any_access_token()
        .for_type("m.room.encrypted".into())
        .ok(event_id!("$2"))
        .mock_once()
        .mount()
        .await;
    assert!(handle.abort().await.unwrap());
    assert_matches!(
        next_result(&mut updates).await,
        RoomSendQueueUpdate::CancelledLocalEvent { .. }
    );
    assert_matches!(next_result(&mut updates).await, RoomSendQueueUpdate::SentEvent { .. });
}

#[async_test]
async fn test_sent_already_when_the_reader_left() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!a:b.c");
    let (alice, bob, room) = alice_and_bob(&server, room_id, true).await;
    let (alice, bob) = (alice.user_id().unwrap(), bob.user_id().unwrap());

    let queue = room.send_queue();
    let (_, mut updates) = queue.subscribe().await.unwrap();
    queue.set_enabled(false);
    queue.send(message_for_bob()).await.unwrap();
    let RoomSendQueueUpdate::NewLocalEvent(echo) = updates.recv().await.unwrap() else {
        panic!("not a local echo");
    };

    // The homeserver has the message from an earlier try. Bob read it and left.
    // There is no endpoint to send it again.
    mock_members(&server, room_id, &[(bob, MembershipState::Leave)]).await;
    let _room_keys = mock_room_keys(&server, Duration::ZERO).await;
    let f = EventFactory::new().room(room_id);
    let now = MilliSecondsSinceUnixEpoch::now();
    let messages = || server.mock_room_messages().expect_any_access_token();
    messages()
        .ok(RoomMessagesResponseTemplate::default()
            .events(vec![f.text_msg("bye").sender(bob).event_id(event_id!("$2")).server_ts(now)])
            .end_token("older"))
        .mock_once()
        .mount()
        .await;
    messages()
        .match_from("older")
        .ok(RoomMessagesResponseTemplate::default().events(vec![
            f.text_msg("for Bob")
                .sender(alice)
                .event_id(event_id!("$1"))
                .server_ts(now)
                .unsigned_transaction_id(&echo.transaction_id),
        ]))
        .mock_once()
        .mount()
        .await;
    queue.set_enabled(true);

    let update = next_result(&mut updates).await;
    let RoomSendQueueUpdate::SentEvent { event_id, .. } = update else {
        panic!("not sent: {update:?}");
    };
    assert_eq!(event_id, event_id!("$1"));
    assert!(queue.subscribe().await.unwrap().0.is_empty());
}

#[async_test]
async fn test_not_sent_when_the_reader_left() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!a:b.c");
    let (_alice, bob, room) = alice_and_bob(&server, room_id, true).await;

    mock_members(&server, room_id, &[(bob.user_id().unwrap(), MembershipState::Leave)]).await;
    let _room_keys = mock_room_keys(&server, Duration::ZERO).await;

    let error = room.send(message_for_bob()).await.unwrap_err();
    assert_matches!(error, Error::SendQueueWedgeError(_));
}

#[async_test]
async fn test_not_sent_when_someone_left_with_the_key() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!a:b.c");
    let (alice, bob, room) = alice_and_bob(&server, room_id, true).await;
    let carl = server.set_up_carl_for_encryption(&alice, &bob).await;
    let carl = carl.user_id().unwrap();

    // Carl is there when the key is shared, and leaves before the request for
    // that has ended.
    mock_members(
        &server,
        room_id,
        &[(bob.user_id().unwrap(), MembershipState::Join), (carl, MembershipState::Join)],
    )
    .await;
    let mut room_keys = mock_room_keys(&server, Duration::from_secs(2)).await;
    let leave = async {
        assert!(room_keys.recv().await.unwrap().contains(carl.as_str()));
        let f = EventFactory::new().room(room_id);
        server
            .sync_room(
                &alice,
                JoinedRoomBuilder::new(room_id)
                    .add_state_event(f.member(carl).membership(MembershipState::Leave)),
            )
            .await;
    };
    let (result, ()) = tokio::join!(async { room.send(message_for_bob()).await }, leave);

    assert_eq!(room.members_no_sync(RoomMemberships::ACTIVE).await.unwrap().len(), 2);
    assert_matches!(result.unwrap_err(), Error::SendQueueWedgeError(_));
}

#[async_test]
async fn test_not_sent_unencrypted() {
    let server = MatrixMockServer::new().await;
    let room_id = room_id!("!a:b.c");
    let (_alice, bob, room) = alice_and_bob(&server, room_id, false).await;
    mock_members(&server, room_id, &[(bob.user_id().unwrap(), MembershipState::Join)]).await;

    let error = room.send(message_for_bob()).await.unwrap_err();
    assert_matches!(error, Error::SendQueueWedgeError(_));
}
