use assert_matches::assert_matches;
use matrix_sdk::{
    cross_process_lock::CrossProcessLockConfig,
    latest_events::LatestEventValue,
    linked_chunk::{ChunkIdentifier, LinkedChunkId, Position, Update},
    store::StoreConfig,
    test_utils::mocks::MatrixMockServer,
};
use matrix_sdk_base::event_cache::store::{EventCacheStore, MemoryStore};
use matrix_sdk_test::{async_test, event_factory::EventFactory};
use ruma::{event_id, owned_room_id, user_id};
use tokio::task::yield_now;

#[async_test]
async fn test_latest_event_is_recomputed_when_a_user_is_ignored() {
    let room_id = owned_room_id!("!r0");
    let alice = user_id!("@alice:local");
    let bob = user_id!("@bob:local");
    let event_alice = event_id!("$ev0");
    let event_bob = event_id!("$ev1");
    let event_factory = EventFactory::new().room(&room_id);

    // Fill the event cache with one event.
    let event_cache_store = MemoryStore::new();
    event_cache_store
        .handle_linked_chunk_updates(
            LinkedChunkId::Room(&room_id),
            vec![
                Update::NewItemsChunk { previous: None, new: ChunkIdentifier::new(0), next: None },
                Update::PushItems {
                    at: Position::new(ChunkIdentifier::new(0), 0),
                    items: vec![
                        event_factory.text_msg("A").sender(alice).event_id(event_alice).into(),
                        event_factory.text_msg("B").sender(bob).event_id(event_bob).into(),
                    ],
                },
            ],
        )
        .await
        .unwrap();

    let server = MatrixMockServer::new().await;
    let client = server
        .client_builder()
        .on_builder(move |builder| {
            builder.store_config(
                StoreConfig::new(CrossProcessLockConfig::MultiProcess {
                    holder_name: "foo".to_owned(),
                })
                .event_cache_store(event_cache_store),
            )
        })
        .build()
        .await;

    // Create the room.
    let _room = server.sync_joined_room(&client, &room_id).await;

    // Listen to the latest event to get updates.
    let mut latest_event_stream = client
        .latest_events()
        .await
        .unwrap()
        .listen_and_subscribe_to_room(&room_id)
        .await
        .unwrap()
        .unwrap();

    // In some configurations, this makes the test non-flaky.
    yield_now().await;

    // The latest event is the one from Bob.
    assert_matches!(
        latest_event_stream.next_now().await,
        LatestEventValue::Remote(event) => {
            assert_eq!(event.event_id(), Some(event_bob));
        }
    );

    // Let's ignore Bob now.
    server
        .mock_sync()
        .ok_and_run(&client, |sync_builder| {
            sync_builder.add_global_account_data(event_factory.ignored_user_list([bob.to_owned()]));
        })
        .await;

    // In some configurations, this makes the test non-flaky.
    yield_now().await;

    // The latest event is now the one from Alice: the one from Bob is skipped.
    assert_matches!(
        latest_event_stream.next().await,
        Some(LatestEventValue::Remote(event)) => {
            assert_eq!(event.event_id(), Some(event_alice));
        }
    );
}

#[cfg(feature = "sqlite")]
mod restored_unsent {
    use std::time::Duration;

    use matrix_sdk::{
        Client,
        send_queue::{LocalEchoContent, RoomSendQueueUpdate},
    };
    use matrix_sdk_test::JoinedRoomBuilder;
    use ruma::{
        MilliSecondsSinceUnixEpoch, RoomId,
        events::{
            AnyMessageLikeEventContent, reaction::ReactionEventContent, relation::Annotation,
            room::message::RoomMessageEventContent,
        },
        owned_event_id, uint,
    };
    use tempfile::{TempDir, tempdir};
    use tokio::time::{sleep, timeout};

    use super::*;

    async fn open(server: &MatrixMockServer, dir: &TempDir) -> Client {
        server
            .client_builder()
            .on_builder(|builder| builder.sqlite_store(dir.path(), None))
            .build()
            .await
    }

    /// Queue events, close the app before they're sent, and open it again.
    async fn restart_with_unsent_events(
        server: &MatrixMockServer,
        dir: &TempDir,
        room_id: &RoomId,
        events: Vec<AnyMessageLikeEventContent>,
    ) -> Client {
        server.mock_room_state_encryption().plain().mount().await;

        let client = open(server, dir).await;
        let room = server.sync_joined_room(&client, room_id).await;
        client.latest_events().await.unwrap().listen_to_room(room_id).await.unwrap();
        client.send_queue().set_enabled(false).await;
        for event in events {
            room.send_queue().send(event).await.unwrap();
            // Each one is created at another time.
            sleep(Duration::from_millis(5)).await;
        }
        timeout(Duration::from_secs(5), async {
            while !matches!(room.latest_event(), LatestEventValue::LocalIsSending(_)) {
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        drop((room, client));

        let client = open(server, dir).await;
        assert_matches!(
            client.get_room(room_id).unwrap().latest_event(),
            LatestEventValue::LocalIsSending(_)
        );
        client
    }

    fn text(body: &str) -> AnyMessageLikeEventContent {
        RoomMessageEventContent::text_plain(body).into()
    }

    /// The body of the latest event that is still to be sent.
    fn unsent_body(value: &LatestEventValue) -> Option<String> {
        match value {
            LatestEventValue::LocalIsSending(event)
            | LatestEventValue::LocalCannotBeSent(event) => {
                event.content.raw().0.get_field("body").unwrap()
            }
            _ => None,
        }
    }

    /// The event is sent, whether the latest event of the room is listened to
    /// by then or only since the sync that brings the event. The clock of the
    /// device is ahead of the server's.
    #[async_test]
    async fn test_is_replaced_once_sent() {
        let room_id = owned_room_id!("!r0");
        let event_id = event_id!("$sent");

        for listens_before_sync in [true, false] {
            let dir = tempdir().unwrap();
            let server = MatrixMockServer::new().await;
            let client =
                restart_with_unsent_events(&server, &dir, &room_id, vec![text("hello")]).await;
            let latest_events = client.latest_events().await.unwrap();
            let room = client.get_room(&room_id).unwrap();

            let (_, mut updates) = room.send_queue().subscribe().await.unwrap();
            server.mock_room_send().ok(event_id).mock_once().mount().await;
            client.send_queue().set_enabled(true).await;
            timeout(Duration::from_secs(5), async {
                while !matches!(updates.recv().await, Ok(RoomSendQueueUpdate::SentEvent { .. })) {}
            })
            .await
            .unwrap();

            if listens_before_sync {
                let mut latest_event =
                    latest_events.listen_and_subscribe_to_room(&room_id).await.unwrap().unwrap();
                timeout(Duration::from_secs(5), async {
                    let mut value = latest_event.next_now().await;
                    while !matches!(&value, LatestEventValue::LocalHasBeenSent { .. }) {
                        value = latest_event.next().await.unwrap();
                    }
                })
                .await
                .unwrap();
            }
            server
                .sync_room(
                    &client,
                    JoinedRoomBuilder::new(&room_id).add_timeline_event(
                        EventFactory::new()
                            .room(&room_id)
                            .sender(client.user_id().unwrap())
                            .text_msg("hello")
                            .event_id(event_id)
                            .server_ts(MilliSecondsSinceUnixEpoch(uint!(1))),
                    ),
                )
                .await;

            let mut latest_event =
                latest_events.listen_and_subscribe_to_room(&room_id).await.unwrap().unwrap();
            timeout(Duration::from_secs(5), async {
                let mut value = latest_event.next_now().await;
                while !matches!(&value, LatestEventValue::Remote(_)) {
                    value = latest_event.next().await.unwrap();
                }
            })
            .await
            .unwrap_or_else(|_| panic!("still unsent, listens_before_sync: {listens_before_sync}"));
        }
    }

    /// The event is cancelled, and the room has no other event.
    #[async_test]
    async fn test_is_erased_once_cancelled() {
        let room_id = owned_room_id!("!r0");
        let dir = tempdir().unwrap();
        let server = MatrixMockServer::new().await;
        let client = restart_with_unsent_events(&server, &dir, &room_id, vec![text("hello")]).await;
        client.send_queue().set_enabled(false).await;

        let mut latest_event = client
            .latest_events()
            .await
            .unwrap()
            .listen_and_subscribe_to_room(&room_id)
            .await
            .unwrap()
            .unwrap();
        // It stays while it's queued.
        sleep(Duration::from_millis(300)).await;
        assert_matches!(latest_event.next_now().await, LatestEventValue::LocalIsSending(_));

        let room = client.get_room(&room_id).unwrap();
        let (echoes, _) = room.send_queue().subscribe().await.unwrap();
        assert_matches!(&echoes[0].content, LocalEchoContent::Event { send_handle, .. } => {
            assert!(send_handle.abort().await.unwrap());
        });

        let value = timeout(Duration::from_secs(5), latest_event.next()).await.unwrap();
        assert_matches!(value, Some(LatestEventValue::None));
    }

    /// The event is sent, and a reaction that was queued after it isn't.
    #[async_test]
    async fn test_is_replaced_when_only_a_reaction_is_left() {
        let room_id = owned_room_id!("!r0");
        let dir = tempdir().unwrap();
        let server = MatrixMockServer::new().await;
        let reaction =
            ReactionEventContent::new(Annotation::new(owned_event_id!("$other"), "ok".to_owned()));
        let events = vec![text("hello"), reaction.into()];
        let client = restart_with_unsent_events(&server, &dir, &room_id, events).await;
        client.send_queue().set_enabled(false).await;

        let latest_events = client.latest_events().await.unwrap();
        let mut latest_event =
            latest_events.listen_and_subscribe_to_room(&room_id).await.unwrap().unwrap();
        let room = client.get_room(&room_id).unwrap();
        let (_, mut updates) = room.send_queue().subscribe().await.unwrap();

        let event_id = event_id!("$sent");
        server.mock_room_send().ok(event_id).mock_once().mount().await;
        server.mock_room_send().error_too_large().mock_once().mount().await;
        client.send_queue().set_enabled(true).await;
        timeout(Duration::from_secs(5), async {
            while !matches!(
                updates.recv().await,
                Ok(RoomSendQueueUpdate::SendError { is_recoverable: false, .. })
            ) {}
        })
        .await
        .unwrap();

        let f = EventFactory::new().room(&room_id).sender(client.user_id().unwrap());
        let event =
            f.text_msg("hello").event_id(event_id).server_ts(MilliSecondsSinceUnixEpoch(uint!(1)));
        server.sync_room(&client, JoinedRoomBuilder::new(&room_id).add_timeline_event(event)).await;

        timeout(Duration::from_secs(5), async {
            while !matches!(latest_event.next_now().await, LatestEventValue::Remote(_)) {
                latest_event.next().await.unwrap();
            }
        })
        .await
        .unwrap();
    }

    /// The last event is cancelled, and an earlier one is still to be sent.
    #[async_test]
    async fn test_is_the_earlier_one_once_cancelled() {
        let room_id = owned_room_id!("!r0");
        let dir = tempdir().unwrap();
        let server = MatrixMockServer::new().await;
        let events = vec![text("keep"), text("remove")];
        let client = restart_with_unsent_events(&server, &dir, &room_id, events).await;
        client.send_queue().set_enabled(false).await;

        let latest_events = client.latest_events().await.unwrap();
        let mut latest_event =
            latest_events.listen_and_subscribe_to_room(&room_id).await.unwrap().unwrap();
        sleep(Duration::from_millis(300)).await;
        assert_eq!(unsent_body(&latest_event.next_now().await).as_deref(), Some("remove"));

        let room = client.get_room(&room_id).unwrap();
        let (echoes, _) = room.send_queue().subscribe().await.unwrap();
        assert_matches!(&echoes[1].content, LocalEchoContent::Event { send_handle, .. } => {
            assert!(send_handle.abort().await.unwrap());
        });

        let value = timeout(Duration::from_secs(5), latest_event.next()).await.unwrap().unwrap();
        assert_eq!(unsent_body(&value).as_deref(), Some("keep"));
    }
    /// The event is cancelled or edited while it's being sent, and then sending
    /// fails.
    #[async_test]
    async fn test_follows_a_change_made_while_sending() {
        let room_id = owned_room_id!("!r0");

        for is_edit in [false, true] {
            let dir = tempdir().unwrap();
            let server = MatrixMockServer::new().await;
            let client =
                restart_with_unsent_events(&server, &dir, &room_id, vec![text("hello")]).await;
            client.send_queue().set_enabled(false).await;

            let latest_events = client.latest_events().await.unwrap();
            let mut latest_event =
                latest_events.listen_and_subscribe_to_room(&room_id).await.unwrap().unwrap();
            let room = client.get_room(&room_id).unwrap();
            let (echoes, mut updates) = room.send_queue().subscribe().await.unwrap();

            server
                .mock_room_send()
                .with_delay(Duration::from_secs(1))
                .error_too_large()
                .mock_once()
                .mount()
                .await;
            client.send_queue().set_enabled(true).await;
            timeout(Duration::from_secs(5), async {
                while server
                    .server()
                    .received_requests()
                    .await
                    .unwrap()
                    .iter()
                    .all(|request| !request.url.path().contains("/send/m.room.message/"))
                {
                    sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .unwrap();
            assert_matches!(&echoes[0].content, LocalEchoContent::Event { send_handle, .. } => {
                assert!(if is_edit {
                    send_handle.edit(text("edited")).await.unwrap()
                } else {
                    send_handle.abort().await.unwrap()
                });
            });

            // It's right while the event is being sent, and after that.
            let expected = is_edit.then_some("edited");
            sleep(Duration::from_millis(300)).await;
            assert!(updates.try_recv().is_ok());
            assert!(updates.try_recv().is_err(), "the server has answered already");
            assert_eq!(unsent_body(&latest_event.next_now().await).as_deref(), expected);

            timeout(Duration::from_secs(5), async {
                while !matches!(updates.recv().await, Ok(RoomSendQueueUpdate::SendError { .. })) {}
            })
            .await
            .unwrap();
            sleep(Duration::from_millis(300)).await;
            assert_eq!(unsent_body(&latest_event.next_now().await).as_deref(), expected);
        }
    }
}
