//! Loads a room's older events into the event cache in the background, without
//! telling those who act on new events.

use std::ops::ControlFlow;

use matrix_sdk_base::{SendOutsideWasm, SyncOutsideWasm, deserialized_responses::TimelineEvent};
use matrix_sdk_common::BoxFuture;
use ruma::RoomId;

use super::{
    BackPaginationOutcome, EventCache, Result,
    back_pagination_queue::{
        BackPaginationRequest, BackPaginationRunResult, BackPaginationStopReason, Priority,
    },
};

/// Number of events per request of a backfill.
const BATCH_SIZE: u16 = 100;

/// How an [`EventCache::backfill_room`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackfillEnd {
    /// The room has no older events.
    ReachedStart,
    /// The caller's condition was met.
    Stopped,
    /// Something else needed the room, or [`EventCache::stop_backfill`] was
    /// called. What was loaded until then stays.
    Interrupted,
    /// A request failed. What was loaded until then stays.
    Failed,
    /// The user isn't in this room, or it is a space.
    Skipped,
}

impl EventCache {
    /// Load a room's events from the newest to older ones, until `stop` breaks
    /// or the room's start, into the event cache.
    ///
    /// `stop` is called with each page, also with those that were in the store
    /// already, from the newest to the oldest event.
    ///
    /// What differs from [`RoomEventCache::pagination`]:
    ///
    /// - The handlers of [`EventCache::add_event_handler`] don't get the
    ///   events, those of [`EventCache::add_backfill_event_handler`] do.
    /// - It waits for the back-paginations that the event cache starts itself,
    ///   such as the one that looks for the unread events. One that is asked
    ///   for later interrupts it.
    /// - A pagination of [`RoomEventCache::pagination`] drops the page under
    ///   way and loads it again, for the usual handlers.
    /// - It ends when the returned future is dropped.
    ///
    /// It does nothing without
    /// [`ClientBuilder::with_enable_automatic_back_pagination`].
    ///
    /// [`RoomEventCache::pagination`]: super::RoomEventCache::pagination
    /// [`ClientBuilder::with_enable_automatic_back_pagination`]: crate::ClientBuilder::with_enable_automatic_back_pagination
    pub async fn backfill_room(
        &self,
        room_id: &RoomId,
        stop: impl FnMut(&BackPaginationOutcome) -> ControlFlow<()> + Send + 'static,
    ) -> BackfillEnd {
        let Some(queue) = self.back_pagination_queue() else {
            return BackfillEnd::Skipped;
        };
        let handle = queue.enqueue(BackPaginationRequest {
            room_id: room_id.to_owned(),
            priority: Priority::Backfill,
            stop: Box::new(stop),
            batch_size: BATCH_SIZE,
            max_batches: None,
        });
        let Ok(handle) = handle else {
            return BackfillEnd::Interrupted;
        };
        let BackPaginationRunResult { reason } = handle.join().await;
        match reason {
            BackPaginationStopReason::ReachedTimelineStart => BackfillEnd::ReachedStart,
            BackPaginationStopReason::StopConditionMet => BackfillEnd::Stopped,
            BackPaginationStopReason::Skipped => BackfillEnd::Skipped,
            BackPaginationStopReason::Cancelled => BackfillEnd::Interrupted,
            BackPaginationStopReason::Failed
            | BackPaginationStopReason::NoDataAvailable
            | BackPaginationStopReason::BatchLimitReached => BackfillEnd::Failed,
        }
    }

    /// Interrupt the room's backfill, if there is one, and unload from memory
    /// what backfills have loaded. It doesn't wait for the network, and does
    /// nothing for a room that had no backfill.
    ///
    /// Call it before the room's first timeline is made, as that starts with
    /// every event in memory.
    pub async fn stop_backfill(&self, room_id: &RoomId) -> Result<()> {
        if let Some(queue) = self.back_pagination_queue() {
            queue.cancel_backfill(room_id);
        }

        let room = self.inner.all_caches_for_room(room_id).await?.room().clone();
        // This waits for a page that is being saved. One that comes later is
        // dropped.
        room.unload_backfilled().await
    }

    /// Like [`EventCache::add_event_handler`], but for the events that
    /// [`EventCache::backfill_room`] loads. This includes those that couldn't
    /// be decrypted.
    pub fn add_backfill_event_handler<F>(&self, handler: F)
    where
        F: for<'a> Fn(&'a RoomId, &'a TimelineEvent) -> BoxFuture<'a, ()>
            + SendOutsideWasm
            + SyncOutsideWasm
            + 'static,
    {
        self.inner.backfill_event_handlers.write().push(std::sync::Arc::new(handler));
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::{
        ops::ControlFlow,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use matrix_sdk_test::{BOB, JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{
        OwnedEventId, RoomId, event_id,
        events::receipt::{ReceiptThread, ReceiptType},
        room_id,
    };
    use serde_json::json;
    use tokio::{
        task::JoinHandle,
        time::{sleep, timeout},
    };
    use wiremock::ResponseTemplate;

    use super::BackfillEnd;
    use crate::{
        Client,
        event_cache::back_pagination_queue::{BackPaginationRequest, Priority},
        test_utils::mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
    };

    type Seen = Arc<Mutex<Vec<OwnedEventId>>>;

    fn room() -> &'static RoomId {
        room_id!("!omelette:fromage.fr")
    }

    fn factory() -> EventFactory {
        EventFactory::new().room(room()).sender(*BOB)
    }

    fn page(events: &[&str]) -> RoomMessagesResponseTemplate {
        let events = events
            .iter()
            .map(|id| factory().text_msg(*id).event_id(&OwnedEventId::try_from(*id).unwrap()))
            .collect::<Vec<_>>();
        RoomMessagesResponseTemplate::default().events(events)
    }

    /// The last page, which takes a while.
    fn slow_page(events: &[&str], delay: Duration) -> ResponseTemplate {
        ResponseTemplate::new(200).set_delay(delay).set_body_json(json!({
            "start": "unused",
            "chunk": page(events).chunk,
        }))
    }

    /// A client in a room whose sync brought `$new`, with a gap `start` before
    /// it, and what the two kinds of event handlers get from now on.
    async fn setup(server: &MatrixMockServer) -> (Client, Seen, Seen) {
        let client = server
            .client_builder()
            .on_builder(|builder| builder.with_enable_automatic_back_pagination(true))
            .build()
            .await;
        let event_cache = client.event_cache().unwrap();
        server.sync_joined_room(&client, room()).await;

        let (room_event_cache, _drop_handles) = event_cache.room(room()).await.unwrap();
        let (_, mut updates) = room_event_cache.subscribe().await.unwrap();
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .set_timeline_limited()
                    .set_timeline_prev_batch("start")
                    .add_timeline_event(factory().text_msg("new").event_id(event_id!("$new"))),
            )
            .await;
        timeout(Duration::from_secs(5), updates.recv()).await.unwrap().unwrap();
        // The sync makes the event cache look for the unread events, which fails
        // as the server has no pages yet. It must not go on into the test.
        paginate(&client).await;

        let (live, backfilled) = (Seen::default(), Seen::default());
        let seen = live.clone();
        event_cache.add_event_handler(move |_, event| {
            seen.lock().unwrap().push(event.event_id().unwrap().to_owned());
            Box::pin(async {})
        });
        let seen = backfilled.clone();
        event_cache.add_backfill_event_handler(move |_, event| {
            seen.lock().unwrap().push(event.event_id().unwrap().to_owned());
            Box::pin(async {})
        });
        (client, live, backfilled)
    }

    /// Runs a pagination as the event cache does by itself, for one page.
    async fn paginate(client: &Client) {
        let request = BackPaginationRequest {
            room_id: room().to_owned(),
            priority: Priority::Normal,
            stop: Box::new(|_| ControlFlow::Break(())),
            batch_size: 30,
            max_batches: None,
        };
        let event_cache = client.event_cache().unwrap();
        event_cache.back_pagination_queue().unwrap().enqueue(request).unwrap().join().await;
    }

    /// The receipt is for an event that isn't loaded, so the event cache looks
    /// for the unread ones.
    async fn sync_newest_and_receipt(server: &MatrixMockServer, client: &Client) {
        let receipt = factory()
            .read_receipts()
            .add(
                event_id!("$1"),
                client.user_id().unwrap(),
                ReceiptType::Read,
                ReceiptThread::Unthreaded,
            )
            .into_event();
        server
            .sync_room(
                client,
                JoinedRoomBuilder::new(room()).add_receipt(receipt).add_timeline_event(
                    factory().text_msg("newest").event_id(event_id!("$newest")),
                ),
            )
            .await;
    }

    async fn loaded(client: &Client) -> Vec<OwnedEventId> {
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let events = room_event_cache.events().await.unwrap();
        events.iter().map(|event| event.event_id().unwrap().to_owned()).collect()
    }

    fn sorted(seen: &Seen) -> Vec<OwnedEventId> {
        let mut ids = seen.lock().unwrap().clone();
        ids.sort();
        ids
    }

    #[async_test]
    async fn test_backfill_loads_the_room_and_tells_only_its_own_handlers() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled) = setup(&server).await;

        // A page may have no events, and still isn't the start.
        let pages = [
            ("start", page(&["$4", "$3"]).end_token("second")),
            ("second", page(&[]).end_token("third")),
            ("third", page(&["$2", "$1"])),
        ];
        for (from, response) in pages {
            server.mock_room_messages().match_from(from).ok(response).mock_once().mount().await;
        }

        let event_cache = client.event_cache().unwrap();
        let end = event_cache.backfill_room(room(), |_| ControlFlow::Continue(())).await;

        assert_eq!(end, BackfillEnd::ReachedStart);
        assert!(live.lock().unwrap().is_empty());
        assert_eq!(sorted(&backfilled), ["$1", "$2", "$3", "$4"]);

        // A second one reads it all from the store.
        let pages = Arc::new(Mutex::new(Vec::new()));
        let seen = pages.clone();
        event_cache.stop_backfill(room()).await.unwrap();
        let end = event_cache
            .backfill_room(room(), move |page| {
                seen.lock()
                    .unwrap()
                    .extend(page.events.iter().map(|event| event.event_id().unwrap().to_owned()));
                ControlFlow::Continue(())
            })
            .await;
        assert_eq!(end, BackfillEnd::ReachedStart);
        assert_eq!(pages.lock().unwrap().as_slice(), ["$4", "$3", "$2", "$1"]);
        assert_eq!(backfilled.lock().unwrap().len(), 4);
        assert!(live.lock().unwrap().is_empty());

        // New events go to the others, as always.
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .add_timeline_event(factory().text_msg("live").event_id(event_id!("$live"))),
            )
            .await;
        timeout(Duration::from_secs(5), async {
            while live.lock().unwrap().is_empty() {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(live.lock().unwrap().as_slice(), ["$live"]);
        assert_eq!(backfilled.lock().unwrap().len(), 4);
    }

    #[async_test]
    async fn test_backfill_stops_when_asked() {
        let server = MatrixMockServer::new().await;
        let (client, _live, backfilled) = setup(&server).await;
        server
            .mock_room_messages()
            .match_from("start")
            .ok(page(&["$4", "$3"]).end_token("second"))
            .mock_once()
            .mount()
            .await;

        let end = client
            .event_cache()
            .unwrap()
            .backfill_room(room(), |page| {
                if page.events.iter().any(|event| event.event_id() == Some(event_id!("$3"))) {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            })
            .await;

        assert_eq!(end, BackfillEnd::Stopped);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
    }

    #[async_test]
    async fn test_stop_backfill_unloads_and_drops_the_page_under_way() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;
        let event_cache = client.event_cache().unwrap();

        event_cache.stop_backfill(room()).await.unwrap();
        // What a timeline made now starts with
        assert_eq!(loaded(&client).await, ["$new"]);
        assert_eq!(backfill.await.unwrap(), BackfillEnd::Interrupted);

        sleep(Duration::from_secs(1)).await;
        assert_eq!(loaded(&client).await, ["$new"]);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
        assert!(live.lock().unwrap().is_empty());
    }

    /// A client whose backfill has loaded `$4` and `$3`, and waits for a slow
    /// page with `$2` and `$1`, which the server also gives to others.
    async fn setup_backfill(
        server: &MatrixMockServer,
    ) -> (Client, Seen, Seen, JoinHandle<BackfillEnd>) {
        let (client, live, backfilled) = setup(server).await;
        server
            .mock_room_messages()
            .match_from("start")
            .ok(page(&["$4", "$3"]).end_token("second"))
            .mock_once()
            .mount()
            .await;
        server
            .mock_room_messages()
            .match_from("second")
            .respond_with(slow_page(&["$2", "$1"], Duration::from_millis(300)))
            .mount()
            .await;

        let event_cache = client.event_cache().unwrap().clone();
        let backfill = tokio::spawn(async move {
            event_cache.backfill_room(room(), |_| ControlFlow::Continue(())).await
        });
        timeout(Duration::from_secs(5), async {
            while backfilled.lock().unwrap().len() < 2 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        (client, live, backfilled, backfill)
    }

    /// While a timeline is subscribed to the room.
    #[async_test]
    async fn test_unread_events_during_a_backfill_go_to_the_usual_handlers() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let (_, _subscriber) = room_event_cache.subscribe().await.unwrap();

        sync_newest_and_receipt(&server, &client).await;

        assert_eq!(backfill.await.unwrap(), BackfillEnd::Interrupted);
        timeout(Duration::from_secs(5), async {
            while live.lock().unwrap().len() < 3 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(sorted(&live), ["$1", "$2", "$newest"]);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
    }

    /// The page under way waits for the lock on the room, which the sync holds
    /// when it asks for the unread events.
    #[async_test]
    async fn test_a_page_that_waits_for_a_sync_isnt_backfilled() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;
        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room()).await.unwrap();
        let (_, _subscriber) = room_event_cache.subscribe().await.unwrap();
        // The second page is asked for
        sleep(Duration::from_millis(50)).await;
        event_cache.add_event_handler(|_, event| {
            let is_newest = event.event_id() == Some(event_id!("$newest"));
            Box::pin(async move {
                if is_newest {
                    sleep(Duration::from_millis(500)).await;
                }
            })
        });

        sync_newest_and_receipt(&server, &client).await;

        assert_eq!(backfill.await.unwrap(), BackfillEnd::Interrupted);
        timeout(Duration::from_secs(5), async {
            while live.lock().unwrap().len() < 3 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(sorted(&live), ["$1", "$2", "$newest"]);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
    }

    #[async_test]
    async fn test_a_direct_pagination_takes_the_page_over_from_a_backfill() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();

        let outcome = room_event_cache.pagination().run_backwards_once(20).await.unwrap();

        assert_eq!(outcome.events.len(), 2);
        assert_eq!(sorted(&live), ["$1", "$2"]);
        backfill.await.unwrap();
        assert_eq!(sorted(&live), ["$1", "$2"]);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
    }

    #[async_test]
    async fn test_dropping_a_backfill_drops_the_page_under_way() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let (_, _subscriber) = room_event_cache.subscribe().await.unwrap();

        backfill.abort();
        let _ = backfill.await;
        sleep(Duration::from_millis(800)).await;

        assert!(live.lock().unwrap().is_empty());
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
    }

    /// The server sends a thread's latest reply along with its root.
    #[async_test]
    async fn test_a_bundled_reply_counts_as_backfilled() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled) = setup(&server).await;
        let mut reply = json!(page(&["$reply"]).chunk);
        reply[0]["content"]["m.relates_to"] =
            json!({ "rel_type": "m.thread", "event_id": "$root" });
        let mut root = json!(page(&["$root"]).chunk);
        root[0]["unsigned"] = json!({ "m.relations": { "m.thread": {
            "latest_event": reply[0], "count": 1, "current_user_participated": false,
        }}});
        server
            .mock_room_messages()
            .match_from("start")
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_json(json!({ "start": "unused", "chunk": root })),
            )
            .mock_once()
            .mount()
            .await;

        let event_cache = client.event_cache().unwrap();
        event_cache.backfill_room(room(), |_| ControlFlow::Continue(())).await;

        assert!(live.lock().unwrap().is_empty());
        assert_eq!(sorted(&backfilled), ["$reply", "$root"]);
    }

    /// Without a backfill, the events that a timeline has loaded stay.
    #[async_test]
    async fn test_stop_backfill_leaves_other_rooms_alone() {
        let server = MatrixMockServer::new().await;
        let (client, _live, _backfilled) = setup(&server).await;
        server.mock_room_messages().ok(page(&["$2", "$1"])).mount().await;
        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room()).await.unwrap();
        let (_, _subscriber) = room_event_cache.subscribe().await.unwrap();
        room_event_cache.pagination().run_backwards_once(20).await.unwrap();

        event_cache.stop_backfill(room()).await.unwrap();

        assert_eq!(loaded(&client).await, ["$1", "$2", "$new"]);
    }

    /// The pagination that looks for unread events takes over, and its events
    /// go to the usual handlers.
    #[async_test]
    async fn test_another_pagination_interrupts_a_backfill() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;

        // A limited sync, which also resets the room, asks for it like this.
        server
            .mock_room_messages()
            .match_from("newer")
            .ok(page(&["$6", "$5"]).end_token("start"))
            .mount()
            .await;
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .set_timeline_limited()
                    .set_timeline_prev_batch("newer")
                    .add_timeline_event(
                        factory().text_msg("newest").event_id(event_id!("$newest")),
                    ),
            )
            .await;
        paginate(&client).await;

        assert_eq!(backfill.await.unwrap(), BackfillEnd::Interrupted);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
        assert_eq!(sorted(&live), ["$5", "$6", "$newest"]);
    }
}
