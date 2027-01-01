//! Loads a room's older events into the event cache in the background, without
//! telling those who act on new events.

use std::ops::ControlFlow;

use ruma::RoomId;

use super::{
    BackPaginationOutcome, EventCache,
    back_pagination_queue::{
        self, BackPaginationRequest, BackPaginationRunResult, BackPaginationStopReason, Priority,
    },
};

/// Number of events per request of a backfill: some pages of the other
/// paginations. They are stored as chunks of that size, so that these get as
/// far as without the backfill.
const BATCH_SIZE: u16 = 3 * back_pagination_queue::BATCH_SIZE;

/// How an [`EventCache::backfill_room`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackfillEnd {
    /// The room has no older events.
    ReachedStart,
    /// The caller's condition was met.
    Stopped,
    /// Something else needed the room, or [`EventCache::stop_backfills`] was
    /// called. What was loaded until then stays.
    Interrupted,
    /// A request failed. What was loaded until then stays.
    Failed,
    /// The user isn't in this room, or it is a space.
    Skipped,
}

impl EventCache {
    /// Load a room's events from the newest to older ones, until `stop` breaks
    /// or the room's start, into the store.
    ///
    /// `stop` is called with each page, also with those that were in the store
    /// already, from the newest to the oldest event.
    ///
    /// What differs from [`RoomEventCache::pagination`]:
    ///
    /// - The handlers of [`EventCache::add_event_handler`] don't get the
    ///   events, those of
    ///   [`EventCache::add_event_handler_with_cause`] do.
    /// - It loads nothing in memory, and the room's subscribers don't get the
    ///   events. A later pagination finds them in the store, and the usual
    ///   handlers don't get them then either. If it asks the server for a page
    ///   at the same time, the first to store the page decides which handlers
    ///   get it.
    /// - It waits for the back-paginations that the event cache starts itself,
    ///   such as the one that looks for the unread events. One that is asked
    ///   for later interrupts it.
    /// - It ends when the returned future is dropped.
    /// - It fails for a room that has no event yet, or none after its newest
    ///   gap.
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

    /// Interrupt the backfills of all rooms, and wait until none of them uses
    /// the store any more, such as before it is closed. This doesn't wait for
    /// the network.
    pub async fn stop_backfills(&self) {
        if let Some(queue) = self.back_pagination_queue() {
            queue.cancel_backfills();
        }

        let _ = self.inner.running_backfills.write().await;
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::{
        ops::ControlFlow,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use matrix_sdk_base::linked_chunk::{ChunkContent, LinkedChunkId};
    use matrix_sdk_test::{BOB, JoinedRoomBuilder, async_test, event_factory::EventFactory};
    use ruma::{
        OwnedEventId, RoomId, event_id,
        events::{
            receipt::{ReceiptThread, ReceiptType},
            room::message::RedactedRoomMessageEventContent,
        },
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
        event_cache::{
            BackPaginationOutcome, EventHandlerCause,
            back_pagination_queue::{BackPaginationRequest, Priority},
        },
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
        event_cache.add_event_handler_with_cause(move |_, event, cause| {
            if cause == EventHandlerCause::Backfilled {
                seen.lock().unwrap().push(event.event_id().unwrap().to_owned());
            }
            Box::pin(async {})
        });
        (client, live, backfilled)
    }

    /// Runs a backfill to the room's start, and returns what it goes through.
    async fn walk(client: &Client) -> Vec<OwnedEventId> {
        let pages = Seen::default();
        let seen = pages.clone();
        let end = client
            .event_cache()
            .unwrap()
            .backfill_room(room(), move |page| {
                let ids = page.events.iter().map(|event| event.event_id().unwrap().to_owned());
                seen.lock().unwrap().extend(ids);
                ControlFlow::Continue(())
            })
            .await;
        assert_eq!(end, BackfillEnd::ReachedStart);
        pages.lock().unwrap().clone()
    }

    fn stop_at(
        id: &'static str,
    ) -> impl FnMut(&BackPaginationOutcome) -> ControlFlow<()> + Send + 'static {
        move |page| {
            if page.events.iter().any(|event| event.event_id().is_some_and(|event| event == id)) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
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

    /// Everything in the store, from the oldest to the newest.
    async fn stored(client: &Client) -> Vec<String> {
        let store = client.event_cache_store().lock().await.unwrap();
        let store = store.as_clean().unwrap();
        let id = LinkedChunkId::Room(room());
        let mut stored = Vec::new();
        let mut chunk = store.load_last_chunk(id).await.unwrap().0;
        while let Some(current) = chunk {
            match current.content {
                ChunkContent::Items(events) => {
                    assert!(!events.is_empty(), "an empty chunk was left behind");
                    let ids = events.iter().rev().map(|event| event.event_id().unwrap());
                    stored.extend(ids.map(ToString::to_string));
                }
                ChunkContent::Gap(gap) => stored.push(format!("gap {}", gap.token)),
            }
            chunk = store.load_previous_chunk(id, current.identifier).await.unwrap();
        }
        stored.reverse();
        stored
    }

    /// Scrolls up to the start, and checks that the room's order is known.
    async fn scroll_up(client: &Client) -> Vec<OwnedEventId> {
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let (_, _subscriber) = room_event_cache.subscribe().await.unwrap();
        while !room_event_cache.pagination().run_backwards_once(20).await.unwrap().reached_start {}
        for line in room_event_cache.debug_string().await {
            assert!(!line.contains("gap"), "{line}");
        }
        loaded(client).await
    }

    fn sorted(seen: &Seen) -> Vec<OwnedEventId> {
        let mut ids = seen.lock().unwrap().clone();
        ids.sort();
        ids
    }

    #[async_test]
    async fn test_backfill_stores_the_room_and_tells_only_its_own_handlers() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled) = setup(&server).await;
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let (_, updates) = room_event_cache.subscribe().await.unwrap();

        // A page may have no events, and still isn't the start.
        let pages = [
            ("start", page(&["$4", "$3"]).end_token("second")),
            ("second", page(&[]).end_token("third")),
            ("third", page(&["$2", "$1"])),
        ];
        for (from, response) in pages {
            server.mock_room_messages().match_from(from).ok(response).mock_once().mount().await;
        }

        let mut changes = client.event_cache().unwrap().subscribe_to_room_generic_updates();
        let all = ["$new", "$4", "$3", "$2", "$1"];
        assert_eq!(walk(&client).await, all);
        // Those who read the store learn of it
        assert_eq!(changes.try_recv().unwrap().room_id, room());
        assert!(live.lock().unwrap().is_empty());
        assert_eq!(sorted(&backfilled), ["$1", "$2", "$3", "$4"]);
        assert_eq!(stored(&client).await, ["$1", "$2", "$3", "$4", "$new"]);
        // Whoever has the room open sees nothing of it
        assert!(updates.is_empty());
        assert_eq!(loaded(&client).await, ["$new"]);

        // A second one reads it all from the store.
        assert_eq!(walk(&client).await, all);
        assert_eq!(backfilled.lock().unwrap().len(), 4);
        assert!(live.lock().unwrap().is_empty());

        // A pagination tells the handlers once it gets there.
        let shown = Seen::default();
        let seen = shown.clone();
        client.event_cache().unwrap().add_event_handler_with_cause(move |_, event, cause| {
            if cause == EventHandlerCause::Loaded {
                seen.lock().unwrap().push(event.event_id().unwrap().to_owned());
            }
            Box::pin(async {})
        });
        paginate(&client).await;
        assert_eq!(shown.lock().unwrap().as_slice(), ["$3", "$4"]);

        // So does a sync that has nothing else.
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .add_timeline_event(factory().text_msg("1").event_id(event_id!("$1"))),
            )
            .await;
        timeout(Duration::from_secs(5), async {
            while shown.lock().unwrap().len() < 3 {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        // More can follow, as the event cache now looks for the unread events
        assert_eq!(shown.lock().unwrap()[..3], ["$3", "$4", "$1"]);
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
        assert!(!updates.is_empty());

        // Scrolling up shows them, and is no news either.
        assert_eq!(scroll_up(&client).await, ["$1", "$2", "$3", "$4", "$new", "$live"]);
        assert_eq!(live.lock().unwrap().len(), 1);
        assert_eq!(backfilled.lock().unwrap().len(), 4);
    }

    /// Else a pagination that counts its pages gets further back, or less far.
    #[async_test]
    async fn test_a_backfill_stores_chunks_of_the_size_of_a_page() {
        let server = MatrixMockServer::new().await;
        let (client, _live, _backfilled) = setup(&server).await;
        let ids = (0..100).map(|n| format!("${n}")).collect::<Vec<_>>();
        let ids = ids.iter().map(String::as_str).collect::<Vec<_>>();
        let (newer, older) = ids.split_at(super::BATCH_SIZE.into());
        let pages = [("start", page(newer).end_token("second")), ("second", page(older))];
        for (from, response) in pages {
            let messages = server.mock_room_messages().match_from(from);
            let messages = messages.match_limit(super::BATCH_SIZE.into());
            messages.ok(response).mock_once().mount().await;
        }
        assert_eq!(walk(&client).await.len(), 101);

        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let (_, _subscriber) = room_event_cache.subscribe().await.unwrap();
        for num_events in [30, 30, 30, 10] {
            let page = room_event_cache.pagination().run_backwards_once(30).await.unwrap();
            assert_eq!(page.events.len(), num_events);
        }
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

        let event_cache = client.event_cache().unwrap();
        let end = event_cache.backfill_room(room(), stop_at("$3")).await;

        assert_eq!(end, BackfillEnd::Stopped);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
    }

    #[async_test]
    async fn test_stop_backfills_drops_the_page_under_way() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;
        let event_cache = client.event_cache().unwrap();

        timeout(Duration::from_millis(200), event_cache.stop_backfills()).await.unwrap();
        // Nothing holds on to the store any more, so it can be closed.
        drop(event_cache.inner.running_backfills.try_write().unwrap());
        assert_eq!(backfill.await.unwrap(), BackfillEnd::Interrupted);

        sleep(Duration::from_secs(1)).await;
        assert_eq!(stored(&client).await, ["gap second", "$3", "$4", "$new"]);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
        assert!(live.lock().unwrap().is_empty());
    }

    #[async_test]
    async fn test_stop_backfills_waits_for_one_that_is_about_to_store() {
        let server = MatrixMockServer::new().await;
        let (client, _live, backfilled, backfill) = setup_backfill(&server).await;
        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room()).await.unwrap();
        // The second page is asked for
        sleep(Duration::from_millis(50)).await;
        let state = room_event_cache.state().write().await.unwrap();
        // Its answer is there, and waits for the state
        sleep(Duration::from_millis(500)).await;

        let stopped = event_cache.stop_backfills();
        tokio::pin!(stopped);
        timeout(Duration::from_millis(200), &mut stopped).await.unwrap_err();
        drop(state);
        timeout(Duration::from_secs(5), stopped).await.unwrap();

        assert_eq!(backfill.await.unwrap(), BackfillEnd::Interrupted);
        assert_eq!(sorted(&backfilled), ["$3", "$4"]);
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

    /// Both ask the server for the same page.
    #[async_test]
    async fn test_scrolling_up_during_a_backfill_shows_every_event_once() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled, backfill) = setup_backfill(&server).await;

        assert_eq!(scroll_up(&client).await, ["$1", "$2", "$3", "$4", "$new"]);

        assert_eq!(backfill.await.unwrap(), BackfillEnd::ReachedStart);
        assert_eq!(stored(&client).await, ["$1", "$2", "$3", "$4", "$new"]);
        let mut told = sorted(&live);
        told.extend(sorted(&backfilled));
        told.sort();
        assert_eq!(told, ["$1", "$2", "$3", "$4"]);
    }

    /// The user has scrolled up without a connection, so the gap is in memory.
    #[async_test]
    async fn test_backfill_fills_a_gap_that_is_in_memory() {
        let server = MatrixMockServer::new().await;
        let (client, live, _backfilled) = setup(&server).await;
        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room()).await.unwrap();
        let (_, updates) = room_event_cache.subscribe().await.unwrap();
        room_event_cache.pagination().run_backwards_once(20).await.unwrap_err();
        assert!(room_event_cache.debug_string().await[0].contains("gap"));
        server
            .mock_room_messages()
            .match_from("start")
            .ok(page(&["$4", "$3"]).end_token("second"))
            .mock_once()
            .mount()
            .await;

        let end = event_cache.backfill_room(room(), stop_at("$3")).await;

        assert_eq!(end, BackfillEnd::Stopped);
        assert!(updates.is_empty());
        assert_eq!(loaded(&client).await, ["$new"]);
        server
            .mock_room_messages()
            .match_from("second")
            .ok(page(&["$2", "$1"]))
            .mock_once()
            .mount()
            .await;
        assert_eq!(scroll_up(&client).await, ["$1", "$2", "$3", "$4", "$new"]);
        assert!(!updates.is_empty());
        assert_eq!(sorted(&live), ["$1", "$2"]);
    }

    async fn wait_for_newest(client: &Client, id: &str) {
        timeout(Duration::from_secs(5), async {
            while stored(client).await.last().unwrap() != id {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
    }

    /// Each limited sync leaves a gap before the events that it brings.
    async fn sync_after_gap(server: &MatrixMockServer, client: &Client, token: &str, id: &str) {
        server
            .sync_room(
                client,
                JoinedRoomBuilder::new(room())
                    .set_timeline_limited()
                    .set_timeline_prev_batch(token)
                    .add_timeline_event(
                        factory().text_msg(id).event_id(&OwnedEventId::try_from(id).unwrap()),
                    ),
            )
            .await;
        wait_for_newest(client, id).await;
        // It looks for the unread events, and gets no answer
        paginate(client).await;
    }

    /// The first of two syncs brought only a gap, so two are in memory.
    #[async_test]
    async fn test_backfill_fills_gaps_that_are_in_memory_together() {
        let server = MatrixMockServer::new().await;
        let (client, _live, _backfilled) = setup(&server).await;
        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room()).await.unwrap();
        event_cache.clear_all_rooms().await.unwrap();
        // Without a subscriber, the first gap would be unloaded
        let (_, _subscriber) = room_event_cache.subscribe().await.unwrap();
        let gap = |token: &str| JoinedRoomBuilder::new(room()).set_timeline_prev_batch(token);
        server.sync_room(&client, gap("older")).await;
        let newest = factory().text_msg("newest").event_id(event_id!("$newest"));
        server.sync_room(&client, gap("newer").add_timeline_event(newest)).await;
        timeout(Duration::from_secs(5), async {
            while stored(&client).await != ["gap older", "gap newer", "$newest"] {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        // It looks for the unread events, and gets no answer
        paginate(&client).await;
        let (_, updates) = room_event_cache.subscribe().await.unwrap();
        let in_memory = room_event_cache.debug_string().await;
        assert_eq!(in_memory.iter().filter(|line| line.contains("gap")).count(), 2);

        for (from, response) in [
            ("newer", page(&["$4", "$3"]).end_token("older")),
            ("older", page(&["$2", "$1"]).end_token("oldest")),
        ] {
            server.mock_room_messages().match_from(from).ok(response).mount().await;
        }
        server.mock_room_messages().match_from("oldest").ok(page(&["$0"])).mount().await;

        let all = ["$0", "$1", "$2", "$3", "$4", "$newest"];
        assert!(walk(&client).await.iter().rev().eq(all.iter()));
        assert!(updates.is_empty());
        assert_eq!(loaded(&client).await, ["$newest"]);
        assert_eq!(stored(&client).await, all);
        assert_eq!(scroll_up(&client).await, all);
    }

    #[async_test]
    async fn test_a_page_that_goes_past_several_gaps_keeps_the_order() {
        let server = MatrixMockServer::new().await;
        let (client, live, backfilled) = setup(&server).await;
        sync_after_gap(&server, &client, "second", "$new2").await;
        sync_after_gap(&server, &client, "third", "$new3").await;
        let gaps = ["gap start", "$new", "gap second", "$new2", "gap third", "$new3"];
        assert_eq!(stored(&client).await, gaps);
        live.lock().unwrap().clear();
        server
            .mock_room_messages()
            .match_from("third")
            .ok(page(&["$c", "$new2", "$b", "$new", "$a"]).end_token("older"))
            .mock_once()
            .mount()
            .await;
        server.mock_room_messages().match_from("older").ok(page(&["$1"])).mock_once().mount().await;

        let end = client.event_cache().unwrap().backfill_room(room(), stop_at("$a")).await;
        assert_eq!(end, BackfillEnd::Stopped);
        let filled = ["$a", "$new", "$b", "$new2", "$c", "$new3"];
        let after_one_page = [&["gap start", "gap older"][..], &filled].concat();
        assert_eq!(stored(&client).await, after_one_page);
        assert_eq!(sorted(&backfilled), ["$a", "$b", "$c"]);

        // The room's start is there now, and so is what the oldest gap hid.
        server
            .mock_room_messages()
            .match_from("start")
            // The server has nothing older, but doesn't say so yet. It isn't
            // asked again, as all of this page is known.
            .ok(page(&["$a", "$1"]).end_token("start"))
            .mock_once()
            .mount()
            .await;
        let end = client
            .event_cache()
            .unwrap()
            .backfill_room(room(), |_| ControlFlow::Continue(()))
            .await;
        assert_eq!(end, BackfillEnd::ReachedStart);
        let all = [&["$1"][..], &filled].concat();
        assert_eq!(stored(&client).await, all);
        assert_eq!(sorted(&backfilled), ["$1", "$a", "$b", "$c"]);
        assert!(live.lock().unwrap().is_empty());
        assert_eq!(scroll_up(&client).await, all);
    }

    /// The page only has events that are right before the gap.
    #[async_test]
    async fn test_a_gap_without_missing_events_goes_away() {
        let server = MatrixMockServer::new().await;
        let (client, _live, backfilled) = setup(&server).await;
        sync_after_gap(&server, &client, "second", "$new2").await;
        for (from, response) in
            [("second", page(&["$new"]).end_token("start")), ("start", page(&["$1"]))]
        {
            server.mock_room_messages().match_from(from).ok(response).mock_once().mount().await;
        }

        let event_cache = client.event_cache().unwrap();
        let end = event_cache.backfill_room(room(), |_| ControlFlow::Continue(())).await;

        assert_eq!(end, BackfillEnd::ReachedStart);
        assert_eq!(stored(&client).await, ["$1", "$new", "$new2"]);
        assert_eq!(sorted(&backfilled), ["$1"]);
        assert_eq!(scroll_up(&client).await, ["$1", "$new", "$new2"]);
    }

    /// The server says that this page has an event which is in memory.
    #[async_test]
    async fn test_an_event_in_memory_stays_where_it_is() {
        let server = MatrixMockServer::new().await;
        let (client, _live, backfilled) = setup(&server).await;
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let (_, updates) = room_event_cache.subscribe().await.unwrap();
        server.mock_room_messages().ok(page(&["$2", "$new", "$1"])).mock_once().mount().await;

        let event_cache = client.event_cache().unwrap();
        event_cache.backfill_room(room(), |_| ControlFlow::Continue(())).await;

        assert!(updates.is_empty());
        assert_eq!(stored(&client).await, ["$1", "$2", "$new"]);
        assert_eq!(sorted(&backfilled), ["$1", "$2"]);
    }

    /// Rooms that are open must still hide what was deleted.
    #[async_test]
    async fn test_a_redaction_from_a_backfill_reaches_an_event_in_memory() {
        let server = MatrixMockServer::new().await;
        let (client, _live, _backfilled) = setup(&server).await;
        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room()).await.unwrap();
        let (_, updates) = room_event_cache.subscribe().await.unwrap();
        let redaction = factory().redaction(event_id!("$new")).event_id(event_id!("$redaction"));
        let page = RoomMessagesResponseTemplate::default().events(vec![redaction]);
        server.mock_room_messages().ok(page).mock_once().mount().await;

        let event_cache = client.event_cache().unwrap();
        event_cache.backfill_room(room(), |_| ControlFlow::Continue(())).await;

        assert!(!updates.is_empty());
        let events = room_event_cache.events().await.unwrap();
        assert_eq!(events.len(), 1);
        assert!(events[0].raw().deserialize().unwrap().is_redacted());
    }

    #[async_test]
    async fn test_a_room_waits_for_sync_to_bring_an_event() {
        let server = MatrixMockServer::new().await;
        let (client, _live, _backfilled) = setup(&server).await;
        let event_cache = client.event_cache().unwrap();
        // As after the store has lost its events
        event_cache.clear_all_rooms().await.unwrap();

        let end = event_cache.backfill_room(room(), |_| ControlFlow::Continue(())).await;
        assert_eq!(end, BackfillEnd::Failed);

        sync_after_gap(&server, &client, "second", "$new2").await;
        server
            .mock_room_messages()
            .match_from("second")
            .ok(page(&["$1"]))
            .mock_once()
            .mount()
            .await;
        assert_eq!(walk(&client).await, ["$new2", "$1"]);
    }

    /// The user deletes messages while the server still sends them.
    #[async_test]
    async fn test_a_redaction_that_sync_brings_meanwhile_wins() {
        let server = MatrixMockServer::new().await;
        let (client, _live, _backfilled) = setup(&server).await;
        let event_cache = client.event_cache().unwrap().clone();
        let (room_event_cache, _drop_handles) = event_cache.room(room()).await.unwrap();
        // The user's own message, so that no sync looks for unread ones
        let mine = factory().text_msg("mine").sender(client.user_id().unwrap());
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .set_timeline_limited()
                    .set_timeline_prev_batch("second")
                    .add_timeline_event(mine.event_id(event_id!("$mine"))),
            )
            .await;
        wait_for_newest(&client, "$mine").await;
        server
            .mock_room_messages()
            .match_from("second")
            .respond_with(slow_page(&["$2", "$new"], Duration::from_millis(500)))
            .up_to_n_times(1)
            .expect(1)
            .mount()
            .await;
        let backfill =
            tokio::spawn(async move { event_cache.backfill_room(room(), stop_at("$2")).await });
        sleep(Duration::from_millis(100)).await;
        let [redaction, redaction2] =
            [(event_id!("$new"), event_id!("$r")), (event_id!("$2"), event_id!("$r2"))]
                .map(|(target, id)| factory().redaction(target).event_id(id));
        server
            .sync_room(
                &client,
                JoinedRoomBuilder::new(room())
                    .add_timeline_event(redaction)
                    .add_timeline_event(redaction2),
            )
            .await;
        // The server now has them redacted
        let redacted = ["$2", "$new"].map(|id| {
            let id = OwnedEventId::try_from(id).unwrap();
            factory().redacted(*BOB, RedactedRoomMessageEventContent::new()).event_id(&id)
        });
        let response = RoomMessagesResponseTemplate::default().events(Vec::from(redacted));
        server.mock_room_messages().match_from("second").ok(response).mock_once().mount().await;

        assert_eq!(backfill.await.unwrap(), BackfillEnd::Stopped);
        for id in [event_id!("$new"), event_id!("$2")] {
            let event = room_event_cache.find_event(id).await.unwrap().unwrap();
            assert!(event.raw().deserialize().unwrap().is_redacted(), "{id} is back");
        }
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
