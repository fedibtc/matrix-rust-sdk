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

pub mod pagination;
mod state;
mod updates;

use std::{collections::BTreeMap, fmt, sync::Arc};

use eyeball::SharedObservable;
use matrix_sdk_base::{
    deserialized_responses::{AmbiguityChange, ThreadSummary},
    event_cache::Event,
    sync::Timeline,
};
use matrix_sdk_common::BoxFuture;
use ruma::{
    EventId, OwnedEventId, OwnedMxcUri, OwnedRoomId, OwnedUserId, RoomId,
    events::{AnyRoomAccountDataEvent, relation::RelationType},
    serde::Raw,
};
use tokio::sync::{Notify, mpsc};
use tracing::{instrument, trace, warn};

use self::pagination::RoomPagination;
pub use self::{
    state::RoomEventCacheState,
    updates::{
        RoomEventCacheGenericUpdate, RoomEventCacheLinkedChunkUpdate, RoomEventCacheUpdate,
        RoomEventCacheUpdateSender,
    },
};
use super::{
    super::{
        EventsOrigin, Result,
        states::{CacheStateLock, StateLockWriteGuard, selectors::RoomStateSelector},
    },
    TimelineVectorDiffs,
    event_linked_chunk::sort_positions_descending,
    pagination::SharedPaginationStatus,
    read_receipts::MaybeReceiptEventContent,
    subscriber::{AutoShrinkMessage, Subscriber},
};
use crate::room::WeakRoom;

/// A callback to fire when a batch of events has been persisted.
#[cfg(target_family = "wasm")]
pub(in super::super) type OnBatchPersisted =
    Arc<dyn for<'a> Fn(Vec<&'a Event>) -> BoxFuture<'a, ()>>;
#[cfg(not(target_family = "wasm"))]
pub(in super::super) type OnBatchPersisted =
    Arc<dyn for<'a> Fn(Vec<&'a Event>) -> BoxFuture<'a, ()> + Send + Sync>;

/// The outcome of [`RoomEventCache::rfind_map_event_until_gap_by`].
#[derive(Debug)]
pub(crate) enum RFindMapOutcome<O> {
    /// An event matched the predicate.
    Found(O),

    /// No event matched before a gap: there may be more events to fetch.
    ReachedGap,

    /// No event matched, all the way to the start of the room.
    ReachedStart,
}

/// A subset of an event cache, for a room.
///
/// Cloning is shallow, and thus is cheap to do.
#[derive(Clone)]
pub struct RoomEventCache {
    inner: Arc<RoomEventCacheInner>,
}

impl fmt::Debug for RoomEventCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RoomEventCache").finish_non_exhaustive()
    }
}

impl RoomEventCache {
    /// Create a new [`RoomEventCache`] using the given room and store.
    pub(super) fn new(
        room_id: OwnedRoomId,
        weak_room: WeakRoom,
        own_user_id: OwnedUserId,
        state: CacheStateLock<RoomStateSelector>,
        shared_pagination_status: SharedObservable<SharedPaginationStatus>,
        auto_shrink_sender: mpsc::Sender<AutoShrinkMessage>,
        update_sender: RoomEventCacheUpdateSender,
    ) -> Self {
        Self {
            inner: Arc::new(RoomEventCacheInner {
                room_id,
                weak_room,
                own_user_id,
                state,
                update_sender,
                pagination_batch_token_notifier: Notify::new(),
                auto_shrink_sender,
                shared_pagination_status,
            }),
        }
    }

    /// Get the room ID for this [`RoomEventCache`].
    pub fn room_id(&self) -> &RoomId {
        &self.inner.room_id
    }

    /// Get the owner of this [`RoomEventCache`].
    pub(super) fn own_user_id(&self) -> &OwnedUserId {
        &self.inner.own_user_id
    }

    /// Get the weak room of this [`RoomEventCache`].
    pub(super) fn weak_room(&self) -> &WeakRoom {
        &self.inner.weak_room
    }

    /// Read all current events.
    ///
    /// Use [`RoomEventCache::subscribe`] to get all current events, plus a
    /// subscriber.
    pub async fn events(&self) -> Result<Vec<Event>> {
        let state = self.inner.state.read().await?;

        Ok(state.room_linked_chunk().events().map(|(_position, item)| item.clone()).collect())
    }

    /// Subscribe to this room updates, after getting the initial list of
    /// events.
    ///
    /// Use [`RoomEventCache::events`] to get all current events without the
    /// subscriber. Creating, and especially dropping, a [`Subscriber`] isn't
    /// free, as it triggers side-effects.
    pub async fn subscribe(&self) -> Result<(Vec<Event>, Subscriber<RoomEventCacheUpdate>)> {
        let state = self.inner.state.read().await?;
        let events =
            state.room_linked_chunk().events().map(|(_position, item)| item.clone()).collect();

        let subscribers_handle = state.subscribers_handle();

        let subscriber = Subscriber::new(
            self.inner.update_sender.new_room_receiver(),
            AutoShrinkMessage::Room { room_id: self.inner.room_id.clone() },
            self.inner.auto_shrink_sender.clone(),
            subscribers_handle,
        );

        trace!("added a room event cache subscriber; new count: {}", subscribers_handle.count());

        Ok((events, subscriber))
    }

    /// Return a [`RoomPagination`] type useful for running back-pagination
    /// queries in the current room.
    pub fn pagination(&self) -> RoomPagination {
        RoomPagination::new(self.inner.clone())
    }

    /// Try to find a single event in this room, starting from the most recent
    /// event.
    ///
    /// The `predicate` receives the current event as its single argument.
    ///
    /// **Warning**! It looks into the loaded events from the in-memory linked
    /// chunk **only**. It doesn't look inside the storage.
    pub async fn rfind_map_event_in_memory_by<O, P>(&self, predicate: P) -> Result<Option<O>>
    where
        P: FnMut(&Event) -> Option<O>,
    {
        Ok(self.inner.state.read().await?.rfind_map_event_in_memory_by(predicate))
    }

    /// Try to find a single event in this room, starting from the most recent
    /// event, and carrying on in the storage until a gap or the start of the
    /// room.
    ///
    /// Contrary to [`Self::rfind_map_event_in_memory_by`], it also reads the
    /// stored chunks preceding the in-memory ones.
    pub(crate) async fn rfind_map_event_until_gap_by<O, P>(
        &self,
        predicate: P,
    ) -> Result<RFindMapOutcome<O>>
    where
        P: FnMut(&Event) -> Option<O>,
    {
        self.inner.state.read().await?.rfind_map_event_until_gap_by(predicate).await
    }

    /// Try to find an event by ID in this room.
    ///
    /// It starts by looking into loaded events before looking inside the
    /// storage.
    pub async fn find_event(&self, event_id: &EventId) -> Result<Option<Event>> {
        Ok(self
            .inner
            .state
            .read()
            .await?
            .find_event(event_id)
            .await
            .ok()
            .flatten()
            .map(|(_loc, event)| event))
    }

    /// Try to find an event by ID in this room, along with its related events.
    ///
    /// You can filter which types of related events to retrieve using `filter`.
    /// `None` will retrieve related events of any type.
    ///
    /// The related events are sorted like this:
    ///
    /// - events saved out-of-band (with `RoomEventCache::save_events`) will be
    ///   located at the beginning of the array.
    /// - events present in the linked chunk (be it in memory or in the storage)
    ///   will be sorted according to their ordering in the linked chunk.
    pub async fn find_event_with_relations(
        &self,
        event_id: &EventId,
        filter: Option<Vec<RelationType>>,
    ) -> Result<Option<(Event, Vec<Event>)>> {
        // Search in all loaded or stored events.
        Ok(self
            .inner
            .state
            .read()
            .await?
            .find_event_with_relations(event_id, filter)
            .await
            .ok()
            .flatten())
    }

    /// Try to find the related events for an event by ID in this room.
    ///
    /// You can filter which types of related events to retrieve using `filter`.
    /// `None` will retrieve related events of any type.
    ///
    /// The related events are sorted like this:
    ///
    /// - events saved out-of-band (with `RoomEventCache::save_events`) will be
    ///   located at the beginning of the array.
    /// - events present in the linked chunk (be it in memory or in the storage)
    ///   will be sorted according to their ordering in the linked chunk.
    pub async fn find_event_relations(
        &self,
        event_id: &EventId,
        filter: Option<Vec<RelationType>>,
    ) -> Result<Vec<Event>> {
        // Search in all loaded or stored events.
        self.inner.state.read().await?.find_event_relations(event_id, filter.clone()).await
    }

    /// Return a reference to the state.
    pub(in super::super) fn state(&self) -> &CacheStateLock<RoomStateSelector> {
        &self.inner.state
    }

    /// Handle an update from a joined room.
    #[instrument(skip_all, fields(room_id = %self.room_id()))]
    pub(super) async fn handle_joined_room_update(
        &self,
        timeline: Timeline,
        read_receipts: MaybeReceiptEventContent,
        account_data: Vec<Raw<AnyRoomAccountDataEvent>>,
        ambiguity_changes: BTreeMap<OwnedEventId, AmbiguityChange>,
        avatar_changes: Option<BTreeMap<OwnedUserId, Option<OwnedMxcUri>>>,
    ) -> Result<()> {
        self.inner
            .handle_timeline(timeline, read_receipts, ambiguity_changes, avatar_changes)
            .await?;
        self.inner.handle_account_data(account_data);

        Ok(())
    }

    /// Handle an update from a left room.
    #[instrument(skip_all, fields(room_id = %self.room_id()))]
    pub(super) async fn handle_left_room_update(
        &self,
        timeline: Timeline,
        ambiguity_changes: BTreeMap<OwnedEventId, AmbiguityChange>,
    ) -> Result<()> {
        self.inner
            .handle_timeline(timeline, MaybeReceiptEventContent::none(), ambiguity_changes, None)
            .await?;

        Ok(())
    }

    pub(in super::super) fn update_thread_summary(
        &self,
        thread_id: &EventId,
        new_thread_summary: ThreadSummary,
    ) -> Result<()> {
        // Nothing to do here apart of sending an update. The `ThreadSummary` is
        // stored inside `ThreadInfo` already, this cache doesn't need
        // to hold it.
        self.inner.update_sender.send(
            RoomEventCacheUpdate::UpdateThreadSummary {
                thread_root: thread_id.to_owned(),
                thread_summary: new_thread_summary,
            },
            Some(RoomEventCacheGenericUpdate { room_id: self.inner.room_id.clone() }),
        );

        Ok(())
    }

    /// Get a reference to the [`RoomEventCacheUpdateSender`].
    pub(in super::super) fn update_sender(&self) -> &RoomEventCacheUpdateSender {
        &self.inner.update_sender
    }

    /// Handle a single event from the `SendQueue`.
    pub(crate) async fn insert_sent_event_from_send_queue(&self, event: Event) -> Result<()> {
        self.inner.insert_sent_event_from_send_queue(event).await
    }

    /// Return a nice debug string (a vector of lines) for the linked chunk of
    /// events for this room.
    pub async fn debug_string(&self) -> Vec<String> {
        match self.inner.state.read().await {
            Ok(read_guard) => read_guard.room_linked_chunk().debug_string(),
            Err(err) => {
                warn!(?err, "Failed to obtain the read guard for the `RoomEventCache`");

                vec![]
            }
        }
    }
}

/// The (non-cloneable) details of the `RoomEventCache`.
pub(super) struct RoomEventCacheInner {
    /// The room id for this room.
    room_id: OwnedRoomId,

    weak_room: WeakRoom,

    /// The user's own user id.
    own_user_id: OwnedUserId,

    /// State for this room's cache.
    state: CacheStateLock<RoomStateSelector>,

    /// A notifier that we received a new pagination token.
    pagination_batch_token_notifier: Notify,

    shared_pagination_status: SharedObservable<SharedPaginationStatus>,

    /// Sender to the auto-shrink channel.
    ///
    /// See doc comment around [`EventCache::auto_shrink_linked_chunk_task`] for
    /// more details.
    auto_shrink_sender: mpsc::Sender<AutoShrinkMessage>,

    /// Update sender for this room.
    update_sender: RoomEventCacheUpdateSender,
}

impl RoomEventCacheInner {
    fn handle_account_data(&self, account_data: Vec<Raw<AnyRoomAccountDataEvent>>) {
        if account_data.is_empty() {
            return;
        }

        let mut handled_read_marker = false;

        trace!("Handling account data");

        for raw_event in account_data {
            match raw_event.deserialize() {
                Ok(AnyRoomAccountDataEvent::FullyRead(ev)) => {
                    // If duplicated, do not forward read marker multiple times
                    // to avoid clutter the update channel.
                    if handled_read_marker {
                        continue;
                    }

                    handled_read_marker = true;

                    // Propagate to observers. (We ignore the error if there
                    // aren't any.)
                    self.update_sender.send(
                        RoomEventCacheUpdate::MoveReadMarkerTo { event_id: ev.content.event_id },
                        None,
                    );
                }

                Ok(_) => {
                    // We're not interested in other room account data updates,
                    // at this point.
                }

                Err(e) => {
                    let event_type = raw_event.get_field::<String>("type").ok().flatten();
                    warn!(event_type, "Failed to deserialize account data: {e}");
                }
            }
        }
    }

    /// Handle a [`Timeline`], i.e. new events received by a sync for this room.
    async fn handle_timeline(
        &self,
        timeline: Timeline,
        read_receipts: MaybeReceiptEventContent,
        ambiguity_changes: BTreeMap<OwnedEventId, AmbiguityChange>,
        avatar_changes: Option<BTreeMap<OwnedUserId, Option<OwnedMxcUri>>>,
    ) -> Result<()> {
        self.handle_timeline_inner(
            self.state.write().await?,
            timeline,
            read_receipts,
            ambiguity_changes,
            avatar_changes,
            false,
        )
        .await
    }

    /// Handle a single event from the `SendQueue`.
    ///
    /// The event is inserted if and only if the cache is not empty.
    async fn insert_sent_event_from_send_queue(&self, event: Event) -> Result<()> {
        let state = self.state.write().await?;

        // Insert the event if the room is not empty, otherwise it can break the
        // pagination logic when detecting the start of the timeline because no
        // gap can be inserted properly: it is impossible to compute a
        // `prev_batch` token here.
        if state.room_linked_chunk().events().next().is_some() {
            // The sync can be faster than the response to the send request.
            // Then the event is already where it belongs. Inserting it again
            // would move it after the events that came with or after it.
            if let Some(event_id) = event.event_id()
                && state.contains_event(event_id).await?
            {
                return Ok(());
            }

            return self
                .handle_timeline_inner(
                    state,
                    Timeline { limited: false, prev_batch: None, events: vec![event] },
                    MaybeReceiptEventContent::none(),
                    BTreeMap::new(),
                    None,
                    true,
                )
                .await;
        }

        Ok(())
    }

    async fn handle_timeline_inner(
        &self,
        mut state: StateLockWriteGuard<'_, RoomEventCacheState>,
        timeline: Timeline,
        read_receipts: MaybeReceiptEventContent,
        ambiguity_changes: BTreeMap<OwnedEventId, AmbiguityChange>,
        avatar_changes: Option<BTreeMap<OwnedUserId, Option<OwnedMxcUri>>>,
        is_sent_event: bool,
    ) -> Result<()> {
        if timeline.events.is_empty()
            && timeline.prev_batch.is_none()
            && read_receipts.is_none()
            && ambiguity_changes.is_empty()
            && avatar_changes.as_ref().is_none_or(|avatars| avatars.is_empty())
        {
            return Ok(());
        }

        trace!("adding new events");

        let (stored_prev_batch_token, timeline_event_diffs) =
            state.handle_sync(timeline, &read_receipts, is_sent_event).await?;

        // Now that all events have been added, we can trigger the
        // `pagination_token_notifier`.
        if stored_prev_batch_token {
            self.pagination_batch_token_notifier.notify_one();
        }

        // The order matters here: first send the timeline event diffs, then
        // only the related events (read receipts, etc.).
        //
        // The lock on the state is still held, so that observers receive the
        // updates in the order in which the events have changed.
        if !timeline_event_diffs.is_empty() {
            self.update_sender.send(
                RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs {
                    diffs: timeline_event_diffs,
                    origin: EventsOrigin::Sync,
                }),
                Some(RoomEventCacheGenericUpdate { room_id: self.room_id.clone() }),
            );
        }

        if let Some(read_receipts) = read_receipts.into_inner() {
            self.update_sender
                .send(RoomEventCacheUpdate::AddReadReceiptEvent { event: read_receipts }, None);
        }

        if !ambiguity_changes.is_empty() || avatar_changes.as_ref().is_some_and(|c| !c.is_empty()) {
            self.update_sender.send(
                RoomEventCacheUpdate::UpdateMembers { ambiguity_changes, avatar_changes },
                None,
            );
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use matrix_sdk_base::{RoomState, event_cache::Event};
    use matrix_sdk_test::{async_test, event_factory::EventFactory};
    use ruma::{
        RoomId, event_id,
        events::{relation::RelationType, room::message::RoomMessageEventContentWithoutRelation},
        room_id, user_id,
    };

    use crate::test_utils::logged_in_client;

    #[async_test]
    async fn test_find_event_by_id_with_edit_relation() {
        let original_id = event_id!("$original");
        let related_id = event_id!("$related");
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        assert_relations(
            room_id,
            f.text_msg("Original event").event_id(original_id).into(),
            f.text_msg("* An edited event")
                .edit(
                    original_id,
                    RoomMessageEventContentWithoutRelation::text_plain("And edited event"),
                )
                .event_id(related_id)
                .into(),
            f,
        )
        .await;
    }

    #[async_test]
    async fn test_find_event_by_id_with_thread_reply_relation() {
        let original_id = event_id!("$original");
        let related_id = event_id!("$related");
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        assert_relations(
            room_id,
            f.text_msg("Original event").event_id(original_id).into(),
            f.text_msg("A reply").in_thread(original_id, related_id).event_id(related_id).into(),
            f,
        )
        .await;
    }

    #[async_test]
    async fn test_find_event_by_id_with_reaction_relation() {
        let original_id = event_id!("$original");
        let related_id = event_id!("$related");
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        assert_relations(
            room_id,
            f.text_msg("Original event").event_id(original_id).into(),
            f.reaction(original_id, ":D").event_id(related_id).into(),
            f,
        )
        .await;
    }

    #[async_test]
    async fn test_find_event_by_id_with_poll_response_relation() {
        let original_id = event_id!("$original");
        let related_id = event_id!("$related");
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        assert_relations(
            room_id,
            f.poll_start("Poll start event", "A poll question", vec!["An answer"])
                .event_id(original_id)
                .into(),
            f.poll_response(vec!["1"], original_id).event_id(related_id).into(),
            f,
        )
        .await;
    }

    #[async_test]
    async fn test_find_event_by_id_with_poll_end_relation() {
        let original_id = event_id!("$original");
        let related_id = event_id!("$related");
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        assert_relations(
            room_id,
            f.poll_start("Poll start event", "A poll question", vec!["An answer"])
                .event_id(original_id)
                .into(),
            f.poll_end("Poll ended", original_id).event_id(related_id).into(),
            f,
        )
        .await;
    }

    #[async_test]
    async fn test_find_event_by_id_with_filtered_relationships() {
        let original_id = event_id!("$original");
        let related_id = event_id!("$related");
        let associated_related_id = event_id!("$recursive_related");
        let room_id = room_id!("!galette:saucisse.bzh");
        let event_factory = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        let original_event = event_factory.text_msg("Original event").event_id(original_id).into();
        let related_event = event_factory
            .text_msg("* Edited event")
            .edit(original_id, RoomMessageEventContentWithoutRelation::text_plain("Edited event"))
            .event_id(related_id)
            .into();
        let associated_related_event =
            event_factory.reaction(related_id, "🤡").event_id(associated_related_id).into();

        let client = logged_in_client(None).await;

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room_id).await.unwrap();

        {
            let mut state = room_event_cache.inner.state.write().await.unwrap();

            // Save the original event.
            state.save_events([original_event]).await.unwrap();

            // Save the related event.
            state.save_events([related_event]).await.unwrap();

            // Save the associated related event, which redacts the related
            // event.
            state.save_events([associated_related_event]).await.unwrap();
        }

        let filter = Some(vec![RelationType::Replacement]);
        let (event, related_events) = room_event_cache
            .find_event_with_relations(original_id, filter)
            .await
            .expect("Failed to find the event with relations")
            .expect("Event has no relation");
        // Fetched event is the right one.
        let cached_event_id = event.event_id().unwrap();
        assert_eq!(cached_event_id, original_id);

        // There's only the edit event (an edit event can't have its own edit
        // event).
        assert_eq!(related_events.len(), 1);

        let related_event_id = related_events[0].event_id().unwrap();
        assert_eq!(related_event_id, related_id);

        // Now we'll filter threads instead, there should be no related events
        let filter = Some(vec![RelationType::Thread]);
        let (event, related_events) = room_event_cache
            .find_event_with_relations(original_id, filter)
            .await
            .expect("Failed to find the event with relations")
            .expect("Event has no relation");

        // Fetched event is the right one.
        let cached_event_id = event.event_id().unwrap();
        assert_eq!(cached_event_id, original_id);
        // No Thread related events found
        assert!(related_events.is_empty());
    }

    #[async_test]
    async fn test_find_event_by_id_with_recursive_relation() {
        let original_id = event_id!("$original");
        let related_id = event_id!("$related");
        let associated_related_id = event_id!("$recursive_related");
        let room_id = room_id!("!galette:saucisse.bzh");
        let event_factory = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        let original_event = event_factory.text_msg("Original event").event_id(original_id).into();
        let related_event = event_factory
            .text_msg("* Edited event")
            .edit(original_id, RoomMessageEventContentWithoutRelation::text_plain("Edited event"))
            .event_id(related_id)
            .into();
        let associated_related_event =
            event_factory.reaction(related_id, "👍").event_id(associated_related_id).into();

        let client = logged_in_client(None).await;

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room_id).await.unwrap();

        {
            let mut state = room_event_cache.inner.state.write().await.unwrap();

            // Save the original event.
            state.save_events([original_event]).await.unwrap();

            // Save the related event.
            state.save_events([related_event]).await.unwrap();

            // Save the associated related event, which redacts the related
            // event.
            state.save_events([associated_related_event]).await.unwrap();
        }

        let (event, related_events) = room_event_cache
            .find_event_with_relations(original_id, None)
            .await
            .expect("Failed to find the event with relations")
            .expect("Event has no relation");
        // Fetched event is the right one.
        let cached_event_id = event.event_id().unwrap();
        assert_eq!(cached_event_id, original_id);

        // There are both the related id and the associatively related id
        assert_eq!(related_events.len(), 2);

        let related_event_id = related_events[0].event_id().unwrap();
        assert_eq!(related_event_id, related_id);
        let related_event_id = related_events[1].event_id().unwrap();
        assert_eq!(related_event_id, associated_related_id);
    }

    async fn assert_relations(
        room_id: &RoomId,
        original_event: Event,
        related_event: Event,
        event_factory: EventFactory,
    ) {
        let client = logged_in_client(None).await;

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let (room_event_cache, _drop_handles) =
            client.event_cache().unwrap().room(room_id).await.unwrap();

        let original_event_id = original_event.event_id().unwrap().to_owned();
        let related_id = related_event.event_id().unwrap().to_owned();

        {
            let mut state = room_event_cache.inner.state.write().await.unwrap();

            // Save the original event.
            state.save_events([original_event]).await.unwrap();

            // Save an unrelated event to check it's not in the related events
            // list.
            let unrelated_id = event_id!("$2");
            state
                .save_events([event_factory
                    .text_msg("An unrelated event")
                    .event_id(unrelated_id)
                    .into()])
                .await
                .unwrap();

            // Save the related event.
            state.save_events([related_event]).await.unwrap();
        }

        let (event, related_events) = room_event_cache
            .find_event_with_relations(&original_event_id, None)
            .await
            .expect("Failed to find the event with relations")
            .expect("Event has no relation");
        // Fetched event is the right one.
        let cached_event_id = event.event_id().unwrap();
        assert_eq!(cached_event_id, original_event_id);

        // There is only the actually related event in the related ones
        let related_event_id = related_events[0].event_id().unwrap();
        assert_eq!(related_event_id, related_id);
    }
}

#[cfg(all(test, not(target_family = "wasm")))] // This uses the cross-process lock, so needs time support.
mod timed_tests {
    use std::{
        ops::Not,
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
    };

    use assert_matches::assert_matches;
    use eyeball::SharedObservable;
    use eyeball_im::{Vector, VectorDiff};
    use futures_util::FutureExt;
    use matrix_sdk_base::{
        RoomState,
        event_cache::{
            Event, Gap,
            store::{EventCacheStore as _, MemoryStore},
        },
        linked_chunk::{
            ChunkContent, ChunkIdentifier, LinkedChunkId, Position, Update,
            lazy_loader::from_all_chunks,
        },
        store::StoreConfig,
        sync::Timeline,
    };
    use matrix_sdk_common::{
        SendOutsideWasm, SyncOutsideWasm, cross_process_lock::CrossProcessLockConfig,
    };
    use matrix_sdk_test::{ALICE, BOB, User, async_test, event_factory::EventFactory};
    use ruma::{
        EventId, UserId, event_id,
        events::{
            AnySyncMessageLikeEvent, AnySyncTimelineEvent,
            room::message::RedactedRoomMessageEventContent,
        },
        room_id,
        serde::Raw,
        user_id,
    };
    use serde_json::json;
    use strass::assert_let;
    use tokio::task::yield_now;

    use super::{
        super::{
            super::{EventCacheDropHandles, Result, TimelineVectorDiffs},
            pagination::{
                BackPaginationOutcome, LoadMoreEventsBackwardsOutcome, PaginatedCache, Pagination,
                PaginationStatus, SharedPaginationStatus,
            },
        },
        MaybeReceiptEventContent, RoomEventCache, RoomEventCacheGenericUpdate, RoomEventCacheInner,
        RoomEventCacheUpdate,
    };
    use crate::{
        Client, assert_let_timeout,
        test_utils::{
            client::MockClientBuilder,
            mocks::{MatrixMockServer, RoomMessagesResponseTemplate},
        },
    };

    #[async_test]
    async fn test_write_to_storage() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let event_id_0 = event_id!("$ev0");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        let event_cache_store = Arc::new(MemoryStore::new());

        let client = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("hodor"))
                        .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        let event_cache = client.event_cache().unwrap();

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        // Propagate an update for a message and a prev-batch token.
        let timeline = Timeline {
            limited: true,
            prev_batch: Some("raclette".to_owned()),
            events: vec![f.text_msg("hey yo").event_id(event_id_0).into_event()],
        };

        room_event_cache
            .handle_joined_room_update(
                timeline,
                MaybeReceiptEventContent::none(),
                Default::default(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();

        // Just checking the generic update is correct.
        assert_matches!(
            generic_stream.recv().await,
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) => {
                assert_eq!(expected_room_id, room_id);
            }
        );
        assert!(generic_stream.is_empty());

        // Check the storage.
        let linked_chunk = from_all_chunks::<3, _, _>(
            event_cache_store.load_all_chunks(LinkedChunkId::Room(room_id)).await.unwrap(),
        )
        .unwrap()
        .unwrap();

        assert_eq!(linked_chunk.chunks().count(), 2);

        let mut chunks = linked_chunk.chunks();

        // We start with the gap.
        assert_matches!(chunks.next().unwrap().content(), ChunkContent::Gap(gap) => {
            assert_eq!(gap.token, "raclette");
        });

        // Then we have the stored event.
        assert_matches!(chunks.next().unwrap().content(), ChunkContent::Items(events) => {
            assert_eq!(events.len(), 1);
            assert_eq!(events[0].event_id(), Some(event_id_0));
        });

        // That's all, folks!
        assert!(chunks.next().is_none());
    }

    #[async_test]
    async fn test_write_to_storage_strips_bundled_relations() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        let event_cache_store = Arc::new(MemoryStore::new());

        let client = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("hodor"))
                        .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        let event_cache = client.event_cache().unwrap();

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        // Propagate an update for a message with bundled relations.
        let ev = f
            .text_msg("hey yo")
            .sender(*ALICE)
            .with_bundled_edit(f.text_msg("Hello, Kind Sir").sender(*ALICE))
            .into_event();

        let timeline = Timeline { limited: false, prev_batch: None, events: vec![ev] };

        room_event_cache
            .handle_joined_room_update(
                timeline,
                MaybeReceiptEventContent::none(),
                Default::default(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();

        // Just checking the generic update is correct.
        assert_matches!(
            generic_stream.recv().await,
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) => {
                assert_eq!(expected_room_id, room_id);
            }
        );
        assert!(generic_stream.is_empty());

        // The in-memory linked chunk keeps the bundled relation.
        {
            let events = room_event_cache.events().await.unwrap();

            assert_eq!(events.len(), 1);

            let ev = events[0].raw().deserialize().unwrap();
            assert_let!(
                AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(msg)) = ev
            );

            let original = msg.as_original().unwrap();
            assert_eq!(original.content.body(), "hey yo");
            assert!(original.unsigned.relations.replace.is_some());
        }

        // The one in storage does not.
        let linked_chunk = from_all_chunks::<3, _, _>(
            event_cache_store.load_all_chunks(LinkedChunkId::Room(room_id)).await.unwrap(),
        )
        .unwrap()
        .unwrap();

        assert_eq!(linked_chunk.chunks().count(), 1);

        let mut chunks = linked_chunk.chunks();
        assert_matches!(chunks.next().unwrap().content(), ChunkContent::Items(events) => {
            assert_eq!(events.len(), 1);

            let ev = events[0].raw().deserialize().unwrap();
            assert_let!(AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(msg)) = ev);

            let original = msg.as_original().unwrap();
            assert_eq!(original.content.body(), "hey yo");
            assert!(original.unsigned.relations.replace.is_none());
        });

        // That's all, folks!
        assert!(chunks.next().is_none());
    }

    #[async_test]
    async fn test_clear() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        let event_id1 = event_id!("$1");
        let event_id2 = event_id!("$2");

        let ev1 = f.text_msg("hello world").event_id(event_id1).into_event();
        let ev2 = f.text_msg("how's it going").event_id(event_id2).into_event();

        // Prefill the store with some data.
        let event_cache_store = Arc::new(MemoryStore::new());
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    // An empty items chunk.
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    // A gap chunk.
                    Update::NewGapChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        // Chunk IDs aren't supposed to be ordered, so use a random value here.
                        new: ChunkIdentifier::new(42),
                        next: None,
                        gap: Gap { token: "comté".to_owned() },
                    },
                    // Another items chunk, non-empty this time.
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(42)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![ev1.clone()],
                    },
                    // And another items chunk, non-empty again.
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(1)),
                        new: ChunkIdentifier::new(2),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(2), 0),
                        items: vec![ev2.clone()],
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("hodor"))
                        .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        let event_cache = client.event_cache().unwrap();

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let (items, mut stream) = room_event_cache.subscribe().await.unwrap();
        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        // The room knows about all cached events.
        {
            assert!(room_event_cache.find_event(event_id1).await.unwrap().is_some());
            assert!(room_event_cache.find_event(event_id2).await.unwrap().is_some());
        }

        // But only part of events are loaded from the store
        {
            // The room must contain only one event because only one chunk has
            // been loaded.
            assert_eq!(items.len(), 1);
            assert_eq!(items[0].event_id().unwrap(), event_id2);

            assert!(stream.is_empty());
        }

        // Let's load more chunks to load all events.
        {
            room_event_cache.pagination().run_backwards_once(20).await.unwrap();

            assert_let_timeout!(
                Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                    stream.recv()
            );
            assert_eq!(diffs.len(), 1);
            assert_matches!(&diffs[0], VectorDiff::Insert { index: 0, value: event } => {
                // Here you are `event_id1`!
                assert_eq!(event.event_id().unwrap(), event_id1);
            });

            assert!(stream.is_empty());

            assert_let_timeout!(
                Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) =
                    generic_stream.recv()
            );
            assert_eq!(room_id, expected_room_id);
            assert!(generic_stream.is_empty());
        }

        // After clearing,…
        event_cache.clear_all_rooms().await.unwrap();

        //… we get an update that the content has been cleared.
        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                stream.recv()
        );
        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Clear = &diffs[0]);

        // … same with a generic update.
        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: received_room_id }) = generic_stream.recv()
        );
        assert_eq!(received_room_id, room_id);
        assert!(generic_stream.is_empty());

        // Events are forgotten by the event cache, after clearing a room.
        assert!(room_event_cache.find_event(event_id1).await.unwrap().is_none());

        // And their presence in a linked chunk is forgotten.
        let items = room_event_cache.events().await.unwrap();
        assert!(items.is_empty());

        // The event cache store is fully empty.
        assert!(
            event_cache_store
                .load_all_chunks(LinkedChunkId::Room(room_id))
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[async_test]
    async fn test_load_from_storage() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));

        let event_id1 = event_id!("$1");
        let event_id2 = event_id!("$2");

        let ev1 = f.text_msg("hello world").sender(*ALICE).event_id(event_id1).into_event();
        let ev2 = f.text_msg("how's it going").sender(*BOB).event_id(event_id2).into_event();

        // Prefill the store with some data.
        let event_cache_store = Arc::new(MemoryStore::new());
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    // An empty items chunk.
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    // A gap chunk.
                    Update::NewGapChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        // Chunk IDs aren't supposed to be ordered, so use a random value here.
                        new: ChunkIdentifier::new(42),
                        next: None,
                        gap: Gap { token: "cheddar".to_owned() },
                    },
                    // Another items chunk, non-empty this time.
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(42)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![ev1.clone()],
                    },
                    // And another items chunk, non-empty again.
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(1)),
                        new: ChunkIdentifier::new(2),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(2), 0),
                        items: vec![ev2.clone()],
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("hodor"))
                        .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        let event_cache = client.event_cache().unwrap();

        // Let's check whether the generic updates are received for the
        // initialisation.
        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        // The room event cache has been loaded. A generic update must have been
        // triggered.
        assert_matches!(
            generic_stream.recv().await,
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) => {
                assert_eq!(room_id, expected_room_id);
            }
        );
        assert!(generic_stream.is_empty());

        let (items, mut stream) = room_event_cache.subscribe().await.unwrap();

        // The initial items contain one event because only the last chunk is
        // loaded by default.
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].event_id().unwrap(), event_id2);
        assert!(stream.is_empty());

        // The event cache knows only all events though, even if they aren't
        // loaded.
        assert!(room_event_cache.find_event(event_id1).await.unwrap().is_some());
        assert!(room_event_cache.find_event(event_id2).await.unwrap().is_some());

        // Let's paginate to load more events.
        room_event_cache.pagination().run_backwards_once(20).await.unwrap();

        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                stream.recv()
        );
        assert_eq!(diffs.len(), 1);
        assert_matches!(&diffs[0], VectorDiff::Insert { index: 0, value: event } => {
            assert_eq!(event.event_id().unwrap(), event_id1);
        });

        assert!(stream.is_empty());

        // A generic update is triggered too.
        assert_matches!(
            generic_stream.recv().await,
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) => {
                assert_eq!(expected_room_id, room_id);
            }
        );
        assert!(generic_stream.is_empty());

        // A new update with one of these events leads to deduplication.
        let timeline = Timeline { limited: false, prev_batch: None, events: vec![ev2] };

        room_event_cache
            .handle_joined_room_update(
                timeline,
                MaybeReceiptEventContent::none(),
                Default::default(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();

        // Just checking the generic update is correct. There is a duplicate
        // event, so no generic changes whatsoever!
        assert!(generic_stream.recv().now_or_never().is_none());

        // The stream doesn't report these changes _yet_. Use the items vector
        // given when subscribing, to check that the items correspond to their
        // new positions. The duplicated item is removed (so it's not the first
        // element anymore), and it's added to the back of the list.
        let items = room_event_cache.events().await.unwrap();
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].event_id().unwrap(), event_id1);
        assert_eq!(items[1].event_id().unwrap(), event_id2);
    }

    #[async_test]
    async fn test_load_from_storage_resilient_to_failure() {
        let room_id = room_id!("!fondue:patate.ch");

        let event = EventFactory::new()
            .room(room_id)
            .sender(user_id!("@ben:saucisse.bzh"))
            .text_msg("foo")
            .event_id(event_id!("$42"))
            .into_event();

        // Prefill the store with invalid data: two chunks that form a cycle.
        let event_cache_store = Arc::new(MemoryStore::new());
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: vec![event],
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: Some(ChunkIdentifier::new(0)),
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("holder"))
                        .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let event_cache = client.event_cache().unwrap();

        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let items = room_event_cache.events().await.unwrap();

        // Because the persisted content was invalid, the room store is reset:
        // there are no events in the cache.
        assert!(items.is_empty());

        // Storage doesn't contain anything. It would also be valid that it
        // contains a single initial empty items chunk.
        let raw_chunks =
            event_cache_store.load_all_chunks(LinkedChunkId::Room(room_id)).await.unwrap();
        assert!(raw_chunks.is_empty());
    }

    #[async_test]
    async fn test_no_useless_gaps() {
        let room_id = room_id!("!galette:saucisse.bzh");

        let client = MockClientBuilder::new(None).build().await;

        let event_cache = client.event_cache().unwrap();

        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();
        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        let f = EventFactory::new().room(room_id).sender(*ALICE);

        // Propagate an update including a limited timeline with one message and
        // a prev-batch token.
        room_event_cache
            .handle_joined_room_update(
                Timeline {
                    limited: true,
                    prev_batch: Some("raclette".to_owned()),
                    events: vec![f.text_msg("hey yo").into_event()],
                },
                MaybeReceiptEventContent::none(),
                Default::default(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();

        // Just checking the generic update is correct.
        assert_matches!(
            generic_stream.recv().await,
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) => {
                assert_eq!(expected_room_id, room_id);
            }
        );
        assert!(generic_stream.is_empty());

        {
            let state = room_event_cache.inner.state.read().await.unwrap();

            let mut num_gaps = 0;
            let mut num_events = 0;

            for c in state.room_linked_chunk().chunks() {
                match c.content() {
                    ChunkContent::Items(items) => num_events += items.len(),
                    ChunkContent::Gap(_) => num_gaps += 1,
                }
            }

            // The limited sync unloads the chunk, so it will appear as if there
            // are only the events.
            assert_eq!(num_gaps, 0);
            assert_eq!(num_events, 1);
        }

        // But if I manually reload more of the chunk, the gap will be present.
        assert_matches!(
            room_event_cache.pagination().load_more_events_backwards().await.unwrap(),
            LoadMoreEventsBackwardsOutcome::Gap { .. }
        );

        {
            let state = room_event_cache.inner.state.read().await.unwrap();

            let mut num_gaps = 0;
            let mut num_events = 0;

            for c in state.room_linked_chunk().chunks() {
                match c.content() {
                    ChunkContent::Items(items) => num_events += items.len(),
                    ChunkContent::Gap(_) => num_gaps += 1,
                }
            }

            // The gap must have been stored.
            assert_eq!(num_gaps, 1);
            assert_eq!(num_events, 1);
        }

        // Now, propagate an update for another message, but the timeline isn't
        // limited this time.
        room_event_cache
            .handle_joined_room_update(
                Timeline {
                    limited: false,
                    prev_batch: Some("fondue".to_owned()),
                    events: vec![f.text_msg("sup").into_event()],
                },
                MaybeReceiptEventContent::none(),
                Default::default(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();

        // Just checking the generic update is correct.
        assert_matches!(
            generic_stream.recv().await,
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) => {
                assert_eq!(expected_room_id, room_id);
            }
        );
        assert!(generic_stream.is_empty());

        {
            let state = room_event_cache.inner.state.read().await.unwrap();

            let mut num_gaps = 0;
            let mut num_events = 0;

            for c in state.room_linked_chunk().chunks() {
                match c.content() {
                    ChunkContent::Items(items) => num_events += items.len(),
                    ChunkContent::Gap(gap) => {
                        assert_eq!(gap.token, "raclette");
                        num_gaps += 1;
                    }
                }
            }

            // There's only the previous gap, no new ones.
            assert_eq!(num_gaps, 1);
            assert_eq!(num_events, 2);
        }
    }

    /// Receive a sync with these events, limited if there is a prev-batch
    /// token.
    async fn sync(room_event_cache: &RoomEventCache, prev_batch: Option<&str>, events: Vec<Event>) {
        room_event_cache
            .handle_joined_room_update(
                Timeline {
                    limited: prev_batch.is_some(),
                    prev_batch: prev_batch.map(ToOwned::to_owned),
                    events,
                },
                MaybeReceiptEventContent::none(),
                Default::default(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();
    }

    /// The events of the room, as its observers and as the store have them.
    async fn event_ids(room_event_cache: &RoomEventCache) -> Vec<String> {
        let ids = |events: Vec<Event>| {
            events.iter().map(|event| event.event_id().unwrap().to_string()).collect::<Vec<_>>()
        };
        let in_memory = ids(room_event_cache.events().await.unwrap());

        // Load what the store has.
        let state = room_event_cache.inner.state.read().await.unwrap();
        let chunks = state
            .store
            .load_all_chunks(LinkedChunkId::Room(&room_event_cache.inner.room_id))
            .await
            .unwrap();
        // The store returns the chunks by identifier, so link them.
        let chunks = from_all_chunks::<128, _, _>(chunks).unwrap().unwrap();
        let in_store = chunks
            .chunks()
            .flat_map(|chunk| match chunk.content() {
                ChunkContent::Items(events) => ids(events.clone()),
                ChunkContent::Gap(_) => vec!["gap".to_owned()],
            })
            .collect::<Vec<_>>();
        assert!(in_store.ends_with(&in_memory), "{in_memory:?} in memory, {in_store:?} in store");

        in_store
    }

    #[async_test]
    async fn test_sync_keeps_the_order_of_events_from_the_send_queue() {
        let room_id = room_id!("!galette:saucisse.bzh");

        for prev_batch in [None, Some("raclette")] {
            let client = MockClientBuilder::new(None).build().await;
            let own_user_id = client.user_id().unwrap().to_owned();
            let event_cache = client.event_cache().unwrap();
            client.base_client().get_or_create_room(room_id, RoomState::Joined);
            let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

            let f = EventFactory::new().room(room_id);
            let event = |sender: &UserId, id: &str| {
                f.text_msg(id)
                    .sender(sender)
                    .event_id(<&EventId>::try_from(id).unwrap())
                    .into_event()
            };
            let mine = |id| event(&own_user_id, id);

            sync(&room_event_cache, None, vec![event(*ALICE, "$alice1")]).await;

            // The server has accepted two events of ours.
            room_event_cache.insert_sent_event_from_send_queue(mine("$mine1")).await.unwrap();
            room_event_cache.insert_sent_event_from_send_queue(mine("$mine2")).await.unwrap();

            // A sync response built before the second one was sent.
            sync(&room_event_cache, prev_batch, vec![event(*BOB, "$bob"), mine("$mine1")]).await;

            let mut expected = vec!["$alice1"];
            expected.extend(prev_batch.map(|_| "gap"));
            expected.extend(["$bob", "$mine1", "$mine2"]);
            assert_eq!(event_ids(&room_event_cache).await, expected);

            // The same, with nothing but our own event.
            room_event_cache.insert_sent_event_from_send_queue(mine("$mine3")).await.unwrap();
            sync(&room_event_cache, None, vec![mine("$mine2")]).await;
            expected.push("$mine3");
            assert_eq!(event_ids(&room_event_cache).await, expected);

            // An event of ours that the next sync doesn't mention stays where
            // it is, until its own sync comes.
            sync(&room_event_cache, None, vec![event(*BOB, "$bob2")]).await;
            sync(&room_event_cache, None, vec![mine("$mine3")]).await;
            expected.pop();
            expected.extend(["$bob2", "$mine3"]);
            assert_eq!(event_ids(&room_event_cache).await, expected);
        }
    }

    #[async_test]
    async fn test_sync_keeps_the_order_of_events_from_the_send_queue_after_unloading() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let client = MockClientBuilder::new(None).build().await;
        let own_user_id = client.user_id().unwrap().to_owned();
        let event_cache = client.event_cache().unwrap();
        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let f = EventFactory::new().room(room_id);
        let event = |sender: &UserId, id: &str| {
            f.text_msg(id).sender(sender).event_id(<&EventId>::try_from(id).unwrap()).into_event()
        };
        let mine = |id| event(&own_user_id, id);

        sync(&room_event_cache, None, vec![event(*ALICE, "$alice1")]).await;
        room_event_cache.insert_sent_event_from_send_queue(mine("$mine1")).await.unwrap();

        // `$mine1` is in the store only after this.
        sync(&room_event_cache, Some("raclette"), vec![event(*BOB, "$bob")]).await;
        assert_eq!(room_event_cache.events().await.unwrap().len(), 1);

        room_event_cache.insert_sent_event_from_send_queue(mine("$mine2")).await.unwrap();
        sync(&room_event_cache, None, vec![mine("$mine1")]).await;
        assert_eq!(
            event_ids(&room_event_cache).await,
            ["$alice1", "gap", "$bob", "$mine1", "$mine2"]
        );
    }

    #[async_test]
    async fn test_sync_does_not_move_own_events_that_were_synced() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let client = MockClientBuilder::new(None).build().await;
        let own_user_id = client.user_id().unwrap().to_owned();
        let event_cache = client.event_cache().unwrap();
        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let f = EventFactory::new().room(room_id);
        let event = |sender: &UserId, id: &str| {
            f.text_msg(id).sender(sender).event_id(<&EventId>::try_from(id).unwrap()).into_event()
        };
        let mine = |id| event(&own_user_id, id);

        sync(&room_event_cache, None, vec![event(*ALICE, "$alice1")]).await;

        // `$other` was sent before `$mine`, but not by the send queue, for
        // example from another device. Its sync is slower than the response to
        // the send request of `$mine`.
        room_event_cache.insert_sent_event_from_send_queue(mine("$mine")).await.unwrap();
        sync(&room_event_cache, None, vec![mine("$other")]).await;
        sync(&room_event_cache, None, vec![mine("$mine"), event(*BOB, "$bob")]).await;
        assert_eq!(event_ids(&room_event_cache).await, ["$alice1", "$other", "$mine", "$bob"]);
        let room = client.get_room(room_id).unwrap();
        assert_eq!(room.num_unread_messages(), 1);

        // `$mine2` is in the gap of a limited sync, thus older than `$bob2`.
        room_event_cache.insert_sent_event_from_send_queue(mine("$mine2")).await.unwrap();
        sync(&room_event_cache, Some("raclette"), vec![event(*BOB, "$bob2")]).await;
        room_event_cache.insert_sent_event_from_send_queue(mine("$mine3")).await.unwrap();
        sync(&room_event_cache, None, vec![mine("$mine3")]).await;
        assert_eq!(
            event_ids(&room_event_cache).await,
            ["$alice1", "$other", "$mine", "$bob", "$mine2", "gap", "$bob2", "$mine3"]
        );
    }

    #[async_test]
    async fn test_pagination_moves_a_sent_event_that_the_sync_has_skipped() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let server = MatrixMockServer::new().await;
        let client = server.client_builder().build().await;
        let own_user_id = client.user_id().unwrap().to_owned();
        let event_cache = client.event_cache().unwrap();
        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let f = EventFactory::new().room(room_id);
        let event = |sender: &UserId, id: &str| {
            f.text_msg(id).sender(sender).event_id(<&EventId>::try_from(id).unwrap()).into_event()
        };
        let mine = |id| event(&own_user_id, id);

        sync(&room_event_cache, None, vec![event(*ALICE, "$alice1"), mine("$mine1")]).await;

        // The server has accepted `$mine2`, but its response got lost. Then a
        // limited sync skips it, and the retry succeeds after that.
        sync(&room_event_cache, Some("raclette"), vec![event(*ALICE, "$alice2")]).await;
        room_event_cache.insert_sent_event_from_send_queue(mine("$mine2")).await.unwrap();
        assert_eq!(
            event_ids(&room_event_cache).await,
            ["$alice1", "$mine1", "gap", "$alice2", "$mine2"]
        );

        server
            .mock_room_messages()
            .match_from("raclette")
            .ok(RoomMessagesResponseTemplate::default().events(vec![
                f.text_msg("$mine2").sender(&own_user_id).event_id(event_id!("$mine2")),
                f.text_msg("$mine1").sender(&own_user_id).event_id(event_id!("$mine1")),
                f.text_msg("$alice1").sender(*ALICE).event_id(event_id!("$alice1")),
            ]))
            .mock_once()
            .mount()
            .await;
        room_event_cache.pagination().run_backwards_until(20).await.unwrap();

        assert_eq!(event_ids(&room_event_cache).await, ["$alice1", "$mine1", "$mine2", "$alice2"]);

        // The next sync doesn't move it again.
        sync(&room_event_cache, None, vec![event(*BOB, "$bob")]).await;
        assert_eq!(
            event_ids(&room_event_cache).await,
            ["$alice1", "$mine1", "$mine2", "$alice2", "$bob"]
        );
    }

    #[async_test]
    async fn test_pagination_moves_a_skipped_sent_event_with_its_redaction_and_timestamp() {
        let room_id = room_id!("!galette:saucisse.bzh");

        // With `$bob`, which is new, the page isn't only made of known events.
        for (redacted_in, with_new_event) in [
            ("sync", false),
            ("page", false),
            ("", false),
            ("sync", true),
            ("page", true),
            ("", true),
        ] {
            let server = MatrixMockServer::new().await;
            let client = server.client_builder().build().await;
            let own_user_id = client.user_id().unwrap().to_owned();
            let event_cache = client.event_cache().unwrap();
            client.base_client().get_or_create_room(room_id, RoomState::Joined);
            let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

            let f = EventFactory::new().room(room_id);
            let text = |sender: &UserId, id: &str| {
                f.text_msg(id).sender(sender).event_id(<&EventId>::try_from(id).unwrap())
            };
            let mine = |id| text(&own_user_id, id).into_event();

            sync(&room_event_cache, None, vec![text(*ALICE, "$alice1").into_event()]).await;

            // The sync skips `$mine1`. A later sync has `$mine2`, which was
            // sent after it.
            sync(&room_event_cache, Some("raclette"), vec![text(*ALICE, "$alice2").into_event()])
                .await;
            room_event_cache.insert_sent_event_from_send_queue(mine("$mine1")).await.unwrap();
            room_event_cache.insert_sent_event_from_send_queue(mine("$mine2")).await.unwrap();
            sync(&room_event_cache, None, vec![mine("$mine2")]).await;

            let page_event = if redacted_in == "sync" {
                let redaction = f
                    .redaction(event_id!("$mine1"))
                    .sender(*ALICE)
                    .event_id(event_id!("$redaction"));
                sync(&room_event_cache, None, vec![redaction.into_event()]).await;
                // The page is older than the redaction.
                text(&own_user_id, "$mine1").into_raw_timeline()
            } else if redacted_in == "page" {
                f.redacted(&own_user_id, RedactedRoomMessageEventContent::new())
                    .event_id(event_id!("$mine1"))
                    .into_raw_timeline()
            } else {
                text(&own_user_id, "$mine1").server_ts(1).into_raw_timeline()
            };
            let mut page = vec![page_event];
            if with_new_event {
                page.push(text(*BOB, "$bob").into_raw_timeline());
            }
            page.push(text(*ALICE, "$alice1").into_raw_timeline());
            server
                .mock_room_messages()
                .match_from("raclette")
                .ok(RoomMessagesResponseTemplate::default().events(page))
                .mock_once()
                .mount()
                .await;
            room_event_cache.pagination().run_backwards_until(20).await.unwrap();

            let mut expected = vec!["$alice1"];
            expected.extend(with_new_event.then_some("$bob"));
            expected.extend(["$mine1", "$alice2", "$mine2"]);
            if redacted_in == "sync" {
                expected.push("$redaction");
            }
            assert_eq!(event_ids(&room_event_cache).await, expected);

            let events = room_event_cache.events().await.unwrap();
            let moved = events.iter().find(|e| e.event_id() == Some(event_id!("$mine1"))).unwrap();
            let is_redacted = moved.raw().deserialize().unwrap().is_redacted();
            assert_eq!(is_redacted, !redacted_in.is_empty(), "{redacted_in}, {with_new_event}");

            if !is_redacted {
                // The send queue can't know when the server got the event.
                let server_ts = moved.raw().get_field::<u64>("origin_server_ts").unwrap();
                assert_eq!(server_ts, Some(1), "{with_new_event}");
            }
        }
    }

    #[async_test]
    async fn test_sent_event_is_not_moved_when_the_sync_was_faster() {
        let room_id = room_id!("!galette:saucisse.bzh");
        let client = MockClientBuilder::new(None).build().await;
        let own_user_id = client.user_id().unwrap().to_owned();
        let event_cache = client.event_cache().unwrap();
        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        let f = EventFactory::new().room(room_id);
        let event = |sender: &UserId, id: &str| {
            f.text_msg(id).sender(sender).event_id(<&EventId>::try_from(id).unwrap()).into_event()
        };

        sync(
            &room_event_cache,
            None,
            vec![event(&own_user_id, "$mine1"), event(*ALICE, "$alice1")],
        )
        .await;

        // The response to the send request comes last.
        room_event_cache
            .insert_sent_event_from_send_queue(event(&own_user_id, "$mine1"))
            .await
            .unwrap();
        assert_eq!(event_ids(&room_event_cache).await, ["$mine1", "$alice1"]);
    }

    #[async_test]
    async fn test_shrink_to_last_chunk() {
        let room_id = room_id!("!galette:saucisse.bzh");

        let f = EventFactory::new().room(room_id);

        let evid1 = event_id!("$1");
        let evid2 = event_id!("$2");

        let ev1 = f.text_msg("hello world").sender(*ALICE).event_id(evid1).into_event();
        let ev2 = f.text_msg("howdy").sender(*BOB).event_id(evid2).into_event();

        // Fill the event cache store with an initial linked chunk with 2 events
        // chunks.
        let event_cache_store = MemoryStore::new();
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: vec![ev1],
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![ev2],
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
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

        let event_cache = client.event_cache().unwrap();

        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        // Sanity check: lazily loaded, so only includes one item at start.
        let (events, mut stream) = room_event_cache.subscribe().await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_id(), Some(evid2));
        assert!(stream.is_empty());

        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        // Force loading the full linked chunk by back-paginating.
        let outcome = room_event_cache.pagination().run_backwards_once(20).await.unwrap();
        assert_eq!(outcome.events.len(), 1);
        assert_eq!(outcome.events[0].event_id(), Some(evid1));
        assert!(outcome.reached_start);

        // We also get an update about the loading from the store.
        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                stream.recv()
        );
        assert_eq!(diffs.len(), 1);
        assert_matches!(&diffs[0], VectorDiff::Insert { index: 0, value } => {
            assert_eq!(value.event_id(), Some(evid1));
        });

        assert!(stream.is_empty());

        // Same for the generic update.
        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());

        // Shrink the linked chunk to the last chunk.
        room_event_cache
            .inner
            .state
            .reload_no_preprocessing()
            .await
            .expect("shrinking should succeed");

        // We receive updates about the changes to the linked chunk.
        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                stream.recv()
        );
        assert_eq!(diffs.len(), 2);
        assert_matches!(&diffs[0], VectorDiff::Clear);
        assert_matches!(&diffs[1], VectorDiff::Append { values} => {
            assert_eq!(values.len(), 1);
            assert_eq!(values[0].event_id(), Some(evid2));
        });

        assert!(stream.is_empty());

        // A generic update has been received.
        assert_let_timeout!(Ok(RoomEventCacheGenericUpdate { .. }) = generic_stream.recv());
        assert!(generic_stream.is_empty());

        // When reading the events, we do get only the last one.
        let events = room_event_cache.events().await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].event_id(), Some(evid2));

        // But if we back-paginate, we don't need access to network to find out
        // about the previous event.
        let outcome = room_event_cache.pagination().run_backwards_once(20).await.unwrap();
        assert_eq!(outcome.events.len(), 1);
        assert_eq!(outcome.events[0].event_id(), Some(evid1));
        assert!(outcome.reached_start);
    }

    /// A room event cache with two events, `$1` and `$2`, each in its own chunk
    /// in the store. Only the last chunk is loaded in memory.
    async fn room_event_cache_with_two_chunks()
    -> (Client, RoomEventCache, Arc<EventCacheDropHandles>) {
        let room_id = room_id!("!galette:saucisse.bzh");
        let f = EventFactory::new().room(room_id).sender(*ALICE);

        // Fill the event cache store with two chunks of one event each.
        let event_cache_store = MemoryStore::new();
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: vec![f.text_msg("hello").event_id(event_id!("$1")).into_event()],
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![f.text_msg("world").event_id(event_id!("$2")).into_event()],
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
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

        let event_cache = client.event_cache().unwrap();
        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, drop_handles) = event_cache.room(room_id).await.unwrap();

        (client, room_event_cache, drop_handles)
    }

    #[async_test]
    async fn test_pagination_restarts_when_the_room_shrinks_meanwhile() {
        /// A cache that shrinks to its last chunk during the first pagination,
        /// as a limited sync can do from another task.
        #[derive(Clone)]
        struct ShrinkOnce {
            cache: Arc<RoomEventCacheInner>,
            /// Shrink before the pagination loads its events, or after that but
            /// before it has updated the pagination status.
            before_loading: bool,
            has_shrunk: Arc<AtomicBool>,
        }

        impl PaginatedCache for ShrinkOnce {
            fn status(&self) -> &SharedObservable<SharedPaginationStatus> {
                self.cache.status()
            }

            async fn load_more_events_backwards(
                &self,
                is_current: impl Fn() -> bool + SendOutsideWasm + SyncOutsideWasm,
            ) -> Result<LoadMoreEventsBackwardsOutcome> {
                let shrink = !self.has_shrunk.swap(true, Ordering::SeqCst);

                if shrink && self.before_loading {
                    self.cache.state.reload_no_preprocessing().await.unwrap();
                }

                let outcome = self.cache.load_more_events_backwards(is_current).await?;

                if shrink && !self.before_loading {
                    assert_matches!(
                        outcome,
                        LoadMoreEventsBackwardsOutcome::Events { reached_start: true, .. }
                    );
                    self.cache.state.reload_no_preprocessing().await.unwrap();
                }

                Ok(outcome)
            }

            async fn mark_has_waited_for_initial_prev_token(&self) -> Result<()> {
                unreachable!()
            }

            async fn wait_for_prev_token(&self) {
                unreachable!()
            }

            async fn paginate_backwards_with_network(
                &self,
                _batch_size: u16,
                _prev_token: &Option<String>,
            ) -> Result<Option<(Vec<Event>, Option<String>)>> {
                unreachable!()
            }

            async fn conclude_backwards_pagination_from_network(
                &self,
                _events: Vec<Event>,
                _prev_token: Option<String>,
                _new_token: Option<String>,
                _is_current: impl Fn() -> bool + SendOutsideWasm + SyncOutsideWasm,
            ) -> Result<Option<BackPaginationOutcome>> {
                unreachable!()
            }
        }

        for before_loading in [true, false] {
            let (_client, room_event_cache, _drop_handles) =
                room_event_cache_with_two_chunks().await;

            let outcome = Pagination::new(ShrinkOnce {
                cache: room_event_cache.inner.clone(),
                before_loading,
                has_shrunk: Default::default(),
            })
            .run_backwards_once(20)
            .await
            .unwrap();

            // The returned event is really loaded, and the status is right.
            assert!(outcome.reached_start);
            assert_eq!(outcome.events.len(), 1);
            assert_eq!(outcome.events[0].event_id(), Some(event_id!("$1")));

            let events = room_event_cache.events().await.unwrap();
            assert_eq!(events.len(), 2);
            assert_eq!(events[0].event_id(), Some(event_id!("$1")));
            assert_eq!(events[1].event_id(), Some(event_id!("$2")));

            assert_eq!(
                room_event_cache.pagination().status().get(),
                PaginationStatus::Idle { hit_timeline_start: true }
            );
        }
    }

    #[async_test]
    async fn test_loading_a_chunk_from_disk_sends_the_update_before_a_later_shrink() {
        let (_client, room_event_cache, _drop_handles) = room_event_cache_with_two_chunks().await;
        let (events, mut subscriber) = room_event_cache.subscribe().await.unwrap();
        let mut observed = events.into_iter().collect::<Vector<_>>();

        // A chunk is loaded from the store, and the room is shrunk before the
        // pagination that has loaded the chunk goes on.
        assert_matches!(
            room_event_cache.pagination().load_more_events_backwards().await.unwrap(),
            LoadMoreEventsBackwardsOutcome::Events { reached_start: true, .. }
        );
        let update = subscriber.recv().now_or_never().expect("the update has been sent").unwrap();
        assert_matches!(update, RoomEventCacheUpdate::UpdateTimelineEvents(update) => {
            for diff in update.diffs {
                diff.apply(&mut observed);
            }
        });
        assert_eq!(observed.len(), 2);

        room_event_cache.inner.state.reload_no_preprocessing().await.unwrap();
        while let Some(update) = subscriber.recv().now_or_never() {
            assert_matches!(update, Ok(RoomEventCacheUpdate::UpdateTimelineEvents(update)) => {
                for diff in update.diffs {
                    diff.apply(&mut observed);
                }
            });
        }

        // The observer sees the same events as the cache has in memory.
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0].event_id(), Some(event_id!("$2")));
        assert_eq!(room_event_cache.events().await.unwrap().len(), 1);
    }

    #[async_test]
    async fn test_room_ordering() {
        let room_id = room_id!("!galette:saucisse.bzh");

        let f = EventFactory::new().room(room_id).sender(*ALICE);

        let evid1 = event_id!("$1");
        let evid2 = event_id!("$2");
        let evid3 = event_id!("$3");

        let ev1 = f.text_msg("hello world").event_id(evid1).into_event();
        let ev2 = f.text_msg("howdy").sender(*BOB).event_id(evid2).into_event();
        let ev3 = f.text_msg("yo").event_id(evid3).into_event();

        // Fill the event cache store with an initial linked chunk with 2 events
        // chunks.
        let event_cache_store = MemoryStore::new();
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: vec![ev1, ev2],
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![ev3.clone()],
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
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

        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let event_cache = client.event_cache().unwrap();

        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        // Initially, the linked chunk only contains the last chunk, so only ev3
        // is loaded.
        {
            let state = room_event_cache.inner.state.read().await.unwrap();
            let room_linked_chunk = state.room_linked_chunk();

            // But we can get the order of ev1.
            assert_eq!(
                room_linked_chunk.event_order(Position::new(ChunkIdentifier::new(0), 0)),
                Some(0)
            );

            // And that of ev2 as well.
            assert_eq!(
                room_linked_chunk.event_order(Position::new(ChunkIdentifier::new(0), 1)),
                Some(1)
            );

            // ev3, which is loaded, also has a known ordering.
            let mut events = room_linked_chunk.events();
            let (pos, ev) = events.next().unwrap();
            assert_eq!(pos, Position::new(ChunkIdentifier::new(1), 0));
            assert_eq!(ev.event_id(), Some(evid3));
            assert_eq!(room_linked_chunk.event_order(pos), Some(2));

            // No other loaded events.
            assert!(events.next().is_none());
        }

        // Force loading the full linked chunk by back-paginating.
        let outcome = room_event_cache.pagination().run_backwards_once(20).await.unwrap();
        assert!(outcome.reached_start);

        // All events are now loaded, so their order is precisely their
        // enumerated index in a linear iteration.
        {
            let state = room_event_cache.inner.state.read().await.unwrap();
            let room_linked_chunk = state.room_linked_chunk();

            for (i, (pos, _)) in room_linked_chunk.events().enumerate() {
                assert_eq!(room_linked_chunk.event_order(pos), Some(i));
            }
        }

        // Handle a gappy sync with two events (including one duplicate, so
        // deduplication kicks in), so that the linked chunk is shrunk to the
        // last chunk, and that the linked chunk only contains the last two
        // events.
        let evid4 = event_id!("$4");
        room_event_cache
            .handle_joined_room_update(
                Timeline {
                    limited: true,
                    prev_batch: Some("fondue".to_owned()),
                    events: vec![ev3, f.text_msg("sup").event_id(evid4).into_event()],
                },
                MaybeReceiptEventContent::none(),
                Default::default(),
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();

        {
            let state = room_event_cache.inner.state.read().await.unwrap();
            let room_linked_chunk = state.room_linked_chunk();

            // After the shrink, only evid3 and evid4 are loaded.
            let mut events = room_linked_chunk.events();

            let (pos, ev) = events.next().unwrap();
            assert_eq!(ev.event_id(), Some(evid3));
            assert_eq!(room_linked_chunk.event_order(pos), Some(2));

            let (pos, ev) = events.next().unwrap();
            assert_eq!(ev.event_id(), Some(evid4));
            assert_eq!(room_linked_chunk.event_order(pos), Some(3));

            // No other loaded events.
            assert!(events.next().is_none());

            // But we can still get the order of previous events.
            assert_eq!(
                room_linked_chunk.event_order(Position::new(ChunkIdentifier::new(0), 0)),
                Some(0)
            );
            assert_eq!(
                room_linked_chunk.event_order(Position::new(ChunkIdentifier::new(0), 1)),
                Some(1)
            );

            // ev3 doesn't have an order with its previous position, since it's
            // been deduplicated.
            assert_eq!(
                room_linked_chunk.event_order(Position::new(ChunkIdentifier::new(1), 0)),
                None
            );
        }
    }

    #[async_test]
    async fn test_auto_shrink_after_all_subscribers_are_gone() {
        let room_id = room_id!("!galette:saucisse.bzh");

        let f = EventFactory::new().room(room_id);

        let evid1 = event_id!("$1");
        let evid2 = event_id!("$2");

        let ev1 = f.text_msg("hello world").sender(*ALICE).event_id(evid1).into_event();
        let ev2 = f.text_msg("howdy").sender(*BOB).event_id(evid2).into_event();

        // Fill the event cache store with an initial linked chunk with 2 events
        // chunks.
        let event_cache_store = MemoryStore::new();
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: vec![ev1],
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![ev2],
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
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

        let event_cache = client.event_cache().unwrap();

        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        // Sanity check: lazily loaded, so only includes one item at start.
        let (events1, mut stream1) = room_event_cache.subscribe().await.unwrap();
        assert_eq!(events1.len(), 1);
        assert_eq!(events1[0].event_id(), Some(evid2));
        assert!(stream1.is_empty());

        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        // Force loading the full linked chunk by back-paginating.
        let outcome = room_event_cache.pagination().run_backwards_once(20).await.unwrap();
        assert_eq!(outcome.events.len(), 1);
        assert_eq!(outcome.events[0].event_id(), Some(evid1));
        assert!(outcome.reached_start);

        // We also get an update about the loading from the store. Ignore it,
        // for this test's sake.
        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                stream1.recv()
        );
        assert_eq!(diffs.len(), 1);
        assert_matches!(&diffs[0], VectorDiff::Insert { index: 0, value } => {
            assert_eq!(value.event_id(), Some(evid1));
        });

        assert!(stream1.is_empty());

        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());

        // Have another subscriber. Since it's not the first one, and the
        // previous one loaded some more events, the second subscribers sees
        // them all.
        let (events2, stream2) = room_event_cache.subscribe().await.unwrap();
        assert_eq!(events2.len(), 2);
        assert_eq!(events2[0].event_id(), Some(evid1));
        assert_eq!(events2[1].event_id(), Some(evid2));
        assert!(stream2.is_empty());

        // Grab a receiver for testing no diffs is sent.
        let subscriber = {
            let state = room_event_cache.inner.state.read().await.unwrap();
            state.update_sender.new_room_receiver()
        };

        // Drop the first stream, and wait a bit.
        drop(stream1);
        yield_now().await;

        // The second stream remains undisturbed.
        assert!(stream2.is_empty());

        // Now drop the second stream, and wait a bit.
        drop(stream2);
        yield_now().await;

        // The linked chunk must have auto-shrunk by now.

        {
            // Check the inner state: there's no more shared auto-shrinker.
            let state = room_event_cache.inner.state.read().await.unwrap();
            assert_eq!(state.subscribers_handle().count(), 0);

            // No diff is sent when the linked chunk has auto-shrunk.
            assert!(subscriber.is_empty());
            assert!(generic_stream.is_empty());
        }

        // Getting the events will only give us the latest chunk.
        let events3 = room_event_cache.events().await.unwrap();
        assert_eq!(events3.len(), 1);
        assert_eq!(events3[0].event_id(), Some(evid2));
    }

    #[async_test]
    async fn test_rfind_map_event_in_memory_by() {
        let user_id = user_id!("@mnt_io:matrix.org");
        let room_id = room_id!("!raclette:patate.ch");

        let event_factory = EventFactory::new().room(room_id);

        let event_id_0 = event_id!("$ev0");
        let event_id_1 = event_id!("$ev1");
        let event_id_2 = event_id!("$ev2");
        let event_id_3 = event_id!("$ev3");

        let event_0 =
            event_factory.text_msg("hello").sender(*BOB).event_id(event_id_0).into_event();
        let event_1 =
            event_factory.text_msg("world").sender(*ALICE).event_id(event_id_1).into_event();
        let event_2 = event_factory.text_msg("!").sender(*ALICE).event_id(event_id_2).into_event();
        let event_3 =
            event_factory.text_msg("eh!").sender(user_id).event_id(event_id_3).into_event();

        // Fill the event cache store with an initial linked chunk of 2 chunks,
        // and 4 events.
        let event_cache_store = MemoryStore::new();
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: vec![event_3],
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![event_0, event_1, event_2],
                    },
                ],
            )
            .await
            .unwrap();

        let client = MockClientBuilder::new(None)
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

        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let event_cache = client.event_cache().unwrap();
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();

        // Look for an event from Bob: it must be `event_0`.
        assert_matches!(
            room_event_cache
                .rfind_map_event_in_memory_by(|event| {
                    (event.sender().is_some_and(|sender| sender == User::Bob)).then(|| event.event_id().map(ToOwned::to_owned))
                })
                .await,
            Ok(Some(event_id)) => {
                assert_eq!(event_id.as_deref(), Some(event_id_0));
            }
        );

        // Look for an event from `ALICE`: it must be `event_2`, right before
        // `event_1` because events are looked for in reverse order.
        assert_matches!(
            room_event_cache
                .rfind_map_event_in_memory_by(|event| {
                    (event.sender().as_deref() == Some(*ALICE)).then(|| event.event_id().map(ToOwned::to_owned))
                })
                .await,
            Ok(Some(event_id)) => {
                assert_eq!(event_id.as_deref(), Some(event_id_2));
            }
        );

        // Look for an event that is inside the storage, but not loaded.
        assert!(
            room_event_cache
                .rfind_map_event_in_memory_by(|event| {
                    (event.sender().as_deref() == Some(user_id))
                        .then(|| event.event_id().map(ToOwned::to_owned))
                })
                .await
                .unwrap()
                .is_none()
        );

        // Look for an event that doesn't exist.
        assert!(
            room_event_cache.rfind_map_event_in_memory_by(|_| None::<()>).await.unwrap().is_none()
        );
    }

    #[async_test]
    async fn test_reload_when_dirty() {
        let user_id = user_id!("@mnt_io:matrix.org");
        let room_id = room_id!("!raclette:patate.ch");

        let event_factory = EventFactory::new().room(room_id).sender(user_id);

        let ev_id_0 = event_id!("$ev_0");
        let ev_id_1 = event_id!("$ev_1");

        let ev_0 = event_factory.text_msg("comté").event_id(ev_id_0).into_event();
        let ev_1 = event_factory.text_msg("morbier").event_id(ev_id_1).into_event();

        // Add events to the storage (shared by the two clients!).
        let event_cache_store = MemoryStore::new();
        event_cache_store
            .handle_linked_chunk_updates(
                LinkedChunkId::Room(room_id),
                vec![
                    Update::NewItemsChunk {
                        previous: None,
                        new: ChunkIdentifier::new(0),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(0), 0),
                        items: vec![ev_0],
                    },
                    Update::NewItemsChunk {
                        previous: Some(ChunkIdentifier::new(0)),
                        new: ChunkIdentifier::new(1),
                        next: None,
                    },
                    Update::PushItems {
                        at: Position::new(ChunkIdentifier::new(1), 0),
                        items: vec![ev_1],
                    },
                ],
            )
            .await
            .unwrap();

        // Client for the process 0.
        let client_p0 = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("process #0"))
                        .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        // Client for the process 1.
        let client_p1 = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("process #1"))
                        .event_cache_store(event_cache_store),
                )
            })
            .build()
            .await;

        // Subscribe the event caches, and create the room.
        let (room_event_cache_p0, room_event_cache_p1) = {
            client_p0.base_client().get_or_create_room(room_id, RoomState::Joined);
            client_p1.base_client().get_or_create_room(room_id, RoomState::Joined);

            let (room_event_cache_p0, _drop_handles) =
                client_p0.event_cache().unwrap().room(room_id).await.unwrap();
            let (room_event_cache_p1, _drop_handles) =
                client_p1.event_cache().unwrap().room(room_id).await.unwrap();

            (room_event_cache_p0, room_event_cache_p1)
        };

        // Okay. We are ready for the test!
        //
        // First off, let's check `room_event_cache_p0` has access to the first
        // event loaded in-memory, then do a pagination, and see more events.
        let mut updates_stream_p0 = {
            let room_event_cache = &room_event_cache_p0;

            let (initial_updates, mut updates_stream) =
                room_event_cache_p0.subscribe().await.unwrap();

            // Initial updates contain `ev_id_1` only.
            assert_eq!(initial_updates.len(), 1);
            assert_eq!(initial_updates[0].event_id(), Some(ev_id_1));
            assert!(updates_stream.is_empty());

            // `ev_id_1` must be loaded in memory.
            assert!(event_loaded(room_event_cache, ev_id_1).await);

            // `ev_id_0` must NOT be loaded in memory.
            assert!(event_loaded(room_event_cache, ev_id_0).await.not());

            // Load one more event with a backpagination.
            room_event_cache.pagination().run_backwards_once(1).await.unwrap();

            // A new update for `ev_id_0` must be present.
            assert_matches!(
                updates_stream.recv().await.unwrap(),
                RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                    assert_eq!(diffs.len(), 1, "{diffs:#?}");
                    assert_matches!(
                        &diffs[0],
                        VectorDiff::Insert { index: 0, value: event } => {
                            assert_eq!(event.event_id(), Some(ev_id_0));
                        }
                    );
                }
            );

            // `ev_id_0` must now be loaded in memory.
            assert!(event_loaded(room_event_cache, ev_id_0).await);

            updates_stream
        };

        // Second, let's check `room_event_cache_p1` has the same accesses.
        let mut updates_stream_p1 = {
            let room_event_cache = &room_event_cache_p1;
            let (initial_updates, mut updates_stream) =
                room_event_cache_p1.subscribe().await.unwrap();

            // Initial updates contain `ev_id_1` only.
            assert_eq!(initial_updates.len(), 1);
            assert_eq!(initial_updates[0].event_id(), Some(ev_id_1));
            assert!(updates_stream.is_empty());

            // `ev_id_1` must be loaded in memory.
            assert!(event_loaded(room_event_cache, ev_id_1).await);

            // `ev_id_0` must NOT be loaded in memory.
            assert!(event_loaded(room_event_cache, ev_id_0).await.not());

            // Load one more event with a backpagination.
            room_event_cache.pagination().run_backwards_once(1).await.unwrap();

            // A new update for `ev_id_0` must be present.
            assert_matches!(
                updates_stream.recv().await.unwrap(),
                RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                    assert_eq!(diffs.len(), 1, "{diffs:#?}");
                    assert_matches!(
                        &diffs[0],
                        VectorDiff::Insert { index: 0, value: event } => {
                            assert_eq!(event.event_id(), Some(ev_id_0));
                        }
                    );
                }
            );

            // `ev_id_0` must now be loaded in memory.
            assert!(event_loaded(room_event_cache, ev_id_0).await);

            updates_stream
        };

        // Do this a couple times, for the fun.
        for _ in 0..3 {
            // Third, because `room_event_cache_p1` has locked the store, the
            // lock is dirty for `room_event_cache_p0`, so it will shrink to its
            // last chunk!
            {
                let room_event_cache = &room_event_cache_p0;
                let updates_stream = &mut updates_stream_p0;

                // `ev_id_1` must be loaded in memory, just like before.
                assert!(event_loaded(room_event_cache, ev_id_1).await);

                // However, `ev_id_0` must NOT be loaded in memory. It WAS
                // loaded, but the state has been reloaded to its last chunk.
                assert!(event_loaded(room_event_cache, ev_id_0).await.not());

                // The reload can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 2, "{diffs:#?}");
                        assert_matches!(&diffs[0], VectorDiff::Clear);
                        assert_matches!(
                            &diffs[1],
                            VectorDiff::Append { values: events } => {
                                assert_eq!(events.len(), 1);
                                assert_eq!(events[0].event_id(), Some(ev_id_1));
                            }
                        );
                    }
                );

                // Load one more event with a backpagination.
                room_event_cache.pagination().run_backwards_once(1).await.unwrap();

                // `ev_id_0` must now be loaded in memory.
                assert!(event_loaded(room_event_cache, ev_id_0).await);

                // The pagination can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 1, "{diffs:#?}");
                        assert_matches!(
                            &diffs[0],
                            VectorDiff::Insert { index: 0, value: event } => {
                                assert_eq!(event.event_id(), Some(ev_id_0));
                            }
                        );
                    }
                );
            }

            // Fourth, because `room_event_cache_p0` has locked the store again,
            // the lock is dirty for `room_event_cache_p1` too!, so it will
            // shrink to its last chunk!
            {
                let room_event_cache = &room_event_cache_p1;
                let updates_stream = &mut updates_stream_p1;

                // `ev_id_1` must be loaded in memory, just like before.
                assert!(event_loaded(room_event_cache, ev_id_1).await);

                // However, `ev_id_0` must NOT be loaded in memory. It WAS
                // loaded, but the state has shrunk to its last chunk.
                assert!(event_loaded(room_event_cache, ev_id_0).await.not());

                // The reload can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 2, "{diffs:#?}");
                        assert_matches!(&diffs[0], VectorDiff::Clear);
                        assert_matches!(
                            &diffs[1],
                            VectorDiff::Append { values: events } => {
                                assert_eq!(events.len(), 1);
                                assert_eq!(events[0].event_id(), Some(ev_id_1));
                            }
                        );
                    }
                );

                // Load one more event with a backpagination.
                room_event_cache.pagination().run_backwards_once(1).await.unwrap();

                // `ev_id_0` must now be loaded in memory.
                assert!(event_loaded(room_event_cache, ev_id_0).await);

                // The pagination can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 1, "{diffs:#?}");
                        assert_matches!(
                            &diffs[0],
                            VectorDiff::Insert { index: 0, value: event } => {
                                assert_eq!(event.event_id(), Some(ev_id_0));
                            }
                        );
                    }
                );
            }
        }

        // Repeat that with an explicit read lock (so that we don't rely on
        // `event_loaded` to trigger the dirty detection).
        for _ in 0..3 {
            {
                let room_event_cache = &room_event_cache_p0;
                let updates_stream = &mut updates_stream_p0;

                let guard = room_event_cache.inner.state.read().await.unwrap();

                // Guard is kept alive, to ensure we can have multiple read
                // guards alive with a shared access. See
                // `RoomEventCacheStateLock::read` to learn more.

                // The lock is no longer marked as dirty, it's been cleaned.
                assert!(guard.is_dirty().not());

                // The reload can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 2, "{diffs:#?}");
                        assert_matches!(&diffs[0], VectorDiff::Clear);
                        assert_matches!(
                            &diffs[1],
                            VectorDiff::Append { values: events } => {
                                assert_eq!(events.len(), 1);
                                assert_eq!(events[0].event_id(), Some(ev_id_1));
                            }
                        );
                    }
                );

                assert!(event_loaded(room_event_cache, ev_id_1).await);
                assert!(event_loaded(room_event_cache, ev_id_0).await.not());

                // Ensure `guard` is alive up to this point (in case this test
                // is refactored, I want to make this super explicit).
                //
                // We drop need to drop it before the pagination because the
                // pagination needs to obtain a write lock.
                drop(guard);

                room_event_cache.pagination().run_backwards_once(1).await.unwrap();
                assert!(event_loaded(room_event_cache, ev_id_0).await);

                // The pagination can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 1, "{diffs:#?}");
                        assert_matches!(
                            &diffs[0],
                            VectorDiff::Insert { index: 0, value: event } => {
                                assert_eq!(event.event_id(), Some(ev_id_0));
                            }
                        );
                    }
                );
            }

            {
                let room_event_cache = &room_event_cache_p1;
                let updates_stream = &mut updates_stream_p1;

                let guard = room_event_cache.inner.state.read().await.unwrap();

                // Guard is kept alive, to ensure we can have multiple read
                // guards alive with a shared access.

                // The lock is no longer marked as dirty, it's been cleaned.
                assert!(guard.is_dirty().not());

                // The reload can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 2, "{diffs:#?}");
                        assert_matches!(&diffs[0], VectorDiff::Clear);
                        assert_matches!(
                            &diffs[1],
                            VectorDiff::Append { values: events } => {
                                assert_eq!(events.len(), 1);
                                assert_eq!(events[0].event_id(), Some(ev_id_1));
                            }
                        );
                    }
                );

                assert!(event_loaded(room_event_cache, ev_id_1).await);
                assert!(event_loaded(room_event_cache, ev_id_0).await.not());

                // Ensure `guard` is alive up to this point (in case this test
                // is refactored, I want to make this super explicit).
                //
                // We drop need to drop it before the pagination because the
                // pagination needs to obtain a write lock.
                drop(guard);

                room_event_cache.pagination().run_backwards_once(1).await.unwrap();
                assert!(event_loaded(room_event_cache, ev_id_0).await);

                // The pagination can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 1, "{diffs:#?}");
                        assert_matches!(
                            &diffs[0],
                            VectorDiff::Insert { index: 0, value: event } => {
                                assert_eq!(event.event_id(), Some(ev_id_0));
                            }
                        );
                    }
                );
            }
        }

        // Repeat that with an explicit write lock.
        for _ in 0..3 {
            {
                let room_event_cache = &room_event_cache_p0;
                let updates_stream = &mut updates_stream_p0;

                let guard = room_event_cache.inner.state.write().await.unwrap();

                // The lock is no longer marked as dirty, it's been cleaned.
                assert!(guard.is_dirty().not());

                // The reload can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 2, "{diffs:#?}");
                        assert_matches!(&diffs[0], VectorDiff::Clear);
                        assert_matches!(
                            &diffs[1],
                            VectorDiff::Append { values: events } => {
                                assert_eq!(events.len(), 1);
                                assert_eq!(events[0].event_id(), Some(ev_id_1));
                            }
                        );
                    }
                );

                // Guard isn't kept alive, otherwise `event_loaded` couldn't run
                // because it needs to obtain a read lock.
                drop(guard);

                assert!(event_loaded(room_event_cache, ev_id_1).await);
                assert!(event_loaded(room_event_cache, ev_id_0).await.not());

                room_event_cache.pagination().run_backwards_once(1).await.unwrap();
                assert!(event_loaded(room_event_cache, ev_id_0).await);

                // The pagination can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 1, "{diffs:#?}");
                        assert_matches!(
                            &diffs[0],
                            VectorDiff::Insert { index: 0, value: event } => {
                                assert_eq!(event.event_id(), Some(ev_id_0));
                            }
                        );
                    }
                );
            }

            {
                let room_event_cache = &room_event_cache_p1;
                let updates_stream = &mut updates_stream_p1;

                let guard = room_event_cache.inner.state.write().await.unwrap();

                // The lock is no longer marked as dirty, it's been cleaned.
                assert!(guard.is_dirty().not());

                // The reload can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 2, "{diffs:#?}");
                        assert_matches!(&diffs[0], VectorDiff::Clear);
                        assert_matches!(
                            &diffs[1],
                            VectorDiff::Append { values: events } => {
                                assert_eq!(events.len(), 1);
                                assert_eq!(events[0].event_id(), Some(ev_id_1));
                            }
                        );
                    }
                );

                // Guard isn't kept alive, otherwise `event_loaded` couldn't run
                // because it needs to obtain a read lock.
                drop(guard);

                assert!(event_loaded(room_event_cache, ev_id_1).await);
                assert!(event_loaded(room_event_cache, ev_id_0).await.not());

                room_event_cache.pagination().run_backwards_once(1).await.unwrap();
                assert!(event_loaded(room_event_cache, ev_id_0).await);

                // The pagination can be observed via the updates too.
                assert_matches!(
                    updates_stream.recv().await.unwrap(),
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. }) => {
                        assert_eq!(diffs.len(), 1, "{diffs:#?}");
                        assert_matches!(
                            &diffs[0],
                            VectorDiff::Insert { index: 0, value: event } => {
                                assert_eq!(event.event_id(), Some(ev_id_0));
                            }
                        );
                    }
                );
            }
        }
    }

    #[async_test]
    async fn test_load_when_dirty() {
        let room_id_0 = room_id!("!raclette:patate.ch");
        let room_id_1 = room_id!("!morbiflette:patate.ch");

        // The storage shared by the two clients.
        let event_cache_store = MemoryStore::new();

        // Client for the process 0.
        let client_p0 = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("process #0"))
                        .event_cache_store(event_cache_store.clone()),
                )
            })
            .build()
            .await;

        // Client for the process 1.
        let client_p1 = MockClientBuilder::new(None)
            .on_builder(|builder| {
                builder.store_config(
                    StoreConfig::new(CrossProcessLockConfig::multi_process("process #1"))
                        .event_cache_store(event_cache_store),
                )
            })
            .build()
            .await;

        // Subscribe the event caches, and create the room.
        let (room_event_cache_0_p0, room_event_cache_0_p1) = {
            client_p0.base_client().get_or_create_room(room_id_0, RoomState::Joined);
            client_p0.base_client().get_or_create_room(room_id_1, RoomState::Joined);

            client_p1.base_client().get_or_create_room(room_id_0, RoomState::Joined);
            client_p1.base_client().get_or_create_room(room_id_1, RoomState::Joined);

            let (room_event_cache_0_p0, _drop_handles) =
                client_p0.event_cache().unwrap().room(room_id_0).await.unwrap();
            let (room_event_cache_0_p1, _drop_handles) =
                client_p1.event_cache().unwrap().room(room_id_0).await.unwrap();

            (room_event_cache_0_p0, room_event_cache_0_p1)
        };

        // Let's make the cross-process lock over the store dirty.
        {
            drop(room_event_cache_0_p0.inner.state.read().await.unwrap());
            drop(room_event_cache_0_p1.inner.state.read().await.unwrap());
        }

        // Create the `RoomEventCache` for `room_id_1`. During its creation, the
        // cross-process lock over the store MUST be dirty, which makes no
        // difference as a clean one: the state is just loaded, not reloaded.
        let (room_event_cache_1_p0, _) =
            client_p0.event_cache().unwrap().room(room_id_1).await.unwrap();

        // Check the lock isn't dirty because it's been cleared.
        {
            let guard = room_event_cache_1_p0.inner.state.read().await.unwrap();
            assert!(guard.is_dirty().not());
        }

        // The only way to test this behaviour is to see that the dirty block in
        // `RoomEventCacheStateLock` is covered by this test.
    }

    #[async_test]
    async fn test_uniq_read_marker() {
        let client = MockClientBuilder::new(None).build().await;
        let room_id = room_id!("!galette:saucisse.bzh");
        client.base_client().get_or_create_room(room_id, RoomState::Joined);

        let event_cache = client.event_cache().unwrap();

        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();
        let (events, mut stream) = room_event_cache.subscribe().await.unwrap();

        assert!(events.is_empty());

        // When sending multiple times the same read marker event,…
        let read_marker_event = Raw::from_json_string(
            json!({
                "content": {
                    "event_id": "$crepe:saucisse.bzh"
                },
                "room_id": "!galette:saucisse.bzh",
                "type": "m.fully_read"
            })
            .to_string(),
        )
        .unwrap();
        let account_data = vec![read_marker_event; 100];

        room_event_cache
            .handle_joined_room_update(
                Default::default(),
                MaybeReceiptEventContent::none(),
                account_data,
                Default::default(),
                Default::default(),
            )
            .await
            .unwrap();

        // … there's only one read marker update.
        assert_matches!(
            stream.recv().await.unwrap(),
            RoomEventCacheUpdate::MoveReadMarkerTo { .. }
        );

        assert!(stream.recv().now_or_never().is_none());

        // None, because an account data doesn't trigger a generic update.
        assert!(generic_stream.recv().now_or_never().is_none());
    }

    async fn event_loaded(room_event_cache: &RoomEventCache, event_id: &EventId) -> bool {
        room_event_cache
            .rfind_map_event_in_memory_by(|event| {
                (event.event_id() == Some(event_id)).then_some(())
            })
            .await
            .unwrap()
            .is_some()
    }
}
