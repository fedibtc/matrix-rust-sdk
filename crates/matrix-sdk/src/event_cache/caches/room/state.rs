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

use std::{
    collections::{HashMap, HashSet},
    iter::{empty, once},
    sync::Arc,
};

use eyeball::SharedObservable;
use eyeball_im::VectorDiff;
use matrix_sdk_base::{
    RoomInfoNotableUpdateReasons, apply_redaction,
    event_cache::{Event, Gap, store::EventCacheStoreLockGuard},
    linked_chunk::{
        ChunkContent, ChunkIdentifier, ChunkIdentifierGenerator, ChunkMetadata, LinkedChunkId,
        OwnedLinkedChunkId, Position, Update, lazy_loader,
    },
    serde_helpers::extract_redaction_target,
    sync::Timeline,
};
use matrix_sdk_common::executor::spawn;
use ruma::{
    EventId, OwnedEventId, OwnedRoomId, OwnedUserId,
    events::{
        receipt::ReceiptEventContent, relation::RelationType,
        room::redaction::SyncRoomRedactionEvent,
    },
    room_version_rules::RoomVersionRules,
};
use tokio::sync::broadcast::Sender;
use tracing::{debug, error, instrument, trace};

#[cfg(feature = "e2e-encryption")]
use super::super::super::redecryptor::MaybeResolvedEvent;
use super::{
    super::{
        super::{
            EventCacheError, EventHandlerCause,
            back_pagination_queue::{BATCH_SIZE, BackPaginationQueue},
            deduplicator::{DeduplicationOutcome, filter_duplicate_events},
            persistence::{
                find_event, find_event_relations, find_event_with_relations,
                load_linked_chunk_metadata, send_updates_to_store,
            },
            states::{ReloadPreprocessing, StateLockReadGuard, StateLockWriteGuard},
        },
        EventLocation,
        event_linked_chunk::EventLinkedChunk,
        pagination::SharedPaginationStatus,
        read_receipts::{
            MaybeReceiptEventContent, RoomReadReceiptEventFilter, compute_unread_counts,
        },
        subscriber::SubscribersHandle,
    },
    OnBatchPersisted, RFindMapOutcome, RoomEventCacheLinkedChunkUpdate, RoomEventCacheUpdateSender,
    sent_events::SentEvents,
    sort_positions_descending,
};
#[cfg(feature = "e2e-encryption")]
use crate::event_cache::redecryptor;
use crate::room::WeakRoom;

pub struct RoomEventCacheState {
    /// Whether thread support has been enabled for the event cache.
    pub enabled_thread_support: bool,

    /// The room this state relates to.
    pub room_id: OwnedRoomId,

    /// A weak reference to the actual room.
    weak_room: WeakRoom,

    /// The user's own user id.
    pub own_user_id: OwnedUserId,

    /// The loaded events for the current room, that is, the in-memory linked
    /// chunk for this room.
    room_linked_chunk: EventLinkedChunk,

    /// The events our user has sent, that aren't in the linked chunk because
    /// neither a sync nor a pagination has brought them yet.
    sent_events: SentEvents,

    pagination_status: SharedObservable<SharedPaginationStatus>,

    /// A clone of [`super::RoomEventCacheInner::update_sender`].
    ///
    /// This is used only by the [`RoomEventCacheStateLock::read`] and
    /// [`RoomEventCacheStateLock::write`] when the state must be reset.
    pub update_sender: RoomEventCacheUpdateSender,

    /// A clone of
    /// [`super::super::EventCacheInner::linked_chunk_update_sender`].
    pub(super) linked_chunk_update_sender: Sender<RoomEventCacheLinkedChunkUpdate>,

    /// The rules for the version of this room.
    room_version_rules: RoomVersionRules,

    /// Have we ever waited for a previous-batch-token to come from sync, in the
    /// context of pagination? We do this at most once per room, the first time
    /// we try to run backward pagination. We reset that upon clearing the
    /// timeline events.
    waited_for_initial_prev_token: bool,

    /// Whether the server has told us, in a back-pagination, that nothing
    /// precedes the events we know. An absence of gap doesn't tell it: once the
    /// events have been cleared, a sync can bring new ones without a gap.
    /// It isn't stored, and we reset it upon clearing the timeline events.
    has_paginated_to_start: bool,

    /// A handle for subscribers.
    subscribers_handle: SubscribersHandle,

    /// A handle to the shared back-pagination queue.
    back_pagination_queue: Option<BackPaginationQueue>,

    /// The callback to fire when a batch of events has been persisted.
    pub(super) on_batch_persisted: OnBatchPersisted,

    /// Changes when a redaction arrives, and when another process may have
    /// stored one. What was asked from the server before is outdated then.
    pub(super) num_redactions: usize,
}

impl RoomEventCacheState {
    /// Create a new state, or reload it from storage if it's been enabled.
    ///
    /// Not all events are going to be loaded. Only a portion of them. The
    /// [`EventLinkedChunk`] relies on a [`LinkedChunk`] to store all events.
    /// Only the last chunk will be loaded. It means the events are loaded from
    /// the most recent to the oldest. To load more events, see
    /// [`RoomPagination`].
    ///
    /// [`LinkedChunk`]: matrix_sdk_common::linked_chunk::LinkedChunk
    /// [`RoomPagination`]: super::RoomPagination
    #[allow(clippy::too_many_arguments)]
    pub async fn new(
        own_user_id: OwnedUserId,
        room_id: OwnedRoomId,
        weak_room: WeakRoom,
        room_version_rules: RoomVersionRules,
        enabled_thread_support: bool,
        update_sender: RoomEventCacheUpdateSender,
        linked_chunk_update_sender: Sender<RoomEventCacheLinkedChunkUpdate>,
        store_guard: EventCacheStoreLockGuard,
        pagination_status: SharedObservable<SharedPaginationStatus>,
        back_pagination_queue: Option<BackPaginationQueue>,
        on_batch_persisted: OnBatchPersisted,
    ) -> Result<Self, EventCacheError> {
        let linked_chunk_id = LinkedChunkId::Room(&room_id);

        // Load the full linked chunk's metadata, so as to feed the order
        // tracker.
        //
        // If loading the full linked chunk failed, we'll clear the event cache,
        // as it indicates that at some point, there's some malformed data.
        let full_linked_chunk_metadata =
            match load_linked_chunk_metadata(&store_guard, linked_chunk_id).await {
                Ok(metas) => metas,
                Err(err) => {
                    error!("error when loading a linked chunk's metadata from the store: {err}");

                    // Try to clear storage for this room.
                    store_guard
                        .handle_linked_chunk_updates(linked_chunk_id, vec![Update::Clear])
                        .await?;

                    // Restart with an empty linked chunk.
                    None
                }
            };

        let linked_chunk = match store_guard
            .load_last_chunk(linked_chunk_id)
            .await
            .map_err(EventCacheError::from)
            .and_then(|(last_chunk, chunk_identifier_generator)| {
                lazy_loader::from_last_chunk(last_chunk, chunk_identifier_generator)
                    .map_err(EventCacheError::from)
            }) {
            Ok(linked_chunk) => linked_chunk,
            Err(err) => {
                error!("error when loading a linked chunk's latest chunk from the store: {err}");

                // Try to clear storage for this room.
                store_guard
                    .handle_linked_chunk_updates(linked_chunk_id, vec![Update::Clear])
                    .await?;

                None
            }
        };

        let sent_events = SentEvents::load(&store_guard, &room_id).await?;

        Ok(RoomEventCacheState {
            own_user_id,
            enabled_thread_support,
            room_id,
            weak_room,
            room_linked_chunk: EventLinkedChunk::with_initial_linked_chunk(
                linked_chunk,
                full_linked_chunk_metadata,
            ),
            sent_events,
            pagination_status,
            update_sender,
            linked_chunk_update_sender,
            room_version_rules,
            waited_for_initial_prev_token: false,
            has_paginated_to_start: false,
            subscribers_handle: Default::default(),
            back_pagination_queue,
            on_batch_persisted,
            num_redactions: 0,
        })
    }

    /// Return a read-only reference to the underlying room linked chunk.
    pub fn room_linked_chunk(&self) -> &EventLinkedChunk {
        &self.room_linked_chunk
    }

    /// Whether a back-pagination has reached the start of the room, as the
    /// server knows it.
    pub fn has_paginated_to_start(&self) -> bool {
        self.has_paginated_to_start
    }

    /// Return the events our user has sent, that neither a sync nor a
    /// pagination has brought yet.
    pub fn sent_events(&self) -> impl DoubleEndedIterator<Item = &Event> {
        self.sent_events.events()
    }

    /// Return one of the [`Self::sent_events`].
    pub fn sent_event(&self, event_id: &EventId) -> Option<&Event> {
        self.sent_events.get(event_id)
    }
}

impl<'a> StateLockReadGuard<'a, RoomEventCacheState> {
    /// Return a reference to subscribers handle.
    pub fn subscribers_handle(&self) -> &SubscribersHandle {
        &self.state.subscribers_handle
    }

    /// See documentation of [`find_event`].
    pub async fn find_event(
        &self,
        event_id: &EventId,
    ) -> Result<Option<(EventLocation, Event)>, EventCacheError> {
        find_event(event_id, &self.room_id, &self.room_linked_chunk, &self.store).await
    }

    /// See documentation of [`find_event_with_relations`].
    pub async fn find_event_with_relations(
        &self,
        event_id: &EventId,
        filters: Option<Vec<RelationType>>,
    ) -> Result<Option<(Event, Vec<Event>)>, EventCacheError> {
        find_event_with_relations(
            event_id,
            &self.room_id,
            filters,
            &self.room_linked_chunk,
            &self.store,
        )
        .await
    }

    /// See documentation of [`find_event_relations`].
    pub async fn find_event_relations(
        &self,
        event_id: &EventId,
        filters: Option<Vec<RelationType>>,
    ) -> Result<Vec<Event>, EventCacheError> {
        find_event_relations(event_id, &self.room_id, filters, &self.room_linked_chunk, &self.store)
            .await
    }

    //// Find a single event in this room, starting from the most recent event.
    /// The `predicate` receives the current event as its single argument.
    ///
    /// **Warning**! It looks into the loaded events from the in-memory linked
    /// chunk **only**. It doesn't look inside the storage, contrary to
    /// [`Self::find_event`].
    pub fn rfind_map_event_in_memory_by<O, P>(&self, mut predicate: P) -> Option<O>
    where
        P: FnMut(&Event) -> Option<O>,
    {
        self.state.room_linked_chunk.revents().find_map(|(_, event)| predicate(event))
    }

    /// Find a single event in this room, starting from the most recent event,
    /// and carrying on through the stored chunks preceding the in-memory ones,
    /// until a gap or the start of the room.
    ///
    /// The `predicate` receives the current event as its single argument.
    pub async fn rfind_map_event_until_gap_by<O, P>(
        &self,
        mut predicate: P,
    ) -> Result<RFindMapOutcome<O>, EventCacheError>
    where
        P: FnMut(&Event) -> Option<O>,
    {
        if let Some(found) = self.rfind_map_event_in_memory_by(&mut predicate) {
            return Ok(RFindMapOutcome::Found(found));
        }

        // Events behind an in-memory gap are unknown, so they may be newer than
        // anything stored before it.
        if self.state.room_linked_chunk.rgap().is_some() {
            return Ok(RFindMapOutcome::ReachedGap);
        }

        let linked_chunk_id = LinkedChunkId::Room(&self.state.room_id);
        let first_chunk_id = self.state.room_linked_chunk.first_chunk().identifier();
        let mut prev_chunk_id = first_chunk_id;

        while let Some(chunk) =
            self.store.load_previous_chunk(linked_chunk_id, prev_chunk_id).await?
        {
            match chunk.content {
                ChunkContent::Gap(_) => return Ok(RFindMapOutcome::ReachedGap),
                ChunkContent::Items(events) => {
                    if let Some(found) = events.iter().rev().find_map(&mut predicate) {
                        return Ok(RFindMapOutcome::Found(found));
                    }
                }
            }

            prev_chunk_id = chunk.identifier;
        }

        Ok(RFindMapOutcome::ReachedStart { is_confirmed: self.state.has_paginated_to_start })
    }

    #[cfg(test)]
    pub fn is_dirty(&self) -> bool {
        EventCacheStoreLockGuard::is_dirty(&self.store)
    }
}

impl<'a> StateLockWriteGuard<'a, RoomEventCacheState> {
    /// Return a mutable reference to the underlying room linked chunk.
    pub fn room_linked_chunk_mut(&mut self) -> &mut EventLinkedChunk {
        &mut self.state.room_linked_chunk
    }

    /// Get the `waited_for_initial_prev_token` value.
    pub fn waited_for_initial_prev_token(&self) -> bool {
        self.state.waited_for_initial_prev_token
    }

    /// Get a mutable reference to the `waited_for_initial_prev_token` value.
    pub fn waited_for_initial_prev_token_mut(&mut self) -> &mut bool {
        &mut self.state.waited_for_initial_prev_token
    }

    /// Remember that the server has told us that nothing precedes the events we
    /// know.
    pub fn set_has_paginated_to_start(&mut self) {
        self.state.has_paginated_to_start = true;
    }

    /// See documentation of [`find_event`].
    pub async fn find_event(
        &self,
        event_id: &EventId,
    ) -> Result<Option<(EventLocation, Event)>, EventCacheError> {
        find_event(event_id, &self.room_id, &self.room_linked_chunk, &self.store).await
    }

    /// Reload the room: only the last events will be reloaded, shrinking the
    /// in-memory size of the cache.
    ///
    /// If `preprocessing` is set to [`ReloadPreprocessing::ForgetAll`], all
    /// events will be erased before reloaded.
    #[must_use = "Propagate `VectorDiff` updates via `RoomEventCacheUpdate`"]
    pub async fn reload(
        &mut self,
        preprocessing: ReloadPreprocessing,
    ) -> Result<Vec<VectorDiff<Event>>, EventCacheError> {
        // The stored events may not be the ones we knew.
        self.state.has_paginated_to_start = false;
        self.state.num_redactions += 1;

        match preprocessing {
            ReloadPreprocessing::ForgetAll => {
                // Clear the `LinkedChunk` and broadcast the updates to the
                // store.
                self.room_linked_chunk_mut().reset();
                self.propagate_changes().await?;

                self.clear_sent_events().await?;

                // Reset the pagination state too: pretend we never waited for
                // the initial prev-batch token, and indicate that we're not at
                // the start of the timeline, since we don't know about that
                // anymore.
                *self.waited_for_initial_prev_token_mut() = false;

                // Note: this may cancel an ongoing pagination.
                self.state
                    .pagination_status
                    .set(SharedPaginationStatus::Idle { hit_timeline_start: false });
            }

            ReloadPreprocessing::None => {
                let state = &mut *self.state;
                let event_ids = state.sent_events.reload(&self.store, &state.room_id).await?;
                state.update_sender.send_removed_sent_events(&state.room_id, event_ids);
            }
        }

        self.shrink_to_last_reloaded_chunk().await?;

        Ok(self.room_linked_chunk_mut().updates_as_vector_diffs())
    }

    /// If storage is enabled, unload all the chunks, then reloads only the last
    /// one.
    ///
    /// If storage's enabled, return a diff update that starts with a clear of
    /// all events; as a result, the caller may override any pending diff
    /// updates with the result of this function.
    ///
    /// Otherwise, returns `None`.
    #[instrument(skip(self))]
    async fn shrink_to_last_reloaded_chunk(&mut self) -> Result<(), EventCacheError> {
        // Attempt to load the last chunk.
        let linked_chunk_id = LinkedChunkId::Room(&self.state.room_id);

        let full_linked_chunk_metadata =
            match load_linked_chunk_metadata(&self.store, linked_chunk_id).await {
                Ok(metas) => metas,
                Err(err) => {
                    error!("error when reloading a linked chunk's metadata from the store: {err}");

                    // Try to clear storage for this room.
                    self.store
                        .handle_linked_chunk_updates(linked_chunk_id, vec![Update::Clear])
                        .await?;

                    // Restart with an empty linked chunk.
                    None
                }
            };

        let (last_chunk, chunk_identifier_generator) =
            match self.store.load_last_chunk(linked_chunk_id).await {
                Ok(pair) => pair,

                Err(err) => {
                    // If loading the last chunk failed, clear the entire linked
                    // chunk.
                    error!("error when reloading a linked chunk from memory: {err}");

                    // Clear storage for this room.
                    self.store
                        .handle_linked_chunk_updates(linked_chunk_id, vec![Update::Clear])
                        .await?;

                    // Restart with an empty linked chunk.
                    (None, ChunkIdentifierGenerator::new_from_scratch())
                }
            };

        debug!("unloading the linked chunk, and resetting it to its last chunk");

        // Remove all the chunks from the linked chunks, except for the last
        // one, and updates the chunk identifier generator.
        if let Err(err) = self.state.room_linked_chunk.shrink_to_last_reloaded_chunk(
            last_chunk,
            chunk_identifier_generator,
            full_linked_chunk_metadata,
        ) {
            error!("error when replacing the linked chunk: {err}");

            self.state.room_linked_chunk.reset();
            self.propagate_changes().await?;

            // Reset the pagination state too: pretend we never waited for the
            // initial prev-batch token, and indicate that we're not at the
            // start of the timeline, since we don't know about that anymore.
            self.state.waited_for_initial_prev_token = false;
            self.state.has_paginated_to_start = false;

            // Note: this may cancel an ongoing pagination.
            self.state
                .pagination_status
                .set(SharedPaginationStatus::Idle { hit_timeline_start: false });

            return Ok(());
        }

        // Let pagination observers know that we may have not reached the start
        // of the timeline. This may cancel an ongoing pagination.
        self.state
            .pagination_status
            .set(SharedPaginationStatus::Idle { hit_timeline_start: false });

        Ok(())
    }

    /// Automatically shrink the room if there are no more subscribers, as
    /// indicated by the atomic number of active subscribers.
    #[must_use = "Propagate `VectorDiff` updates via `RoomEventCacheUpdate`"]
    pub async fn auto_shrink_if_no_subscribers(
        &mut self,
    ) -> Result<Option<Vec<VectorDiff<Event>>>, EventCacheError> {
        let number_of_subscribers = self.state.subscribers_handle.count();

        trace!(number_of_subscribers, "received request to auto-shrink");

        if number_of_subscribers == 0 {
            // There is no more subscribers listening to this cache, we can
            // shrink the state to its last chunk to save memory.
            //
            // In theory, between the condition (`… == 0`) and this instruction,
            // a new subscriber could be created, creating a race, except that
            // this method takes a `&mut`, ensuring an exclusive access to the
            // state, ensuring no other subscribers can be created.
            self.shrink_to_last_reloaded_chunk().await?;

            Ok(Some(self.state.room_linked_chunk.updates_as_vector_diffs()))
        } else {
            Ok(None)
        }
    }

    /// Remove events by their position, in `EventLinkedChunk` and in
    /// `EventCacheStore`.
    ///
    /// This method is purposely isolated because it must ensure that positions
    /// are sorted appropriately or it can be disastrous.
    #[instrument(skip_all)]
    pub async fn remove_events(
        &mut self,
        in_memory_events: Vec<(OwnedEventId, Position)>,
        in_store_events: Vec<(OwnedEventId, Position)>,
    ) -> Result<(), EventCacheError> {
        // In-store events.
        if !in_store_events.is_empty() {
            let mut positions = in_store_events
                .into_iter()
                .map(|(_event_id, position)| position)
                .collect::<Vec<_>>();

            sort_positions_descending(&mut positions);

            let updates =
                positions.into_iter().map(|pos| Update::RemoveItem { at: pos }).collect::<Vec<_>>();

            self.apply_store_only_updates(updates).await?;
        }

        // In-memory events.
        if in_memory_events.is_empty() {
            // Nothing else to do, return early.
            return Ok(());
        }

        // `remove_events_by_position` is responsible of sorting positions.
        self.state
            .room_linked_chunk
            .remove_events_by_position(
                in_memory_events.into_iter().map(|(_event_id, position)| position).collect(),
            )
            .expect("failed to remove an event");

        self.propagate_changes().await
    }

    pub(super) async fn propagate_changes(&mut self) -> Result<(), EventCacheError> {
        let updates = self.state.room_linked_chunk.store_updates().take();

        self.send_updates_to_store(updates).await
    }

    /// Apply some updates that are effective only on the store itself.
    ///
    /// This method should be used only for updates that happen _outside_ the
    /// in-memory linked chunk. Such updates must be applied onto the ordering
    /// tracker as well as to the persistent storage.
    async fn apply_store_only_updates(
        &mut self,
        updates: Vec<Update<Event, Gap>>,
    ) -> Result<(), EventCacheError> {
        self.state.room_linked_chunk.order_tracker.map_updates(&updates);
        self.send_updates_to_store(updates).await
    }

    /// Replace a gap by older events, and by another gap before them, in the
    /// store only.
    ///
    /// None of the new chunks is loaded, so observers don't see a change.
    ///
    /// ## Arguments
    ///
    /// - `gap_identifier`: the gap to replace.
    /// - `next`: the chunk that comes after the gap.
    /// - `chunks`: all the chunks in the store, in their order.
    /// - `duplicates`: the stored events before the gap that are in `events`
    ///   too. They are removed, as are the chunks that this empties, and the
    ///   gaps after the first of them: the events of these gaps are in `events`.
    /// - `new_gap`: the gap to insert before `events`, if any.
    /// - `events`: the new events, from the oldest to the most recent one.
    pub(super) async fn replace_gap_in_store(
        &mut self,
        gap_identifier: ChunkIdentifier,
        next: ChunkIdentifier,
        chunks: &[ChunkMetadata],
        duplicates: Vec<(OwnedEventId, Position)>,
        new_gap: Option<Gap>,
        events: &[Event],
    ) -> Result<(), EventCacheError> {
        let (duplicate_ids, mut positions): (HashSet<_>, Vec<_>) = duplicates.into_iter().unzip();
        sort_positions_descending(&mut positions);

        let mut updates = Vec::new();
        let mut num_removed = HashMap::<_, usize>::new();
        for position in positions {
            *num_removed.entry(position.chunk_identifier()).or_default() += 1;
            updates.push(Update::RemoveItem { at: position });
        }

        let older_chunks = chunks.iter().take_while(|chunk| chunk.identifier != gap_identifier);
        let mut previous = None;
        let mut has_duplicates = false;
        for chunk in older_chunks {
            let num_removed = num_removed.get(&chunk.identifier).copied().unwrap_or_default();
            has_duplicates |= num_removed > 0;

            if has_duplicates && num_removed == chunk.num_items {
                updates.push(Update::RemoveChunk(chunk.identifier));
            } else {
                previous = Some(chunk.identifier);
            }
        }

        if let Some(gap) = new_gap {
            let new = self.state.room_linked_chunk.reserve_chunk_identifier();
            updates.push(Update::NewGapChunk { previous, new, next: Some(gap_identifier), gap });
            previous = Some(new);
        }

        // Chunks of the size of a page, or a pagination that goes back by a
        // number of pages would get further than without the backfill. Only the
        // oldest is smaller, or it wouldn't get as far.
        let (smaller, full) = events.split_at(events.len() % usize::from(BATCH_SIZE));
        let full = full.chunks(BATCH_SIZE.into());
        for items in once(smaller).filter(|items| !items.is_empty()).chain(full) {
            let new = self.state.room_linked_chunk.reserve_chunk_identifier();
            updates.push(Update::NewItemsChunk { previous, new, next: Some(gap_identifier) });
            updates.push(Update::PushItems { at: Position::new(new, 0), items: items.to_vec() });
            previous = Some(new);
        }

        updates.push(Update::RemoveChunk(gap_identifier));

        // The handlers have got the duplicates before, be it as new events or
        // as backfilled ones.
        let on_batch_persisted = self.state.on_batch_persisted.clone();
        let on_persisted: OnBatchPersisted = Arc::new(move |mut events, cause| {
            events.retain(|event| event.event_id().is_none_or(|id| !duplicate_ids.contains(id)));
            on_batch_persisted(events, cause)
        });

        // The store comes first: if it fails, what is in memory still matches.
        send_updates_to_store(
            &self.store,
            OwnedLinkedChunkId::Room(self.state.room_id.clone()),
            &self.state.linked_chunk_update_sender,
            on_persisted,
            EventHandlerCause::Backfilled,
            updates.clone(),
        )
        .await?;

        let linked_chunk = &mut self.state.room_linked_chunk;
        linked_chunk.order_tracker.map_updates(&updates);
        linked_chunk
            .forget_replaced_gap(gap_identifier, next, previous)
            .expect("only gaps come before a gap in memory, and `next` comes after it");

        Ok(())
    }

    async fn send_updates_to_store(
        &mut self,
        updates: Vec<Update<Event, Gap>>,
    ) -> Result<(), EventCacheError> {
        self.send_linked_chunk_updates_to_store(
            OwnedLinkedChunkId::Room(self.state.room_id.clone()),
            updates,
        )
        .await
    }

    async fn send_linked_chunk_updates_to_store(
        &mut self,
        linked_chunk_id: OwnedLinkedChunkId,
        updates: Vec<Update<Event, Gap>>,
    ) -> Result<(), EventCacheError> {
        send_updates_to_store(
            &self.store,
            linked_chunk_id,
            &self.state.linked_chunk_update_sender,
            self.state.on_batch_persisted.clone(),
            EventHandlerCause::Received,
            updates,
        )
        .await
    }

    /// Handle the result of a sync.
    ///
    /// It may send room event cache updates to the given sender, if it
    /// generated any of those.
    ///
    /// Returns `true` for the first part of the tuple if a new gap
    /// (previous-batch token) has been inserted, `false` otherwise.
    #[must_use = "Propagate `VectorDiff` updates via `RoomEventCacheUpdate`"]
    pub async fn handle_sync(
        &mut self,
        mut timeline: Timeline,
        read_receipt_event: &MaybeReceiptEventContent,
    ) -> Result<(bool, Vec<VectorDiff<Event>>), EventCacheError> {
        let mut prev_batch_token = timeline.prev_batch.take();

        let DeduplicationOutcome {
            all_events: events,
            in_memory_duplicated_event_ids,
            in_store_duplicated_event_ids,
            non_empty_all_duplicates: all_duplicates,
        } = filter_duplicate_events(
            &self.state.own_user_id,
            &self.store,
            LinkedChunkId::Room(&self.state.room_id),
            &self.state.room_linked_chunk,
            timeline.events,
        )
        .await?;

        // If the timeline isn't limited, and we already knew about some past
        // events, then this definitely knows what the timeline head is (either
        // we know about all the events persisted in storage, or we have a gap
        // somewhere). In this case, we can ditch the previous-batch token,
        // which is an optimization to avoid unnecessary future back-pagination
        // requests.
        //
        // We can also ditch it if we knew about all the events that came from
        // sync, namely, they were all deduplicated. In this case, using the
        // previous-batch token would only result in fetching other events we
        // knew about. This is slightly incorrect in the presence of network
        // splits, but this has shown to be Good Enough™.
        if !timeline.limited && self.state.room_linked_chunk.events().next().is_some()
            || all_duplicates
        {
            prev_batch_token = None;
        }

        if all_duplicates {
            // No new events and no gap (per the previous check), thus no need
            // to change the room state. We're done!
            //
            // We might have a new read receipt, though! If that's the case,
            // handle it for unread counts tracking.
            //
            // Post-process the ephemeral events.
            self.post_process_upserted_events(empty(), read_receipt_event.as_ref()).await?;

            // A backfill may have brought them, so the handlers may still wait
            // for them.
            let on_loaded = self.state.on_batch_persisted.clone();
            on_loaded(events.iter().collect(), EventHandlerCause::Loaded).await;

            return Ok((false, Vec::new()));
        }

        let has_new_gap = prev_batch_token.is_some();

        // If we've never waited for an initial previous-batch token, and we've
        // now inserted a gap, no need to wait for a previous-batch token later.
        if !self.state.waited_for_initial_prev_token && has_new_gap {
            self.state.waited_for_initial_prev_token = true;
        }

        // Remove the old duplicated events.
        //
        // We don't have to worry the removals can change the position of the
        // existing events, because we are pushing all _new_ `events` at the
        // back.
        self.remove_events(in_memory_duplicated_event_ids, in_store_duplicated_event_ids).await?;

        self.state.room_linked_chunk.push_live_events(
            prev_batch_token.map(|prev_token| Gap { token: prev_token }),
            &events,
        );

        // Update the store.
        self.propagate_changes().await?;

        // Post-process newly inserted events.
        self.post_process_upserted_events(events.iter(), read_receipt_event.as_ref()).await?;

        if timeline.limited && has_new_gap {
            // If there was a previous batch token for a limited timeline,
            // unload the chunks so it only contains the last one; otherwise,
            // there might be a valid gap in between, and observers may not
            // render it (yet).
            //
            // We must do this _after_ persisting these events to storage.
            self.shrink_to_last_reloaded_chunk().await?;
        }

        let timeline_event_diffs = self.room_linked_chunk.updates_as_vector_diffs();

        Ok((has_new_gap, timeline_event_diffs))
    }

    async fn send_sent_events_updates_to_store(
        &mut self,
        updates: Vec<Update<Event, Gap>>,
    ) -> Result<(), EventCacheError> {
        self.send_linked_chunk_updates_to_store(
            OwnedLinkedChunkId::Sent(self.state.room_id.clone()),
            updates,
        )
        .await
    }

    /// Remember an event our user has sent, until a sync or a pagination brings
    /// it.
    ///
    /// It does nothing if the event is already known. Otherwise, it returns the
    /// updates of the room linked chunk, which can only change if the event is
    /// a redaction.
    #[must_use = "Propagate `VectorDiff` updates via `RoomEventCacheUpdate`"]
    pub async fn insert_sent_event(
        &mut self,
        event: Event,
    ) -> Result<Option<Vec<VectorDiff<Event>>>, EventCacheError> {
        let Some(event_id) = event.event_id() else {
            return Ok(None);
        };

        if self.state.sent_event(event_id).is_some() {
            return Ok(None);
        }

        // A sync may have brought the event before the server has replied to
        // the request that sent it.
        let is_in_room = !self
            .store
            .filter_duplicated_events(
                LinkedChunkId::Room(&self.state.room_id),
                vec![event_id.to_owned()],
            )
            .await?
            .is_empty();

        if is_in_room {
            return Ok(None);
        }

        let updates = self.state.sent_events.push(event.clone());
        self.send_sent_events_updates_to_store(updates).await?;

        self.maybe_apply_new_redaction(&event).await?;

        Ok(Some(self.state.room_linked_chunk.updates_as_vector_diffs()))
    }

    /// Forget the sent events that a pagination, or a sync, has brought.
    pub async fn remove_received_sent_events(
        &mut self,
        event_ids: &[OwnedEventId],
    ) -> Result<(), EventCacheError> {
        let updates = self.state.sent_events.remove_received(event_ids);
        self.send_sent_events_updates_to_store(updates).await
    }

    /// Forget the sent events that are in a gap, now that a sync has brought
    /// new events.
    ///
    /// Return their IDs.
    #[must_use = "Propagate the IDs via `RoomEventCacheUpdate`"]
    pub async fn remove_skipped_sent_events(
        &mut self,
        limited: bool,
    ) -> Result<Vec<OwnedEventId>, EventCacheError> {
        let (event_ids, updates) = self.state.sent_events.remove_skipped(limited);
        self.send_sent_events_updates_to_store(updates).await?;

        Ok(event_ids)
    }

    /// Forget all the sent events.
    ///
    /// Observers are notified.
    pub async fn clear_sent_events(&mut self) -> Result<(), EventCacheError> {
        let (event_ids, updates) = self.state.sent_events.clear();
        self.send_sent_events_updates_to_store(updates).await?;
        self.state.update_sender.send_removed_sent_events(&self.state.room_id, event_ids);

        Ok(())
    }

    // --------------------------------------------
    //
    // ## Utility methods

    /// Post-process newly inserted or updated events.
    pub(super) async fn post_process_upserted_events<'i, I>(
        &mut self,
        events: I,
        receipt_event: Option<&ReceiptEventContent>,
    ) -> Result<(), EventCacheError>
    where
        I: Iterator<Item = &'i Event>,
    {
        self.apply_redactions_and_save_bundled_events(events, EventHandlerCause::Received).await?;

        self.update_read_receipts(receipt_event).await?;

        Ok(())
    }

    /// The part of [`Self::post_process_upserted_events`] that is also needed
    /// for events that are only in the store.
    ///
    /// `cause` is what the event handlers learn for the bundled events.
    pub(super) async fn apply_redactions_and_save_bundled_events<'i, I>(
        &mut self,
        events: I,
        cause: EventHandlerCause,
    ) -> Result<(), EventCacheError>
    where
        I: Iterator<Item = &'i Event>,
    {
        #[cfg(feature = "e2e-encryption")]
        let room: Option<crate::Room> = self.state.weak_room.get();

        for event in events {
            // Handle redaction.
            self.maybe_apply_new_redaction(event).await?;

            #[cfg_attr(not(feature = "e2e-encryption"), allow(unused_mut))]
            if let Some(mut bundled_thread) = event.bundled_latest_thread_event() {
                // Attempt to decrypt the bundled thread event in place. No-op
                // if unencrypted or we know concretely why it
                // can't be decrypted.
                #[cfg(feature = "e2e-encryption")]
                redecryptor::try_decrypt_in_place(&mut bundled_thread, room.as_ref()).await;
                self.save_events_with_cause([bundled_thread], cause).await?;
            }
        }

        Ok(())
    }

    /// Update the unread counts if some of the loaded events must not be
    /// counted because their sender is ignored.
    pub async fn recount_after_ignored_users_change(&mut self) -> Result<(), EventCacheError> {
        let Some(room) = self.state.weak_room.get() else {
            return Ok(());
        };

        let client = room.client();
        let has_ignored_event = self
            .state
            .room_linked_chunk
            .events()
            .any(|(_pos, event)| client.is_from_ignored_user(event.raw()));

        if has_ignored_event { self.update_read_receipts(None).await } else { Ok(()) }
    }

    /// Update read receipts for all events in the room, based on the current
    /// state of the in-memory linked chunk.
    pub async fn update_read_receipts(
        &mut self,
        receipt_event: Option<&ReceiptEventContent>,
    ) -> Result<(), EventCacheError> {
        let Some(room) = self.state.weak_room.get() else {
            debug!("can't update read receipts: client's closing");
            return Ok(());
        };

        let prev_read_receipts = room.read_receipts().clone();
        let mut read_receipts = prev_read_receipts.clone();

        let client = room.client();
        let event_filter = RoomReadReceiptEventFilter::new(&self.state, &client);

        compute_unread_counts(
            &self.state.own_user_id,
            receipt_event,
            &self.state.room_linked_chunk,
            &event_filter,
            &mut read_receipts,
            self.state.back_pagination_queue.as_ref(),
        )
        .await;

        if prev_read_receipts != read_receipts {
            // The read receipt has changed! Do a little dance to update the
            // `RoomInfo` in the state store, and then in the room itself, so
            // that observers can be notified of the change.
            let result = room
                .update_and_save_room_info(|mut room_info| {
                    room_info.set_read_receipts(read_receipts);
                    (room_info, RoomInfoNotableUpdateReasons::READ_RECEIPT)
                })
                .await;

            if let Err(error) = result {
                error!(room_id = ?room.room_id(), ?error, "Failed to save the changes");
            }
        }

        Ok(())
    }

    /// Replaces a single event, be it saved in memory or in the store.
    ///
    /// If it was saved in memory, this will emit a notification to observers
    /// that a single item has been replaced. Otherwise, such a notification is
    /// not emitted, because observers are unlikely to observe the store updates
    /// directly.
    pub async fn replace_event_at(
        &mut self,
        location: EventLocation,
        event: Event,
    ) -> Result<(), EventCacheError> {
        match location {
            EventLocation::Memory(position) => {
                self.state
                    .room_linked_chunk
                    .replace_event_at(position, event)
                    .expect("should have been a valid position of an item");
                // We just changed the in-memory representation; synchronize
                // this with the store.
                self.propagate_changes().await?;
            }
            EventLocation::Store => {
                self.state.sent_events.replace(&event);
                self.save_events([event]).await?;
            }
        }

        Ok(())
    }

    /// If the given event is a redaction, try to retrieve the to-be-redacted
    /// event in the chunk, and replace it by the redacted form.
    #[instrument(skip_all)]
    async fn maybe_apply_new_redaction(&mut self, event: &Event) -> Result<(), EventCacheError> {
        let Some(target_event_id) =
            extract_redaction_target(event.raw(), &self.room_version_rules.redaction)
        else {
            trace!("missing target event id from the redaction event");
            return Ok(());
        };

        self.state.num_redactions += 1;

        // Replace the redacted event by a redacted form, if we knew about it.
        let Some((location, mut target_event)) = self.find_event(&target_event_id).await? else {
            trace!("redacted event is missing from the linked chunk");
            return Ok(());
        };

        let target_event_raw = target_event.raw();

        // Don't redact already redacted events.
        if let Ok(deserialized) = target_event_raw.deserialize()
            && deserialized.is_redacted()
        {
            return Ok(());
        }

        if let Some(redacted_event) = apply_redaction(
            target_event_raw,
            event.raw().cast_ref_unchecked::<SyncRoomRedactionEvent>(),
            &self.room_version_rules.redaction,
        ) {
            // It's safe to cast `redacted_event` here:
            //
            // - either the event was an `AnyTimelineEvent` cast to
            //   `AnySyncTimelineEvent` when calling .raw(), so it's still one
            //   under the hood.
            // - or it wasn't, and it's a plain `AnySyncTimelineEvent` in this
            //   case.
            target_event.replace_raw(redacted_event.cast_unchecked());

            self.replace_event_at(location, target_event.clone()).await?;
        }

        Ok(())
    }

    /// Try to locate the events in the linked chunk corresponding to the given
    /// list of resolved events, and replace them, while alerting observers
    /// about the update.
    #[cfg(feature = "e2e-encryption")]
    #[must_use = "Propagate `VectorDiff` updates via `TimelineVectorDiffs`"]
    pub(in super::super::super) async fn replace_in_memory_utds(
        &mut self,
        resolved_events: &[MaybeResolvedEvent],
    ) -> Result<Option<Vec<VectorDiff<Event>>>, EventCacheError> {
        Ok(if self.room_linked_chunk_mut().replace_utds(resolved_events) {
            // Drain the updates to the store, events have already been updated
            // with `save_events`!
            let _ = self.room_linked_chunk_mut().store_updates().take();

            self.post_process_upserted_events(
                resolved_events.iter().filter_map(|resolved_event| resolved_event.as_resolved()),
                // Read receipt events aren't encrypted, so we can't have
                // decrypted a new one here. As a result, we don't have any new
                // receipt events to post-process, so we can just pass `None`
                // here.
                //
                // Note: read receipts may be updated anyhow in the
                // post-processing step, as the redecryption may have decrypted
                // some events that don't count as unreads.
                None,
            )
            .await?;

            Some(self.room_linked_chunk_mut().updates_as_vector_diffs())
        } else {
            None
        })
    }

    /// Save events into the database, without notifying observers.
    pub async fn save_events(
        &mut self,
        events: impl IntoIterator<Item = Event>,
    ) -> Result<(), EventCacheError> {
        self.save_events_with_cause(events, EventHandlerCause::Received).await
    }

    /// Like [`Self::save_events`], and tells the event handlers the cause.
    pub(in super::super::super) async fn save_events_with_cause(
        &mut self,
        events: impl IntoIterator<Item = Event>,
        cause: EventHandlerCause,
    ) -> Result<(), EventCacheError> {
        let store = self.store.clone();
        let room_id = self.state.room_id.clone();
        let on_persisted = self.state.on_batch_persisted.clone();
        let events = events.into_iter().collect::<Vec<_>>();

        // Spawn a task so the save is uninterrupted by task cancellation.
        spawn(async move {
            if !events.is_empty() {
                on_persisted(events.iter().collect(), cause).await;
            }

            for event in &events {
                store.save_event(&room_id, event.clone()).await?;
            }

            super::Result::Ok(())
        })
        .await
        .expect("joining failed")?;

        Ok(())
    }

    #[cfg(test)]
    pub fn is_dirty(&self) -> bool {
        EventCacheStoreLockGuard::is_dirty(&self.store)
    }
}

#[cfg(test)]
mod tests {
    use matrix_sdk_base::RoomState;
    use matrix_sdk_test::{async_test, event_factory::EventFactory};
    use ruma::{event_id, room_id, user_id};

    use crate::test_utils::logged_in_client;

    #[async_test]
    async fn test_save_event() {
        let client = logged_in_client(None).await;
        let room_id = room_id!("!galette:saucisse.bzh");

        let f = EventFactory::new().room(room_id).sender(user_id!("@ben:saucisse.bzh"));
        let event_id = event_id!("$1");

        client.base_client().get_or_create_room(room_id, RoomState::Joined);
        let event_cache = client.event_cache().unwrap();

        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();
        room_event_cache
            .inner
            .state
            .write()
            .await
            .unwrap()
            .save_events([f.text_msg("hey there").event_id(event_id).into()])
            .await
            .unwrap();

        // Retrieving the event at the room-wide cache works.
        assert!(room_event_cache.find_event(event_id).await.unwrap().is_some());
    }
}
