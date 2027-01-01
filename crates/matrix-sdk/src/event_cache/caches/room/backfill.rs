//! Loads a room's older events into the store, without loading them in memory.

use std::{collections::HashSet, sync::Arc};

use matrix_sdk_base::{
    deserialized_responses::TimelineEventKind,
    event_cache::{Event, Gap},
    linked_chunk::{ChunkContent, ChunkIdentifier, LinkedChunkId, RawChunk},
};
use tokio_util::sync::CancellationToken;

use super::{
    super::{
        super::{
            EventsOrigin, Result,
            deduplicator::{DeduplicationOutcome, filter_duplicate_events},
            persistence::load_linked_chunk_metadata,
            states::StateLockWriteGuard,
        },
        TimelineVectorDiffs,
        pagination::{BackPaginationOutcome, PaginatedCache},
    },
    RoomEventCacheGenericUpdate, RoomEventCacheInner, RoomEventCacheState, RoomEventCacheUpdate,
};

/// What [`RoomBackfill::next_page`] has found.
pub(in super::super::super) enum BackfillPage {
    /// The events of the next chunk in the store.
    Events(BackPaginationOutcome),

    /// The server has sent a page without new events, and has older ones.
    Empty,

    /// The room has no event yet, or none after its newest gap. A backfill
    /// doesn't bring a room's newest event, which could be one that a sync is
    /// about to bring.
    NoNewestEvent,

    /// The backfill has been cancelled.
    Cancelled,
}

/// Goes through a room's events in the store, from the newest to the oldest
/// one, and fills the gaps from the server. See [`EventCache::backfill_room`].
///
/// [`EventCache::backfill_room`]: super::super::super::EventCache::backfill_room
pub(in super::super::super) struct RoomBackfill {
    room: Arc<RoomEventCacheInner>,

    /// Once this is cancelled, nothing more is stored, also if the server's
    /// answer is there already and only waits for the lock on the state.
    token: CancellationToken,

    /// The last chunk of events that we have gone through.
    current: Option<ChunkIdentifier>,
}

impl RoomBackfill {
    pub(super) fn new(room: Arc<RoomEventCacheInner>, token: CancellationToken) -> Self {
        Self { room, token, current: None }
    }

    /// Go through the next, older, events.
    pub(in super::super::super) async fn next_page(
        &mut self,
        batch_size: u16,
    ) -> Result<BackfillPage> {
        loop {
            let (gap_identifier, next, gap, num_redactions) = {
                let state = self.room.state.write().await?;

                if self.token.is_cancelled() {
                    return Ok(BackfillPage::Cancelled);
                }

                let Some(chunk) = self.previous_chunk(&state).await? else {
                    let Some(current) = self.current else {
                        return Ok(BackfillPage::NoNewestEvent);
                    };

                    let linked_chunk_id = LinkedChunkId::Room(&state.state.room_id);
                    let chunks = load_linked_chunk_metadata(&state.store, linked_chunk_id).await?;

                    if chunks.into_iter().flatten().any(|chunk| chunk.identifier == current) {
                        return Ok(BackfillPage::Events(BackPaginationOutcome {
                            reached_start: true,
                            events: Vec::new(),
                        }));
                    }

                    // The room has been cleared, or the chunk was emptied.
                    self.current = None;
                    continue;
                };

                match chunk.content {
                    ChunkContent::Items(events)
                        if events.is_empty()
                            && chunk.previous.is_none()
                            && chunk.next.is_none() =>
                    {
                        return Ok(BackfillPage::NoNewestEvent);
                    }

                    ChunkContent::Items(mut events) => {
                        self.current = Some(chunk.identifier);
                        events.reverse();

                        return Ok(BackfillPage::Events(BackPaginationOutcome {
                            reached_start: chunk.previous.is_none(),
                            events,
                        }));
                    }

                    ChunkContent::Gap(gap) => {
                        let Some(next) = chunk.next else {
                            return Ok(BackfillPage::NoNewestEvent);
                        };

                        (chunk.identifier, next, gap, state.state.num_redactions)
                    }
                }
            };

            let prev_token = Some(gap.token.clone());
            let response = tokio::select! {
                biased;
                () = self.token.cancelled() => return Ok(BackfillPage::Cancelled),
                response = self.room.paginate_backwards_with_network(batch_size, &prev_token) => {
                    response?
                }
            };
            let Some((events, new_token)) = response else {
                // The client is shutting down.
                return Ok(BackfillPage::Cancelled);
            };

            let mut state = self.room.state.write().await?;

            if self.token.is_cancelled() {
                return Ok(BackfillPage::Cancelled);
            }

            // A pagination may have filled the gap in the meantime, or the room
            // may have been cleared.
            let is_still_there = self.previous_chunk(&state).await?.is_some_and(|chunk| {
                chunk.identifier == gap_identifier
                    && matches!(&chunk.content, ChunkContent::Gap(Gap { token }) if *token == gap.token)
            });
            if !is_still_there {
                continue;
            }

            // The page may have events from before they were redacted. Ask again.
            if state.state.num_redactions != num_redactions {
                continue;
            }

            state.state.is_backfilling = true;
            let has_events = self.store(&mut state, gap_identifier, next, events, new_token).await;
            state.state.is_backfilling = false;

            if !has_events? {
                return Ok(BackfillPage::Empty);
            }
        }
    }

    /// Load the chunk before [`Self::current`], or the newest one.
    async fn previous_chunk(
        &self,
        state: &StateLockWriteGuard<'_, RoomEventCacheState>,
    ) -> Result<Option<RawChunk<Event, Gap>>> {
        let linked_chunk_id = LinkedChunkId::Room(&state.state.room_id);

        Ok(match self.current {
            Some(current) => state.store.load_previous_chunk(linked_chunk_id, current).await?,
            None => state.store.load_last_chunk(linked_chunk_id).await?.0,
        })
    }

    /// Store the server's answer, which is from the newest to the oldest event.
    ///
    /// Returns whether we got any closer to the start: if so, the next chunks
    /// have what is new.
    async fn store(
        &self,
        state: &mut StateLockWriteGuard<'_, RoomEventCacheState>,
        gap_identifier: ChunkIdentifier,
        next: ChunkIdentifier,
        events: Vec<Event>,
        new_token: Option<String>,
    ) -> Result<bool> {
        let server_reached_start = new_token.is_none();
        let linked_chunk_id = LinkedChunkId::Room(&state.state.room_id);

        let DeduplicationOutcome {
            all_events: mut events,
            in_memory_duplicated_event_ids,
            in_store_duplicated_event_ids,
            non_empty_all_duplicates: all_duplicates,
        } = filter_duplicate_events(
            &state.state.own_user_id,
            &state.store,
            linked_chunk_id,
            state.room_linked_chunk(),
            events,
        )
        .await?;
        let chunks =
            load_linked_chunk_metadata(&state.store, linked_chunk_id).await?.unwrap_or_default();

        let received_event_ids = events
            .iter()
            .filter_map(|event| event.event_id().map(ToOwned::to_owned))
            .collect::<Vec<_>>();

        let older_chunks = chunks
            .iter()
            .map(|chunk| chunk.identifier)
            .take_while(|identifier| *identifier != gap_identifier)
            .collect::<HashSet<_>>();
        let (mut older_duplicates, newer_duplicates): (Vec<_>, Vec<_>) =
            in_memory_duplicated_event_ids
                .into_iter()
                .chain(in_store_duplicated_event_ids)
                .partition(|(_, position)| older_chunks.contains(&position.chunk_identifier()));

        // Events that come after the gap stay where they are: they may be in
        // memory.
        let newer_duplicates =
            newer_duplicates.into_iter().map(|(event_id, _)| event_id).collect::<HashSet<_>>();
        events.retain(|event| event.event_id().is_some_and(|id| !newer_duplicates.contains(id)));

        // Those before the gap move to the new chunks, as in a pagination,
        // since the page can also have events between and before them. If all of
        // the page is known, nothing is missing there, and the gap goes.
        if all_duplicates {
            events.clear();
            older_duplicates.clear();
        }

        // They stay as they are stored, unless they aren't encrypted or the
        // server has redacted them since. A late key may have come meanwhile:
        // only the redecryptor tells the handlers that an event which they know
        // is decrypted now.
        let older_duplicate_ids =
            older_duplicates.iter().map(|(event_id, _)| event_id).collect::<HashSet<_>>();
        for event in &mut events {
            if !matches!(event.kind, TimelineEventKind::PlainText { .. })
                && let Some(event_id) = event.event_id()
                && older_duplicate_ids.contains(&event_id.to_owned())
                && let Some((_, stored)) = state.find_event(event_id).await?
            {
                *event = stored;
            }
        }

        let new_gap = new_token.filter(|_| !all_duplicates).map(|token| Gap { token });
        let has_new_gap = new_gap.is_some();

        let topo_ordered_events = events.iter().rev().cloned().collect::<Vec<_>>();

        // First, as nothing would do it later: these events are known once they
        // are stored. The server has redacted those of this page itself.
        state.apply_redactions_and_save_bundled_events(topo_ordered_events.iter()).await?;

        state
            .replace_gap_in_store(
                gap_identifier,
                next,
                &chunks,
                older_duplicates,
                new_gap,
                &topo_ordered_events,
            )
            .await?;

        if server_reached_start {
            state.set_has_paginated_to_start();
        }

        state.remove_received_sent_events(&received_event_ids).await?;

        // None, unless one of these events redacts one that is in memory.
        let diffs = state.room_linked_chunk_mut().updates_as_vector_diffs();
        if !diffs.is_empty() {
            self.room.update_sender.send(
                RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs {
                    diffs,
                    origin: EventsOrigin::Pagination,
                }),
                None,
            );
        }

        // Nobody else learns of the events that are only in the store.
        let _ = self
            .room
            .update_sender
            .generic_update_sender()
            .send(RoomEventCacheGenericUpdate { room_id: self.room.room_id.clone() });

        Ok(!events.is_empty() || !has_new_gap)
    }
}
