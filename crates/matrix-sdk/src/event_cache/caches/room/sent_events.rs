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

use matrix_sdk_base::{
    event_cache::{Event, Gap, store::EventCacheStoreLockGuard},
    linked_chunk::{ChunkContent, ChunkIdentifier, LinkedChunkId, Position, Update},
};
use ruma::{EventId, OwnedEventId, RoomId};
use tracing::error;

use super::super::super::EventCacheError;

/// The events our user has sent, that neither a sync nor a pagination has
/// brought yet, from the oldest to the most recent.
///
/// Only the server knows the position of an event in the room. That's why these
/// events aren't added to the linked chunk of the room: it only contains what a
/// sync or a pagination has brought, in the order of the server.
///
/// They are persisted as [`LinkedChunkId::Sent`], in a single chunk: the index
/// of an event in this collection is its index in the chunk.
#[derive(Default)]
pub(super) struct SentEvents(Vec<SentEvent>);

struct SentEvent {
    event: Event,

    /// Whether a sync might have skipped this event, because it was limited.
    ///
    /// The response of a limited sync may have been built before the event was
    /// sent. That's why the event is only forgotten if the next sync doesn't
    /// bring it either.
    skipped: bool,
}

impl SentEvent {
    fn is(&self, event_id: &EventId) -> bool {
        self.event.event_id() == Some(event_id)
    }
}

impl SentEvents {
    /// Load the events from the store.
    ///
    /// A previous process may have missed that a sync has skipped them, hence
    /// they are all considered as skipped.
    pub async fn load(
        store: &EventCacheStoreLockGuard,
        room_id: &RoomId,
    ) -> Result<Self, EventCacheError> {
        let linked_chunk_id = LinkedChunkId::Sent(room_id);

        let chunks = match store.load_all_chunks(linked_chunk_id).await {
            Ok(chunks) => chunks,
            Err(err) => {
                error!("error when loading the sent events from the store: {err}");

                store.handle_linked_chunk_updates(linked_chunk_id, vec![Update::Clear]).await?;

                return Ok(Self::default());
            }
        };

        Ok(Self(
            chunks
                .into_iter()
                .filter_map(|chunk| match chunk.content {
                    ChunkContent::Items(events) => Some(events),
                    ChunkContent::Gap(_) => None,
                })
                .flatten()
                .map(|event| SentEvent { event, skipped: true })
                .collect(),
        ))
    }

    /// Load the events from the store again, because another process may have
    /// changed them.
    ///
    /// Return the IDs of the events that are gone.
    pub async fn reload(
        &mut self,
        store: &EventCacheStoreLockGuard,
        room_id: &RoomId,
    ) -> Result<Vec<OwnedEventId>, EventCacheError> {
        let previous = std::mem::replace(self, Self::load(store, room_id).await?);

        for sent_event in &mut self.0 {
            sent_event.skipped = sent_event.event.event_id().is_some_and(|event_id| {
                previous.0.iter().any(|previous| previous.is(event_id) && previous.skipped)
            });
        }

        Ok(previous
            .events()
            .filter_map(|event| event.event_id())
            .filter(|event_id| self.get(event_id).is_none())
            .map(ToOwned::to_owned)
            .collect())
    }

    /// Get all the events.
    pub fn events(&self) -> impl DoubleEndedIterator<Item = &Event> {
        self.0.iter().map(|sent_event| &sent_event.event)
    }

    /// Get an event.
    pub fn get(&self, event_id: &EventId) -> Option<&Event> {
        self.events().find(|event| event.event_id() == Some(event_id))
    }

    /// Add an event at the end.
    #[must_use = "Propagate the updates to the store"]
    pub fn push(&mut self, event: Event) -> Vec<Update<Event, Gap>> {
        let mut updates = Vec::new();

        if self.0.is_empty() {
            // The chunk may exist, but be empty.
            updates.extend([
                Update::Clear,
                Update::NewItemsChunk { previous: None, new: ChunkIdentifier::new(0), next: None },
            ]);
        }

        updates.push(Update::PushItems {
            at: Position::new(ChunkIdentifier::new(0), self.0.len()),
            items: vec![event.clone()],
        });
        self.0.push(SentEvent { event, skipped: false });

        updates
    }

    /// Replace an event by another version of itself.
    ///
    /// The content of the events is shared in the store, so there is nothing to
    /// update there.
    pub fn replace(&mut self, event: &Event) {
        if let Some(sent_event) = self
            .0
            .iter_mut()
            .find(|sent_event| event.event_id().is_some_and(|event_id| sent_event.is(event_id)))
        {
            sent_event.event = event.clone();
        }
    }

    /// Remove the events for which `predicate` returns `true`.
    #[must_use = "Propagate the updates to the store"]
    fn remove_if(
        &mut self,
        mut predicate: impl FnMut(&SentEvent) -> bool,
    ) -> (Vec<OwnedEventId>, Vec<Update<Event, Gap>>) {
        let mut event_ids = Vec::new();
        let mut updates = Vec::new();

        // From the last to the first, so that a removal doesn't change the
        // position of the next ones to remove.
        for index in (0..self.0.len()).rev() {
            if predicate(&self.0[index]) {
                let sent_event = self.0.remove(index);

                event_ids.extend(sent_event.event.event_id().map(ToOwned::to_owned));
                updates
                    .push(Update::RemoveItem { at: Position::new(ChunkIdentifier::new(0), index) });
            }
        }

        (event_ids, updates)
    }

    /// Remove the events that a sync or a pagination has brought.
    #[must_use = "Propagate the updates to the store"]
    pub fn remove_received(&mut self, event_ids: &[OwnedEventId]) -> Vec<Update<Event, Gap>> {
        self.remove_if(|sent_event| {
            sent_event.event.event_id().is_some_and(|id| event_ids.iter().any(|other| other == id))
        })
        .1
    }

    /// Remove the events that are in a gap, now that a sync has brought new
    /// events, and [`Self::remove_received`] has been called.
    ///
    /// Return their IDs.
    #[must_use = "Propagate the updates to the store"]
    pub fn remove_skipped(
        &mut self,
        limited: bool,
    ) -> (Vec<OwnedEventId>, Vec<Update<Event, Gap>>) {
        let removed = self.remove_if(|sent_event| sent_event.skipped);

        if limited {
            for sent_event in &mut self.0 {
                sent_event.skipped = true;
            }
        }

        removed
    }

    /// Remove all the events.
    ///
    /// Return their IDs.
    #[must_use = "Propagate the updates to the store"]
    pub fn clear(&mut self) -> (Vec<OwnedEventId>, Vec<Update<Event, Gap>>) {
        let event_ids =
            self.events().filter_map(|event| event.event_id().map(ToOwned::to_owned)).collect();

        self.0.clear();

        (event_ids, vec![Update::Clear])
    }
}
