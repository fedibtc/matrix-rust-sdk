// Copyright 2025 The Matrix.org Foundation C.I.C.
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

//! The Redecryptor (affectionately known as R2D2) is a layer and long-running
//! background task which handles redecryption of events in case we couldn't
//! decrypt them immediately.
//!
//! There are various reasons why a room key might not be available immediately
//! when the event becomes available:
//!     - The to-device message containing the room key just arrives late, i.e.
//!       after the room event.
//!     - The event is a historic event and we need to first download the room
//!       key from the backup.
//!     - The event is a historic event in a previously unjoined room, we need
//!       to receive historic room keys as defined in [MSC3061].
//!
//! R2D2 listens to the [`OlmMachine`] for received room keys and new
//! m.room_key.withheld events.
//!
//! If a new room key has been received, it attempts to find any UTDs in the
//! [`EventCache`]. If R2D2 decrypts any UTDs from the event cache, it will
//! replace the events in the cache and send out new [`RoomEventCacheUpdate`]s
//! to any of its listeners.
//!
//! If a new withheld info has been received, it attempts to find any relevant
//! events and updates the [`EncryptionInfo`] of an event.
//!
//! There's an additional gotcha: the [`OlmMachine`] might get recreated by
//! calls to [`BaseClient::regenerate_olm()`]. When this happens, we will
//! receive a `None` on the room keys stream and we need to re-listen to it.
//!
//! Another gotcha is that room keys might be received on another process if the
//! [`Client`] is operating on a Apple iOS device. A separate process is used
//! in this case to receive push notifications. In this case, the room key will
//! be received and R2D2 won't get notified about it. To work around this,
//! decryption requests can be explicitly sent to R2D2.
//!
//! The final gotcha is that a room key might be received just in between the
//! time the event was initially tried to be decrypted and the time it took to
//! persist it in the event cache. To handle this race condition, R2D2 listens
//! to the event cache and attempts to decrypt any UTDs the event cache
//! persists.
//!
//! In the graph below, the Timeline block is meant to be the `Timeline` from
//! the `matrix-sdk-ui` crate, but it could be any other listener that
//! subscribes to [`RedecryptorReport`] stream.
//!
//! ```markdown
//! 
//!      .----------------------.
//!     |                        |
//!     |      Beeb, boop!       |
//!     |                        .
//!      ----------------------._ \
//!                               -;  _____
//!                                 .`/L|__`.
//!                                / =[_]O|` \
//!                                |"+_____":|
//!                              __:='|____`-:__
//!                             ||[] ||====|| []||
//!                             ||[] ||====|| []||
//!                             |:== ||====|| ==:|
//!                             ||[] ||====|| []||
//!                             ||[] ||====|| []||
//!                            _||_  ||====||  _||_
//!                           (====) |:====:| (====)
//!                            }--{  | |  | |  }--{
//!                           (____) |_|  |_| (____)
//!
//!                              ┌─────────────┐
//!                              │             │
//!                  ┌───────────┤   Timeline  │◄────────────┐
//!                  │           │             │             │
//!                  │           └──────▲──────┘             │
//!                  │                  │                    │
//!                  │                  │                    │
//!                  │                  │                    │
//!              Decryption             │                Redecryptor
//!                request              │                  report
//!                  │        RoomEventCacheUpdates          │
//!                  │                  │                    │
//!                  │                  │                    │
//!                  │      ┌───────────┴───────────┐        │
//!                  │      │                       │        │
//!                  └──────►         R2D2          │────────┘
//!                         │                       │
//!                         └──▲─────────────────▲──┘
//!                            │                 │
//!                            │                 │
//!                            │                 │
//!                         Received        Received room
//!                          events          keys stream
//!                            │                 │
//!                            │                 │
//!                            │                 │
//!                    ┌───────┴──────┐  ┌───────┴──────┐
//!                    │              │  │              │
//!                    │  Event Cache │  │  OlmMachine  │
//!                    │              │  │              │
//!                    └──────────────┘  └──────────────┘
//! ```
//!
//! [MSC3061]: https://github.com/matrix-org/matrix-spec/pull/1655#issuecomment-2213152255

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    iter,
    pin::{Pin, pin},
    sync::Weak,
};

use as_variant::as_variant;
use futures_core::Stream;
use futures_util::{StreamExt, future::try_join_all};
#[cfg(feature = "e2e-encryption")]
use matrix_sdk_base::deserialized_responses::UnableToDecryptReason;
#[cfg(doc)]
use matrix_sdk_base::{BaseClient, crypto::OlmMachine};
use matrix_sdk_base::{
    crypto::{
        store::types::{RoomKeyInfo, RoomKeyWithheldInfo},
        types::events::room::encrypted::EncryptedEvent,
    },
    deserialized_responses::{DecryptedRoomEvent, TimelineEvent, TimelineEventKind},
    locks::Mutex,
    task_monitor::BackgroundTaskHandle,
    timer,
};
#[cfg(doc)]
use matrix_sdk_common::deserialized_responses::EncryptionInfo;
use ruma::{
    OwnedEventId, OwnedRoomId, RoomId,
    events::{AnySyncTimelineEvent, room::encrypted::OriginalSyncRoomEncryptedEvent},
    push::Action,
    serde::Raw,
};
use tokio::sync::{
    broadcast::{self, Sender},
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tokio_stream::wrappers::{
    BroadcastStream, UnboundedReceiverStream, errors::BroadcastStreamRecvError,
};
use tracing::{info, instrument, trace, warn};

#[cfg(doc)]
use super::RoomEventCache;
use super::{
    EventCache, EventCacheError, EventCacheInner, EventHandlerCause, EventsOrigin,
    RoomEventCacheGenericUpdate, RoomEventCacheUpdate, TimelineVectorDiffs,
    caches::{
        EventLocation, event_linked_chunk::EventLinkedChunk, room::RoomEventCacheLinkedChunkUpdate,
    },
};
use crate::{
    Client, Result, Room, encryption::backups::BackupState, room::PushContext,
    sync::subscribe_to_room_latest_events,
};

type SessionId<'a> = &'a str;
type OwnedSessionId = String;

type EventIdAndUtd = (OwnedEventId, Raw<AnySyncTimelineEvent>);
type EventIdAndEvent = (OwnedEventId, DecryptedRoomEvent);

#[derive(Clone)]
pub(super) struct ResolvedUtd {
    pub event_id: OwnedEventId,
    decrypted_event: DecryptedRoomEvent,
    actions: Option<Vec<Action>>,
}

#[derive(Clone)]
pub(super) enum MaybeResolvedEvent {
    NotYet(ResolvedUtd),
    Resolved(TimelineEvent),
}

impl MaybeResolvedEvent {
    pub fn try_resolve_event(self, mut unresolved_event: TimelineEvent) -> Self {
        match self {
            Self::NotYet(resolved_utd) => {
                // There is a race between the multiple sources of updates. It's
                // possible that two sources trigger a decryption for the same
                // event (for example, the room key stream and the event cache
                // updates). It is then likely that the event has been already
                // resolved. This race is fine, but we should avoid to replace
                // an event that has already been resolved as it is a
                // non-negligible operation.
                //
                // Note that a simple check like “event's kind is
                // `UnableToDecrypt`” is not enough. The event can already be
                // decrypted but its encryption info can change. So we must
                // ensure they are also different.
                if matches!(unresolved_event.kind, TimelineEventKind::UnableToDecrypt { .. })
                    || unresolved_event.encryption_info()
                        != Some(&resolved_utd.decrypted_event.encryption_info)
                {
                    unresolved_event.kind =
                        TimelineEventKind::Decrypted(resolved_utd.decrypted_event);

                    if let Some(actions) = resolved_utd.actions {
                        unresolved_event.set_push_actions(actions);
                    }

                    // The unresolved event becomes resolved :-].
                    Self::Resolved(unresolved_event)
                } else {
                    Self::NotYet(resolved_utd)
                }
            }

            Self::Resolved(event) => Self::Resolved(event),
        }
    }

    pub fn as_resolved(&self) -> Option<&TimelineEvent> {
        if let Self::Resolved(event) = self { Some(event) } else { None }
    }
}

/// Internal trait to resolve events on a `&[MaybeResolvedEvent]` with the help
/// of `Cow` to avoid copying if no event is newly resolved.
pub(super) trait TryResolveEvents {
    fn try_resolve_events(
        &self,
        event_linked_chunk: &EventLinkedChunk,
    ) -> Cow<'_, [MaybeResolvedEvent]>;
}

impl TryResolveEvents for [MaybeResolvedEvent] {
    fn try_resolve_events(
        &self,
        event_linked_chunk: &EventLinkedChunk,
    ) -> Cow<'_, [MaybeResolvedEvent]> {
        let mut new_resolved_events = Cow::Borrowed(self);

        for (nth, resolved_event) in self.iter().enumerate() {
            match resolved_event {
                MaybeResolvedEvent::NotYet(resolved_utd) => {
                    // Event has not been resolved. Let's try to locate the
                    // corresponding event with the provided `EventLinkedChunk`
                    // and try to resolve it.

                    if let Some((_location, event)) =
                        event_linked_chunk.find_event(&resolved_utd.event_id)
                    {
                        let new_resolved_event = MaybeResolvedEvent::NotYet(resolved_utd.clone())
                            .try_resolve_event(event);

                        if matches!(new_resolved_event, MaybeResolvedEvent::Resolved(_)) {
                            // Use `slice::get_unchecked_mut` to avoid a bounds
                            // check.
                            //
                            // SAFETY: `self` and `new_resolved_events` have the
                            // same size and represent the same data. Thus, the
                            // index `nth` exists in `new_resolved_events`.
                            unsafe {
                                *new_resolved_events.to_mut().get_unchecked_mut(nth) =
                                    new_resolved_event;
                            }
                        }
                    }
                }

                MaybeResolvedEvent::Resolved(_event) => {
                    // Event has already been resolved. Nothing to do.
                }
            }
        }

        new_resolved_events
    }
}

/// The information sent across the channel to the long-running task requesting
/// that the supplied set of sessions be retried.
#[derive(Debug, Clone)]
pub struct DecryptionRetryRequest {
    /// The room ID of the room the events belong to.
    pub room_id: OwnedRoomId,
    /// Events that are not decrypted.
    pub utd_session_ids: BTreeSet<OwnedSessionId>,
    /// Events that are decrypted but might need to have their
    /// [`EncryptionInfo`] refreshed.
    pub refresh_info_session_ids: BTreeSet<OwnedSessionId>,
}

/// A report coming from the redecryptor.
#[derive(Debug, Clone)]
pub enum RedecryptorReport {
    /// Events which we were able to decrypt.
    ResolvedUtds {
        /// The room ID of the room the events belong to.
        room_id: OwnedRoomId,
        /// The list of event IDs of the decrypted events.
        events: BTreeSet<OwnedEventId>,
    },
    /// The redecryptor might have missed some room keys so it might not have
    /// re-decrypted events that are now decryptable.
    Lagging,
    /// A room key backup has become available.
    ///
    /// This means that components might want to tell R2D2 about events they
    /// care about to attempt a decryption.
    BackupAvailable,
}

pub(super) struct RedecryptorChannels {
    utd_reporter: Sender<RedecryptorReport>,
    pub(super) decryption_request_sender: UnboundedSender<DecryptionRetryRequest>,
    pub(super) decryption_request_receiver:
        Mutex<Option<UnboundedReceiver<DecryptionRetryRequest>>>,
}

impl RedecryptorChannels {
    pub(super) fn new() -> Self {
        let (utd_reporter, _) = broadcast::channel(100);
        let (decryption_request_sender, decryption_request_receiver) = unbounded_channel();

        Self {
            utd_reporter,
            decryption_request_sender,
            decryption_request_receiver: Mutex::new(Some(decryption_request_receiver)),
        }
    }
}

/// A function which can be used to filter and map [`TimelineEvent`]s into a
/// tuple of event ID and raw [`AnySyncTimelineEvent`].
///
/// The tuple can be used to attempt to redecrypt events.
fn filter_timeline_event_to_utd(
    event: TimelineEvent,
) -> Option<(OwnedEventId, Raw<AnySyncTimelineEvent>)> {
    let event_id = event.event_id().map(ToOwned::to_owned);

    // Only pick out events that are UTDs, get just the Raw event as this is
    // what the OlmMachine needs.
    let event = as_variant!(event.kind, TimelineEventKind::UnableToDecrypt { event, .. } => event);
    // Zip the event ID and event together so we don't have to pick out the
    // event ID again. We need the event ID to replace the event in the cache.
    event_id.zip(event)
}

/// A function which can be used to filter an map [`TimelineEvent`]s into a
/// tuple of event ID and [`DecryptedRoomEvent`].
///
/// The tuple can be used to attempt to update the encryption info of the
/// decrypted event.
fn filter_timeline_event_to_decrypted(
    event: TimelineEvent,
) -> Option<(OwnedEventId, DecryptedRoomEvent)> {
    let event_id = event.event_id().map(ToOwned::to_owned);

    let event = as_variant!(event.kind, TimelineEventKind::Decrypted(event) => event);
    // Zip the event ID and event together so we don't have to pick out the
    // event ID again. We need the event ID to replace the event in the cache.
    event_id.zip(event)
}

impl EventCacheInner {
    /// Retrieve a set of events that we weren't able to decrypt.
    ///
    /// # Arguments
    ///
    /// - `room_id` - The ID of the room where the events were sent to.
    /// - `session_id` - The unique ID of the room key that was used to encrypt
    ///   the event.
    async fn all_encrypted_events(
        &self,
        room_id: &RoomId,
        session_id: SessionId<'_>,
    ) -> Result<Vec<EventIdAndUtd>, EventCacheError> {
        let caches = self.all_caches_for_room(room_id).await?;

        Ok(caches
            .all_events_of_type(Some("m.room.encrypted"), Some(session_id))
            .await?
            .filter_map(filter_timeline_event_to_utd)
            .collect())
    }

    /// Retrieve a set of events that we weren't able to decrypt from the memory
    /// of the event cache.
    async fn all_in_memory_encrypted_events(&self) -> BTreeMap<OwnedRoomId, Vec<EventIdAndUtd>> {
        let mut utds = BTreeMap::new();

        for (room_id, caches) in self.by_room.read().await.iter() {
            let room_utds: Vec<_> = caches
                .all_in_memory_events()
                .await
                .into_iter()
                .flatten()
                .filter_map(filter_timeline_event_to_utd)
                .collect();

            utds.insert(room_id.to_owned(), room_utds);
        }

        utds
    }

    async fn all_decrypted_events(
        &self,
        room_id: &RoomId,
        session_id: SessionId<'_>,
    ) -> Result<Vec<EventIdAndEvent>, EventCacheError> {
        let caches = self.all_caches_for_room(room_id).await?;

        Ok(caches
            .all_events_of_type(None, Some(session_id))
            .await?
            .filter_map(filter_timeline_event_to_decrypted)
            .collect())
    }

    async fn all_in_memory_decrypted_events(&self) -> BTreeMap<OwnedRoomId, Vec<EventIdAndEvent>> {
        let mut decrypted_events = BTreeMap::new();

        for (room_id, caches) in self.by_room.read().await.iter() {
            let room_utds: Vec<_> = caches
                .all_in_memory_events()
                .await
                .into_iter()
                .flatten()
                .filter_map(filter_timeline_event_to_decrypted)
                .collect();

            decrypted_events.insert(room_id.to_owned(), room_utds);
        }

        decrypted_events
    }

    /// Handle a chunk of events that we were previously unable to decrypt but
    /// have now successfully decrypted.
    ///
    /// This function will replace the existing UTD events in memory and the
    /// store and send out a [`RoomEventCacheUpdate`] for the newly decrypted
    /// events.
    ///
    /// # Arguments
    ///
    /// - `room_id` - The ID of the room where the events were sent to.
    /// - `events` - A chunk of events that were successfully decrypted.
    #[instrument(skip_all, fields(room_id))]
    async fn on_resolved_utds(
        &self,
        room_id: &RoomId,
        resolved_utds: Vec<ResolvedUtd>,
    ) -> Result<(), EventCacheError> {
        if resolved_utds.is_empty() {
            trace!("No events were redecrypted or updated, nothing to replace");
            return Ok(());
        }

        timer!("Resolving UTDs");

        let event_ids: BTreeSet<_> =
            resolved_utds.iter().map(|resolved_utd| resolved_utd.event_id.clone()).collect();

        let all_caches = self.all_caches_for_room(room_id).await?;
        let mut maybe_resolved_events = Vec::with_capacity(resolved_utds.len());

        // # Room cache, thread caches, and pinned-event cache
        //
        // For each resolved UTD, find the corresponding event (either in-store
        // or in-memory of the room cache), build the resolved event, and
        // replace it in the store. We use the room cache for that because it
        // contains all events (there is an exception with the event-focused
        // cache, see below).
        //
        // # Event-focused cache
        //
        // Events received by the sync or pagination are not forwarded to the
        // event-focused cache: it handles its own set of events. All of them
        // live in-memory, there are not put in the store by any cache. So this
        // cache will miss all UTD resolutions. To address that, the
        // event-focused cache resolves UTD on its own, without the general
        // logic described above.
        {
            let room_cache = &all_caches.room;
            let mut state = room_cache.state().write().await?;

            let mut maybe_resolved_in_memory_events = Vec::new();

            for resolved_utd in resolved_utds {
                // Try to locate the event (either in-store or in-memory).
                if let Some((location, event)) = state.find_event(&resolved_utd.event_id).await? {
                    let maybe_resolved_event =
                        MaybeResolvedEvent::NotYet(resolved_utd).try_resolve_event(event);

                    // It is an in-memory event, let's keep it apart to replace
                    // in-memory UTDs.
                    if matches!(location, EventLocation::Memory(_)) {
                        maybe_resolved_in_memory_events.push(maybe_resolved_event.clone());
                    }

                    // Even is known, let's keep it for later, even if
                    // unresolved.
                    maybe_resolved_events.push(maybe_resolved_event);
                } else {
                    // Event is unknown by the room cache, the thread caches,
                    // nor the pinned-events cache. However, it might be known
                    // by an event-focused cache! So let's keep it for later.
                    maybe_resolved_events.push(MaybeResolvedEvent::NotYet(resolved_utd));
                }
            }

            // Replace all resolved events in the store.
            state
                .save_events_with_cause(
                    maybe_resolved_events
                        .iter()
                        .filter_map(|resolved_event| resolved_event.as_resolved())
                        .cloned(),
                    EventHandlerCause::Decrypted,
                )
                .await?;

            // Now, replace the in-memory events.
            let timeline_event_diffs = state
                .replace_in_memory_utds(&maybe_resolved_in_memory_events)
                .await?
                .unwrap_or_default();

            if !timeline_event_diffs.is_empty() {
                state.update_sender.send(
                    RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs {
                        diffs: timeline_event_diffs,
                        origin: EventsOrigin::Cache,
                    }),
                    Some(RoomEventCacheGenericUpdate { room_id: room_id.to_owned() }),
                );
            } else if maybe_resolved_events.iter().any(|event| event.as_resolved().is_some())
                && state.room_linked_chunk().revents().next().is_some()
            {
                // The events are only in the store, before the loaded ones, so
                // there are no diffs to send. They can still be the latest
                // event of the room. A room without loaded events is left out:
                // it would be taken for an emptied one.
                let _ = self
                    .generic_update_sender
                    .send(RoomEventCacheGenericUpdate { room_id: room_id.to_owned() });
            }
        }

        // Resolve in-memory UTDs on the thread caches.
        {
            // TODO: This ain't great for performance; there shouldn't be that
            // many thread caches alive at the same time, but they could
            // accumulate over time. Consider keeping track of which linked
            // chunk contains which event ID, to avoid doing the linear searches
            // here.

            // Replaces UTDs in each thread, and maybe update the thread
            // summary.
            for (thread_id, thread_cache) in try_join_all(
                all_caches.threads.read().await.iter().map(|(thread_id, thread_cache)| async {
                    Result::<_, EventCacheError>::Ok(
                        // If at least one event has been replaced, return the
                        // `thread_id` and the `thread_cache` to update the
                        // thread summary later.
                        thread_cache
                            .replace_in_memory_utds(&maybe_resolved_events)
                            .await?
                            .then(|| (thread_id.clone(), thread_cache.clone())),
                    )
                }),
            )
            .await?
            .into_iter()
            // Filter out results that are `None`, i.e. a thread where no UTD has been replaced.
            .flatten()
            {
                let new_thread_summary = thread_cache.update_thread_summary().await?;

                all_caches.room.update_thread_summary(&thread_id, new_thread_summary)?;
            }
        }

        // Resolve in-memory UTDs on the pinned-events cache.
        if let Some(pinned_events_cache) = all_caches.pinned_events.get() {
            pinned_events_cache.replace_in_memory_utds(&maybe_resolved_events).await?;
        }

        // Resolve in-memory UTDs on the event-focused caches.
        {
            // TODO: This ain't great for performance; there shouldn't be that
            // many event-focused caches alive at the same time, but they could
            // accumulate over time. Consider keeping track of which linked
            // chunk contains which event ID, to avoid doing the linear searches
            // here.
            try_join_all(all_caches.event_focused.read().await.values().map(
                |event_focused_cache| {
                    event_focused_cache.replace_in_memory_utds(&maybe_resolved_events)
                },
            ))
            .await?;
        }

        let report =
            RedecryptorReport::ResolvedUtds { room_id: room_id.to_owned(), events: event_ids };
        let _ = self.redecryption_channels.utd_reporter.send(report);

        Ok(())
    }

    /// Attempt to decrypt a single event.
    async fn decrypt_event(
        &self,
        room_id: &RoomId,
        room: Option<&Room>,
        push_context: Option<&PushContext>,
        event: &Raw<EncryptedEvent>,
    ) -> Option<(DecryptedRoomEvent, Option<Vec<Action>>)> {
        if let Some(room) = room {
            match room
                .decrypt_event(
                    event.cast_ref_unchecked::<OriginalSyncRoomEncryptedEvent>(),
                    push_context,
                )
                .await
            {
                Ok(maybe_decrypted) => {
                    let actions = maybe_decrypted.push_actions().map(|a| a.to_vec());

                    if let TimelineEventKind::Decrypted(decrypted) = maybe_decrypted.kind {
                        Some((decrypted, actions))
                    } else {
                        warn!(
                            "Failed to redecrypt an event despite receiving a room key or request to redecrypt"
                        );
                        None
                    }
                }
                Err(e) => {
                    warn!(
                        "Failed to redecrypt an event despite receiving a room key or request to redecrypt {e:?}"
                    );
                    None
                }
            }
        } else {
            let client = self.client().ok()?;
            let machine = client.olm_machine().await;
            let machine = machine.as_ref()?;

            match machine.decrypt_room_event(event, room_id, client.decryption_settings()).await {
                Ok(decrypted) => Some((decrypted, None)),
                Err(e) => {
                    warn!(
                        "Failed to redecrypt an event despite receiving a room key or a request to redecrypt {e:?}"
                    );
                    None
                }
            }
        }
    }

    /// Attempt to redecrypt events after a room key with the given session ID
    /// has been received.
    #[instrument(skip_all, fields(room_id, session_id))]
    async fn retry_decryption(
        &self,
        room_id: &RoomId,
        session_id: SessionId<'_>,
    ) -> Result<(), EventCacheError> {
        // Get all the relevant UTDs.
        let events = self.all_encrypted_events(room_id, session_id).await?;
        self.retry_decryption_for_events(room_id, events).await
    }

    /// Attempt to redecrypt events that were persisted in the event cache.
    #[instrument(skip_all, fields(updates.linked_chunk_id))]
    async fn retry_decryption_for_event_cache_updates(
        &self,
        updates: RoomEventCacheLinkedChunkUpdate,
    ) -> Result<(), EventCacheError> {
        let room_id = updates.linked_chunk_id.room_id();
        let events: Vec<_> = updates
            .updates
            .into_iter()
            .flat_map(|updates| updates.into_items())
            .filter_map(filter_timeline_event_to_utd)
            .collect();

        self.retry_decryption_for_events(room_id, events).await
    }

    async fn retry_decryption_for_in_memory_events(&self) {
        let utds = self.all_in_memory_encrypted_events().await;

        for (room_id, utds) in utds.into_iter() {
            if let Err(e) = self.retry_decryption_for_events(&room_id, utds).await {
                warn!(%room_id, "Failed to redecrypt in-memory events {e:?}");
            }
        }
    }

    /// Attempt to redecrypt a chunk of UTDs.
    #[instrument(skip_all, fields(room_id, session_id))]
    async fn retry_decryption_for_events(
        &self,
        room_id: &RoomId,
        events: Vec<EventIdAndUtd>,
    ) -> Result<(), EventCacheError> {
        trace!("Retrying to decrypt");

        if events.is_empty() {
            trace!("No relevant events found.");
            return Ok(());
        }

        let room = self.client().ok().and_then(|client| client.get_room(room_id));
        let push_context =
            if let Some(room) = &room { room.push_context().await.ok().flatten() } else { None };

        // Let's attempt to decrypt them them.
        let mut decrypted_events = Vec::with_capacity(events.len());

        for (event_id, event) in events {
            // If we managed to decrypt the event, and we should have to since
            // we received the room key for this specific event, then replace
            // the event.
            if let Some((decrypted_event, actions)) = self
                .decrypt_event(
                    room_id,
                    room.as_ref(),
                    push_context.as_ref(),
                    event.cast_ref_unchecked(),
                )
                .await
            {
                decrypted_events.push(ResolvedUtd { event_id, decrypted_event, actions });
            }
        }

        if !decrypted_events.is_empty() && tracing::level_enabled!(tracing::Level::TRACE) {
            let event_ids: BTreeSet<_> =
                decrypted_events.iter().map(|resolved_utd| &resolved_utd.event_id).collect();

            trace!(?event_ids, "Successfully redecrypted events");
        }

        // A decrypted event can be the latest one of the room. After a restart,
        // nobody listens to the room until a sync mentions it, and the room key
        // comes on its own.
        if !decrypted_events.is_empty()
            && let Some(room) = &room
        {
            subscribe_to_room_latest_events(&room.client(), iter::once(&room_id.to_owned())).await;
        }

        // Replace the events and notify listeners that UTDs have been replaced
        // with decrypted events.
        self.on_resolved_utds(room_id, decrypted_events).await?;

        Ok(())
    }

    /// Attempt to update the encryption info for the given list of events.
    async fn update_encryption_info_for_events(
        &self,
        room: &Room,
        events: Vec<EventIdAndEvent>,
    ) -> Result<(), EventCacheError> {
        // Let's attempt to update their encryption info.
        let mut updated_events = Vec::with_capacity(events.len());

        for (event_id, mut event) in events {
            if let Some(session_id) = event.encryption_info.session_id() {
                let new_encryption_info =
                    room.get_encryption_info(session_id, &event.encryption_info.sender).await;

                // Only create a replacement if the encryption info actually
                // changed.
                if let Some(new_encryption_info) = new_encryption_info
                    && event.encryption_info != new_encryption_info
                {
                    event.encryption_info = new_encryption_info;
                    updated_events.push(ResolvedUtd {
                        event_id,
                        decrypted_event: event,
                        actions: None,
                    });
                }
            }
        }

        if !updated_events.is_empty() && tracing::level_enabled!(tracing::Level::TRACE) {
            let event_ids: BTreeSet<_> =
                updated_events.iter().map(|resolved_utd| &resolved_utd.event_id).collect();

            trace!(?event_ids, "Replacing the encryption info of some events");
        }

        self.on_resolved_utds(room.room_id(), updated_events).await
    }

    #[instrument(skip_all, fields(room_id, session_id))]
    async fn update_encryption_info(
        &self,
        room_id: &RoomId,
        session_id: SessionId<'_>,
    ) -> Result<(), EventCacheError> {
        trace!("Updating encryption info");

        let Ok(client) = self.client() else {
            return Ok(());
        };

        let Some(room) = client.get_room(room_id) else {
            return Ok(());
        };

        // Get all the relevant events.
        let events = self.all_decrypted_events(room_id, session_id).await?;

        if events.is_empty() {
            trace!("No relevant events found.");
            return Ok(());
        }

        // Let's attempt to update their encryption info.
        self.update_encryption_info_for_events(&room, events).await
    }

    async fn retry_update_encryption_info_for_in_memory_events(&self) {
        let decrypted_events = self.all_in_memory_decrypted_events().await;

        for (room_id, events) in decrypted_events.into_iter() {
            let Some(room) = self.client().ok().and_then(|c| c.get_room(&room_id)) else {
                continue;
            };

            if let Err(e) = self.update_encryption_info_for_events(&room, events).await {
                warn!(
                    %room_id,
                    "Failed to replace the encryption info for in-memory events {e:?}"
                );
            }
        }
    }

    /// Retry to decrypt and update the encryption info of all the events
    /// contained in the memory part of the event cache.
    ///
    /// This list of events will map one-to-one to the events components
    /// subscribed to the event cache are have received and are keeping cached.
    ///
    /// If components subscribed to the event cache are doing additional
    /// caching, they'll need to listen to [`RedecryptorReport`]s and explicitly
    /// request redecryption attempts using [`EventCache::request_decryption`].
    async fn retry_in_memory_events(&self) {
        self.retry_decryption_for_in_memory_events().await;
        self.retry_update_encryption_info_for_in_memory_events().await;
    }
}

impl EventCache {
    /// Explicitly request the redecryption of a set of events.
    ///
    /// The redecryption logic in the event cache might sometimes miss that a
    /// room key has become available and that a certain set of events has
    /// become decryptable.
    ///
    /// This might happen because some room keys might arrive in a separate
    /// process handling push notifications or if a room key arrives but the
    /// process shuts down before we could have decrypted the events.
    ///
    /// For this reason it is useful to tell the event cache explicitly that
    /// some events should be retried to be redecrypted.
    ///
    /// This method allows you to do so. The events that get decrypted, if any,
    /// will be advertised over the usual event cache subscription mechanism
    /// which can be accessed using the [`RoomEventCache::subscribe()`] method.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use matrix_sdk::{Client, event_cache::DecryptionRetryRequest};
    /// # use url::Url;
    /// # use ruma::owned_room_id;
    /// # use std::collections::BTreeSet;
    /// # async {
    /// # let homeserver = Url::parse("http://localhost:8080")?;
    /// # let client = Client::new(homeserver).await?;
    /// let event_cache = client.event_cache().unwrap();
    /// let room_id = owned_room_id!("!my_room:localhost");
    ///
    /// let request = DecryptionRetryRequest {
    ///     room_id,
    ///     utd_session_ids: BTreeSet::from(["session_id".into()]),
    ///     refresh_info_session_ids: BTreeSet::new(),
    /// };
    ///
    /// event_cache.request_decryption(request);
    /// # anyhow::Ok(()) };
    /// ```
    pub fn request_decryption(&self, request: DecryptionRetryRequest) {
        let _ =
            self.inner.redecryption_channels.decryption_request_sender.send(request).inspect_err(
                |_| warn!("Requesting a decryption while the redecryption task has been shut down"),
            );
    }

    /// Subscribe to reports that the redecryptor generates.
    ///
    /// The redecryption logic in the event cache might sometimes miss that a
    /// room key has become available and that a certain set of events has
    /// become decryptable.
    ///
    /// This might happen because some room keys might arrive in a separate
    /// process handling push notifications or if room keys arrive faster than
    /// we can handle them.
    ///
    /// This stream can be used to get notified about such situations as well as
    /// a general channel where the event cache reports which events got
    /// successfully redecrypted.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use matrix_sdk::{Client, event_cache::RedecryptorReport};
    /// # use url::Url;
    /// # use tokio_stream::StreamExt;
    /// # async {
    /// # let homeserver = Url::parse("http://localhost:8080")?;
    /// # let client = Client::new(homeserver).await?;
    /// let event_cache = client.event_cache().unwrap();
    ///
    /// let mut stream = event_cache.subscribe_to_decryption_reports();
    ///
    /// while let Some(Ok(report)) = stream.next().await {
    ///     match report {
    ///         RedecryptorReport::Lagging => {
    ///             // The event cache might have missed to redecrypt some events. We should tell
    ///             // it which events we care about, i.e. which events we're displaying to the
    ///             // user, and let it redecrypt things with an explicit request.
    ///         }
    ///         RedecryptorReport::BackupAvailable => {
    ///             // A backup has become available. We can, just like in the Lagging case, tell
    ///             // the event cache to attempt to redecrypt some events.
    ///             //
    ///             // This is only necessary with the BackupDownloadStrategy::OnDecryptionFailure
    ///             // as the decryption attempt in this case will trigger the download of the
    ///             // room key from the backup.
    ///         }
    ///         RedecryptorReport::ResolvedUtds { .. } => {
    ///             // This may be interesting for statistical reasons or in case we'd like to
    ///             // fetch and inspect these events in some manner.
    ///         }
    ///     }
    /// }
    /// # anyhow::Ok(()) };
    /// ```
    pub fn subscribe_to_decryption_reports(
        &self,
    ) -> impl Stream<Item = Result<RedecryptorReport, BroadcastStreamRecvError>> + use<> {
        BroadcastStream::new(self.inner.redecryption_channels.utd_reporter.subscribe())
    }
}

async fn send_report_and_retry_memory_events(
    cache: &Weak<EventCacheInner>,
    report: RedecryptorReport,
) -> Result<(), ()> {
    let Some(cache) = cache.upgrade() else {
        return Err(());
    };

    cache.retry_in_memory_events().await;
    let _ = cache.redecryption_channels.utd_reporter.send(report);

    Ok(())
}

/// Struct holding on to the redecryption task.
///
/// This struct implements the bulk of the redecryption task. It listens to the
/// various streams that should trigger redecryption attempts.
///
/// For more info see the [module level docs](self).
pub(crate) struct Redecryptor {
    _task: BackgroundTaskHandle,
}

impl Redecryptor {
    /// Create a new [`Redecryptor`].
    ///
    /// This creates a task that listens to various streams and attempts to
    /// redecrypt UTDs that can be found inside the [`EventCache`].
    pub(super) fn new(
        client: &Client,
        cache: Weak<EventCacheInner>,
        receiver: UnboundedReceiver<DecryptionRetryRequest>,
        linked_chunk_update_sender: &Sender<RoomEventCacheLinkedChunkUpdate>,
    ) -> Self {
        let linked_chunk_stream = BroadcastStream::new(linked_chunk_update_sender.subscribe());
        let backup_state_stream = client.encryption().backups().state_stream();

        let task = client
            .task_monitor()
            .spawn_infinite_task("event_cache::redecryptor", async {
                let request_redecryption_stream = UnboundedReceiverStream::new(receiver);

                Self::listen_for_room_keys_task(
                    cache,
                    request_redecryption_stream,
                    linked_chunk_stream,
                    backup_state_stream,
                )
                .await;
            })
            .abort_on_drop();

        Self { _task: task }
    }

    /// (Re)-subscribe to the room key stream from the [`OlmMachine`].
    ///
    /// This needs to happen any time this stream returns a `None` meaning that
    /// the sending part of the stream has been dropped.
    async fn subscribe_to_room_key_stream(
        cache: &Weak<EventCacheInner>,
    ) -> Option<(
        impl Stream<Item = Result<Vec<RoomKeyInfo>, BroadcastStreamRecvError>>,
        impl Stream<Item = Vec<RoomKeyWithheldInfo>>,
    )> {
        let event_cache = cache.upgrade()?;
        let client = event_cache.client().ok()?;
        let machine = client.olm_machine().await;

        machine.as_ref().map(|m| {
            (m.store().room_keys_received_stream(), m.store().room_keys_withheld_received_stream())
        })
    }

    async fn redecryption_loop(
        cache: &Weak<EventCacheInner>,
        decryption_request_stream: &mut Pin<&mut impl Stream<Item = DecryptionRetryRequest>>,
        events_stream: &mut Pin<
            &mut impl Stream<Item = Result<RoomEventCacheLinkedChunkUpdate, BroadcastStreamRecvError>>,
        >,
        backup_state_stream: &mut Pin<
            &mut impl Stream<Item = Result<BackupState, BroadcastStreamRecvError>>,
        >,
    ) -> bool {
        let Some((room_key_stream, withheld_stream)) =
            Self::subscribe_to_room_key_stream(cache).await
        else {
            return false;
        };

        let mut room_key_stream = pin!(room_key_stream);
        let mut withheld_stream = pin!(withheld_stream);

        loop {
            tokio::select! {
                // An explicit request, presumably from the timeline, has been
                // received to decrypt events that were encrypted with a certain
                // room key.
                Some(request) = decryption_request_stream.next() => {
                        let Some(cache) = cache.upgrade() else {
                            break false;
                        };

                        trace!(?request, "Received a redecryption request");

                        for session_id in request.utd_session_ids {
                            let _ = cache
                                .retry_decryption(&request.room_id, &session_id)
                                .await
                                .inspect_err(|e| warn!("Error redecrypting after an explicit request was received {e:?}"));
                        }

                        for session_id in request.refresh_info_session_ids {
                            let _ = cache.update_encryption_info(&request.room_id, &session_id).await.inspect_err(|e|
                                warn!(
                                    room_id = %request.room_id,
                                    session_id = session_id,
                                    "Unable to update the encryption info {e:?}",
                            ));
                        }
                }
                // The room key stream from the OlmMachine. Needs to be
                // recreated every time we receive a `None` from the stream.
                room_keys = room_key_stream.next() => {
                    match room_keys {
                        Some(Ok(room_keys)) => {
                            // Alright, some room keys were received and
                            // persisted in our store, let's attempt to
                            // redecrypt events that were encrypted using these
                            // room keys.
                            let Some(cache) = cache.upgrade() else {
                                break false;
                            };

                            trace!(?room_keys, "Received new room keys");

                            for key in &room_keys {
                                let _ = cache
                                    .retry_decryption(&key.room_id, &key.session_id)
                                    .await
                                    .inspect_err(|e| warn!("Error redecrypting {e:?}"));
                            }

                            for key in room_keys {
                                let _ = cache.update_encryption_info(&key.room_id, &key.session_id).await.inspect_err(|e|
                                    warn!(
                                        room_id = %key.room_id,
                                        session_id = key.session_id,
                                        "Unable to update the encryption info {e:?}",
                                ));
                            }
                        },
                        Some(Err(_)) => {
                            // We missed some room keys, we need to report this
                            // in case a listener has and idea which UTDs we
                            // should attempt to redecrypt.
                            //
                            // This would most likely be the timeline from the
                            // UI crate. The timeline might attempt to redecrypt
                            // all UTDs it is showing to the user.
                            warn!("The room key stream lagged, reporting the lag to our listeners");

                            if send_report_and_retry_memory_events(cache, RedecryptorReport::Lagging).await.is_err() {
                                break false;
                            }
                        },
                        // The stream got closed, this could mean that our
                        // OlmMachine got regenerated, let's return true and try
                        // to recreate the stream.
                        None => {
                            break true;
                        }
                    }
                }
                withheld_info = withheld_stream.next() => {
                    match withheld_info {
                        Some(infos) => {
                            let Some(cache) = cache.upgrade() else {
                                break false;
                            };

                            trace!(?infos, "Received new withheld infos");

                            for RoomKeyWithheldInfo { room_id, session_id, .. } in &infos {
                                let _ = cache.update_encryption_info(room_id, session_id).await.inspect_err(|e|
                                    warn!(
                                        room_id = %room_id,
                                        session_id = session_id,
                                        "Unable to update the encryption info {e:?}",
                                ));
                            }
                        }
                        // The stream got closed, same as for the room key
                        // stream, we'll try to recreate the streams.
                        None => break true,
                    }
                }
                // Events that the event cache handled. If the event cache
                // received any UTDs, let's attempt to redecrypt them in case
                // the room key was received before the event cache was able to
                // return them using `get_utds()`.
                Some(event_updates) = events_stream.next() => {
                    match event_updates {
                        Ok(updates) => {
                            let Some(cache) = cache.upgrade() else {
                                break false;
                            };

                            let linked_chunk_id = updates.linked_chunk_id.to_owned();

                            let _ = cache.retry_decryption_for_event_cache_updates(updates).await.inspect_err(|e|
                                warn!(
                                    %linked_chunk_id,
                                    "Unable to handle UTDs from event cache updates {e:?}",
                                )
                            );
                        }
                        Err(_) => {
                            if send_report_and_retry_memory_events(cache, RedecryptorReport::Lagging).await.is_err() {
                                break false;
                            }
                        }
                    }
                }
                Some(backup_state_update) = backup_state_stream.next() => {
                    match backup_state_update {
                        Ok(state) => {
                            match state {
                                BackupState::Unknown |
                                BackupState::Creating |
                                BackupState::Enabling |
                                BackupState::Resuming |
                                BackupState::Downloading |
                                BackupState::Disabling => {
                                    // Those states aren't particularly
                                    // interesting to components listening to
                                    // R2D2 reports.
                                }
                                BackupState::Enabled => {
                                    // Alright, the backup got enabled, we might
                                    // or might not have downloaded the room
                                    // keys from the backup. In case they get
                                    // downloaded on-demand, let's try to
                                    // decrypt all the events we have cached
                                    // in-memory.
                                    if send_report_and_retry_memory_events(cache, RedecryptorReport::BackupAvailable).await.is_err() {
                                        break false;
                                    }
                                }
                            }
                        }
                        Err(_) => {
                            if send_report_and_retry_memory_events(cache, RedecryptorReport::Lagging).await.is_err() {
                                break false;
                            }
                        }
                    }
                }
                else => break false,
            }
        }
    }

    async fn listen_for_room_keys_task(
        cache: Weak<EventCacheInner>,
        decryption_request_stream: UnboundedReceiverStream<DecryptionRetryRequest>,
        events_stream: BroadcastStream<RoomEventCacheLinkedChunkUpdate>,
        backup_state_stream: impl Stream<Item = Result<BackupState, BroadcastStreamRecvError>>,
    ) {
        // We pin the decryption request stream here since that one doesn't need
        // to be recreated and we don't want to miss messages coming from the
        // stream while recreating it unnecessarily.
        let mut decryption_request_stream = pin!(decryption_request_stream);
        let mut events_stream = pin!(events_stream);
        let mut backup_state_stream = pin!(backup_state_stream);

        while Self::redecryption_loop(
            &cache,
            &mut decryption_request_stream,
            &mut events_stream,
            &mut backup_state_stream,
        )
        .await
        {
            info!("Regenerating the re-decryption streams");

            // Report that the stream got recreated so listeners know about it,
            // at the same time retry to decrypt anything we have cached in
            // memory.
            if send_report_and_retry_memory_events(&cache, RedecryptorReport::Lagging)
                .await
                .is_err()
            {
                break;
            }
        }

        info!("Shutting down the event cache redecryptor");
    }
}

/// Helper method used by `RoomEventCacheState` and `ThreadEventCacheState` to
/// attempt to decrypt a bundled thread event we haven't tried to decrypt yet.
pub(super) async fn try_decrypt_in_place(event: &mut TimelineEvent, room: Option<&Room>) {
    if let TimelineEventKind::UnableToDecrypt { utd_info, .. } = &event.kind
        && let Some(room) = room
        && utd_info.reason == UnableToDecryptReason::Unknown
    {
        match room
            // Cast safety: a `TimelineEventKind::UnableToDecrypt` always holds the
            // `m.room.encrypted` event, and the `Unknown` reason above narrows this
            // further to the branch that has positively checked the `type` field in
            // `TimelineEvent::from_bundled_latest_event`.
            .decrypt_event(event.raw().cast_ref_unchecked::<OriginalSyncRoomEncryptedEvent>(), None)
            .await
        {
            Ok(decrypted) => *event = decrypted,
            Err(e) => warn!(
                "Failed to decrypt a bundled thread event we haven't tried to decrypt yet {e:?}"
            ),
        }
    }
}

#[cfg(not(target_family = "wasm"))]
#[cfg(test)]
mod tests {
    #[cfg(feature = "sqlite")]
    use std::path::Path;
    use std::{assert_matches, collections::BTreeSet, time::Duration};

    use eyeball_im::VectorDiff;
    use futures_util::future::join_all;
    use matrix_sdk_base::{
        crypto::types::events::room::encrypted::EncryptedToDeviceEvent,
        deserialized_responses::{TimelineEventKind, UnableToDecryptReason, VerificationState},
        event_cache::store::ControlledMemoryStore,
        linked_chunk::{ChunkIdentifier, LinkedChunkId, Position, Update},
        locks::Mutex,
        sleep::sleep,
        store::StoreConfig,
    };
    use matrix_sdk_common::{
        cross_process_lock::CrossProcessLockConfig, executor::spawn, timeout::timeout,
    };
    use matrix_sdk_test::{
        JoinedRoomBuilder, SyncResponseBuilder, async_test, event_factory::EventFactory,
    };
    use ruma::{
        EventId, RoomId, RoomVersionId, UserId, device_id, event_id,
        events::{
            AnySyncTimelineEvent, MessageLikeEventContent,
            poll::unstable_response::UnstablePollResponseEventContent,
            relation::Thread,
            room::message::{
                AddMentions, ReplyMetadata, ReplyWithinThread, RoomMessageEventContent,
            },
        },
        owned_event_id, room_id,
        serde::Raw,
        user_id,
    };
    use serde_json::json;
    use strass::assert_let;
    use tracing::{Instrument, info};
    use wiremock::{Request, Respond, ResponseTemplate};

    use crate::{
        Client, ClientBuilder, assert_let_timeout,
        encryption::EncryptionSettings,
        event_cache::{
            DecryptionRetryRequest, RoomEventCacheGenericUpdate, RoomEventCacheUpdate,
            TimelineVectorDiffs, caches::EventLocation,
        },
        latest_events::LatestEventValue,
        test_utils::mocks::MatrixMockServer,
    };
    #[cfg(feature = "sqlite")]
    use crate::{SqliteEventCacheStore, ThreadingSupport, event_cache::ThreadEventCacheUpdate};

    async fn set_up_clients(
        room_id: &RoomId,
        alice_enables_cross_signing: bool,
        use_delayed_store: bool,
    ) -> (Client, Client, MatrixMockServer, Option<ControlledMemoryStore>) {
        let (store_config, store) = if use_delayed_store {
            let store = ControlledMemoryStore::new();
            store.block_writes();

            (
                StoreConfig::new(CrossProcessLockConfig::multi_process(
                    "delayed_store_event_cache_test",
                ))
                .event_cache_store(store.clone()),
                Some(store),
            )
        } else {
            (
                StoreConfig::new(CrossProcessLockConfig::multi_process(
                    "normal_store_event_cache_test",
                )),
                None,
            )
        };

        let (alice, bob, matrix_mock_server) =
            set_up_clients_with(room_id, alice_enables_cross_signing, |bob_builder| {
                bob_builder.store_config(store_config)
            })
            .await;

        (alice, bob, matrix_mock_server, store)
    }

    async fn set_up_clients_with(
        room_id: &RoomId,
        alice_enables_cross_signing: bool,
        configure_bob: impl FnOnce(ClientBuilder) -> ClientBuilder,
    ) -> (Client, Client, MatrixMockServer) {
        let alice_span = tracing::info_span!("alice");
        let bob_span = tracing::info_span!("bob");

        let alice_user_id = user_id!("@alice:localhost");
        let alice_device_id = device_id!("ALICEDEVICE");
        let bob_user_id = user_id!("@bob:localhost");
        let bob_device_id = device_id!("BOBDEVICE");

        let matrix_mock_server = MatrixMockServer::new().await;
        matrix_mock_server.mock_crypto_endpoints_preset().await;

        let encryption_settings = EncryptionSettings {
            auto_enable_cross_signing: alice_enables_cross_signing,
            ..Default::default()
        };

        // Create some clients for Alice and Bob.

        let alice = matrix_mock_server
            .client_builder_for_crypto_end_to_end(alice_user_id, alice_device_id)
            .on_builder(|builder| {
                builder
                    .with_enable_share_history_on_invite(true)
                    .with_encryption_settings(encryption_settings)
            })
            .build()
            .instrument(alice_span.clone())
            .await;

        let encryption_settings =
            EncryptionSettings { auto_enable_cross_signing: true, ..Default::default() };

        let bob = matrix_mock_server
            .client_builder_for_crypto_end_to_end(bob_user_id, bob_device_id)
            .on_builder(|builder| {
                configure_bob(
                    builder
                        .with_enable_share_history_on_invite(true)
                        .with_encryption_settings(encryption_settings),
                )
            })
            .build()
            .instrument(bob_span.clone())
            .await;

        // Ensure that Alice and Bob are aware of their devices and identities.
        matrix_mock_server.exchange_e2ee_identities(&alice, &bob).await;

        let event_factory = EventFactory::new().room(room_id).sender(alice_user_id);

        // Let us now create a room for them.
        let room_builder = JoinedRoomBuilder::new(room_id)
            .add_state_event(event_factory.create(alice_user_id, RoomVersionId::V1))
            .add_state_event(event_factory.room_encryption());

        matrix_mock_server
            .mock_sync()
            .ok_and_run(&alice, |builder| {
                builder.add_joined_room(room_builder.clone());
            })
            .instrument(alice_span)
            .await;

        matrix_mock_server
            .mock_sync()
            .ok_and_run(&bob, |builder| {
                builder.add_joined_room(room_builder);
            })
            .instrument(bob_span)
            .await;

        // Mock the members endpoint, so that Alice can share room keys with
        // Bob.
        let member_factory = EventFactory::new().room(room_id);
        matrix_mock_server
            .mock_get_members()
            .ok(vec![
                member_factory.member(alice_user_id).into_raw(),
                member_factory.member(bob_user_id).into_raw(),
            ])
            .mount()
            .await;

        (alice, bob, matrix_mock_server)
    }

    /// Set up Alice and Bob, with Bob's event cache in SQLite, which refuses
    /// an event whose chunk isn't stored.
    #[cfg(feature = "sqlite")]
    async fn set_up_clients_with_sqlite(
        room_id: &RoomId,
        path: &Path,
        bob_threading_support: ThreadingSupport,
    ) -> (Client, Client, MatrixMockServer) {
        let event_cache_store = SqliteEventCacheStore::open(path, None).await.unwrap();

        set_up_clients_with(room_id, true, |bob_builder| {
            bob_builder.with_threading_support(bob_threading_support).store_config(
                StoreConfig::new(CrossProcessLockConfig::multi_process("sqlite_event_cache_test"))
                    .event_cache_store(event_cache_store),
            )
        })
        .await
    }

    /// Alice sends a message, which Bob can only decrypt once the room key
    /// arrives, in a later sync.
    #[cfg(feature = "sqlite")]
    async fn receive_late_room_key(
        matrix_mock_server: &MatrixMockServer,
        alice: &Client,
        bob: &Client,
        room_id: &RoomId,
    ) {
        let event_id = event_id!("$late_key");
        let (event, room_key) = send_encrypted(
            matrix_mock_server,
            alice,
            room_id,
            event_id,
            RoomMessageEventContent::text_plain("The key comes later"),
        )
        .await;

        let room = JoinedRoomBuilder::new(room_id).add_timeline_event(event);
        sync_room(matrix_mock_server, bob, room).await;
        assert_matches!(
            get_cached_timeline_event_kind(bob, room_id, event_id).await,
            Some(TimelineEventKind::UnableToDecrypt { .. })
        );

        sync_room_keys(matrix_mock_server, bob, &[room_key]).await;
        assert_matches!(
            get_cached_timeline_event_kind(bob, room_id, event_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
    }

    /// A room key that arrives while nothing is pinned must not prevent later
    /// pinned events from showing.
    #[cfg(feature = "sqlite")]
    #[async_test]
    async fn test_first_pinned_event_after_late_room_key() {
        let room_id = room_id!("!test:localhost");
        let pinned_id = event_id!("$pinned");
        let directory = tempfile::tempdir().unwrap();

        let (alice, bob, server) =
            set_up_clients_with_sqlite(room_id, directory.path(), ThreadingSupport::Disabled).await;

        let event_cache = bob.event_cache().unwrap();
        let (pinned_events_cache, _drop_handles) =
            event_cache.pinned_events(room_id).await.unwrap();
        let (events, mut subscriber) = pinned_events_cache.subscribe().await.unwrap();
        assert!(events.is_empty());

        receive_late_room_key(&server, &alice, &bob, room_id).await;

        // Now Alice sends and pins a message.
        alice.get_room(room_id).unwrap().discard_room_key().await.unwrap();
        let (event, room_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            pinned_id,
            RoomMessageEventContent::text_plain("Pinned"),
        )
        .await;
        sync_room_keys(&server, &bob, &[room_key]).await;

        let f = EventFactory::new().room(room_id).sender(alice.user_id().unwrap());
        let room = JoinedRoomBuilder::new(room_id)
            .add_timeline_event(event)
            .add_state_event(f.room_pinned_events(vec![pinned_id.to_owned()]));
        sync_room(&server, &bob, room).await;

        assert_let_timeout!(
            Duration::from_secs(1),
            Ok(TimelineVectorDiffs { diffs, .. }) = subscriber.recv()
        );
        assert_let!([VectorDiff::Append { values }] = diffs.as_slice());
        assert_eq!(values.len(), 1);
        assert_eq!(values[0].event_id(), Some(pinned_id));
        assert_matches!(&values[0].kind, TimelineEventKind::Decrypted { .. });
    }

    /// A room key that arrives before a thread has events must not prevent
    /// later events of the thread from showing.
    #[cfg(feature = "sqlite")]
    #[async_test]
    async fn test_first_thread_event_after_late_room_key() {
        let room_id = room_id!("!test:localhost");
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");
        let directory = tempfile::tempdir().unwrap();

        let (alice, bob, server) = set_up_clients_with_sqlite(
            room_id,
            directory.path(),
            ThreadingSupport::Enabled { with_subscriptions: false },
        )
        .await;

        let event_cache = bob.event_cache().unwrap();
        let (thread_cache, _drop_handles) = event_cache.thread(room_id, root_id).await.unwrap();
        let (events, mut subscriber) = thread_cache.subscribe().await.unwrap();
        assert!(events.is_empty());

        receive_late_room_key(&server, &alice, &bob, room_id).await;

        // Now Alice replies in the thread.
        let f = EventFactory::new().room(room_id).sender(alice.user_id().unwrap());
        let reply = f.text_msg("Reply").in_thread(root_id, root_id).event_id(reply_id);
        sync_room(&server, &bob, JoinedRoomBuilder::new(room_id).add_timeline_event(reply)).await;

        assert_let_timeout!(
            Duration::from_secs(1),
            Ok(ThreadEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );
        assert_let!([VectorDiff::Append { values }] = diffs.as_slice());
        assert_eq!(values.len(), 1);
        assert_eq!(values[0].event_id(), Some(reply_id));
    }

    /// A reply that can't be decrypted isn't the latest one of its thread, even
    /// if it's the latest event of the room.
    #[cfg(feature = "sqlite")]
    #[async_test]
    async fn test_thread_summary_skips_encrypted_replies() {
        let room_id = room_id!("!test:localhost");
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");
        let encrypted_id = event_id!("$encrypted");
        let directory = tempfile::tempdir().unwrap();

        let (alice, bob, server) = set_up_clients_with_sqlite(
            room_id,
            directory.path(),
            ThreadingSupport::Enabled { with_subscriptions: false },
        )
        .await;

        let latest_events = bob.latest_events().await.unwrap();
        latest_events.listen_to_room(room_id).await.unwrap();
        let event_cache = bob.event_cache().unwrap();
        let (thread_cache, _drop_handles) = event_cache.thread(room_id, root_id).await.unwrap();

        let f = EventFactory::new().room(room_id).sender(alice.user_id().unwrap());
        let reply = f.text_msg("Reply").in_thread(root_id, root_id).event_id(reply_id);
        sync_room(&server, &bob, JoinedRoomBuilder::new(room_id).add_timeline_event(reply)).await;

        let (encrypted, _room_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            encrypted_id,
            make_thread_reply_event_content(root_id, alice.user_id().unwrap()),
        )
        .await;
        sync_room(&server, &bob, JoinedRoomBuilder::new(room_id).add_timeline_event(encrypted))
            .await;

        let room = bob.get_room(room_id).unwrap();
        wait_for_latest_event(&room, Some((encrypted_id, "m.room.encrypted"))).await;
        let summary = thread_cache.update_thread_summary().await.unwrap();
        assert_eq!(summary.num_replies, 2);
        assert_eq!(summary.latest_reply.as_deref(), Some(reply_id));
    }

    #[async_test]
    async fn test_latest_event_after_late_room_key() {
        latest_event_after_late_room_key(false).await;
    }

    #[async_test]
    async fn test_latest_event_after_late_room_key_for_stored_event() {
        latest_event_after_late_room_key(true).await;
    }

    /// The type of the latest event of a room, which tells whether it has been
    /// decrypted.
    fn latest_event_type(room: &crate::Room) -> Option<String> {
        match room.latest_event() {
            LatestEventValue::Remote(event) => event.raw().get_field("type").unwrap(),
            _ => None,
        }
    }

    /// Wait until the latest event of a room is the expected one.
    async fn wait_for_latest_event(room: &crate::Room, expected: Option<(&EventId, &str)>) {
        let has_expected_event = || {
            room.latest_event().event_id().as_deref() == expected.map(|(event_id, _)| event_id)
                && latest_event_type(room).as_deref() == expected.map(|(_, event_type)| event_type)
        };

        timeout(
            async {
                while !has_expected_event() {
                    sleep(Duration::from_millis(10)).await;
                }
            },
            Duration::from_secs(5),
        )
        .await
        .unwrap_or_else(|_| panic!("expected {expected:?}, got {:?}", room.latest_event()));
    }

    /// An event that can't be decrypted yet is the latest event of its room,
    /// and stops being it if it turns out not to be a message.
    #[async_test]
    async fn test_latest_event_is_not_a_message_after_late_room_key() {
        let room_id = room_id!("!test:localhost");
        let readable_id = event_id!("$readable");
        let response_id = event_id!("$response");

        for has_readable_message in [true, false] {
            let (alice, bob, server, _) = set_up_clients(room_id, true, false).await;
            let latest_events = bob.latest_events().await.unwrap();
            latest_events.listen_to_room(room_id).await.unwrap();
            let room = bob.get_room(room_id).unwrap();

            if has_readable_message {
                let f = EventFactory::new().room(room_id).sender(alice.user_id().unwrap());
                let readable = f.text_msg("Readable").event_id(readable_id);
                let update = JoinedRoomBuilder::new(room_id).add_timeline_event(readable);
                sync_room(&server, &bob, update).await;
                wait_for_latest_event(&room, Some((readable_id, "m.room.message"))).await;
            }

            let (event, room_key) = send_encrypted(
                &server,
                &alice,
                room_id,
                response_id,
                UnstablePollResponseEventContent::new(vec!["1".to_owned()], owned_event_id!("$p")),
            )
            .await;
            sync_room(&server, &bob, JoinedRoomBuilder::new(room_id).add_timeline_event(event))
                .await;
            wait_for_latest_event(&room, Some((response_id, "m.room.encrypted"))).await;

            sync_room_keys(&server, &bob, &[room_key]).await;
            let expected = has_readable_message.then_some((readable_id, "m.room.message"));
            wait_for_latest_event(&room, expected).await;
        }
    }

    /// A message is the latest event of its room before and after it is
    /// decrypted late, also when nobody listens to the room, as after a
    /// restart.
    ///
    /// If `only_stored` is true, the message isn't loaded in memory: it is in a
    /// chunk before the last one, which has only a reaction.
    async fn latest_event_after_late_room_key(only_stored: bool) {
        let room_id = room_id!("!test:localhost");
        let late_id = event_id!("$late_key");
        let (alice, bob, server, _) = set_up_clients(room_id, true, false).await;
        let latest_events = bob.latest_events().await.unwrap();
        let room = bob.get_room(room_id).unwrap();

        let f = EventFactory::new().room(room_id).sender(alice.user_id().unwrap());
        let readable = f.text_msg("Readable").event_id(event_id!("$readable"));
        let mut latest_event =
            latest_events.listen_and_subscribe_to_room(room_id).await.unwrap().unwrap();
        sync_room(&server, &bob, JoinedRoomBuilder::new(room_id).add_timeline_event(readable))
            .await;
        assert_let_timeout!(Some(LatestEventValue::Remote(_)) = latest_event.next());

        let (event, room_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            late_id,
            RoomMessageEventContent::text_plain("The key comes later"),
        )
        .await;
        sync_room(&server, &bob, JoinedRoomBuilder::new(room_id).add_timeline_event(event)).await;
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, late_id).await,
            Some(TimelineEventKind::UnableToDecrypt { .. })
        );
        wait_for_latest_event(&room, Some((late_id, "m.room.encrypted"))).await;

        if only_stored {
            let reaction = f
                .reaction(event_id!("$readable"), "👍")
                .event_id(event_id!("$reaction"))
                .into_event();
            bob.event_cache_store()
                .lock()
                .await
                .unwrap()
                .as_clean()
                .unwrap()
                .handle_linked_chunk_updates(
                    LinkedChunkId::Room(room_id),
                    vec![
                        Update::NewItemsChunk {
                            previous: Some(ChunkIdentifier::new(0)),
                            new: ChunkIdentifier::new(1),
                            next: None,
                        },
                        Update::PushItems {
                            at: Position::new(ChunkIdentifier::new(1), 0),
                            items: vec![reaction],
                        },
                    ],
                )
                .await
                .unwrap();

            let event_cache = bob.event_cache().unwrap();
            let caches = event_cache.inner.all_caches_for_room(room_id).await.unwrap();
            caches.room.state().reload_no_preprocessing().await.unwrap();
            let state = caches.room.state().read().await.unwrap();
            assert_matches!(
                state.find_event(late_id).await.unwrap(),
                Some((EventLocation::Store, _))
            );
        }

        latest_events.forget_room(room_id).await;
        sync_room_keys(&server, &bob, &[room_key]).await;

        wait_for_latest_event(&room, Some((late_id, "m.room.message"))).await;
    }

    #[async_test]
    async fn test_redecryptor() {
        let room_id = room_id!("!test:localhost");

        let (alice, bob, matrix_mock_server, _) = set_up_clients(room_id, true, false).await;

        let (event, room_key) = send_encrypted(
            &matrix_mock_server,
            &alice,
            room_id,
            event_id!("$some_id"),
            RoomMessageEventContent::text_plain("It's a secret to everybody"),
        )
        .await;

        // Let's now see what Bob's event cache does.

        let event_cache = bob.event_cache().unwrap();
        let (room_cache, _) = event_cache
            .room(room_id)
            .await
            .expect("We should be able to get to the event cache for a specific room");

        let (_, mut subscriber) = room_cache.subscribe().await.unwrap();
        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        // We regenerate the Olm machine to check if the room key stream is
        // recreated to correctly.
        bob.inner
            .base_client
            .regenerate_olm(None)
            .await
            .expect("We should be able to regenerate the Olm machine");

        // Let us forward the event to Bob.
        sync_room(
            &matrix_mock_server,
            &bob,
            JoinedRoomBuilder::new(room_id).add_timeline_event(event),
        )
        .await;

        // Alright, Bob has received an update from the cache.

        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );

        // There should be a single new event, and it should be a UTD as we did
        // not receive the room key yet.
        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Append { values } = &diffs[0]);
        assert_eq!(values.len(), 1);
        assert_matches!(&values[0].kind, TimelineEventKind::UnableToDecrypt { .. });

        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());

        // Now we send the room key to Bob.
        sync_room_keys(&matrix_mock_server, &bob, &[room_key]).await;

        // Bob should receive a new update from the cache.
        assert_let_timeout!(
            Duration::from_secs(1),
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );

        // It should replace the UTD with a decrypted event.
        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Set { index, value } = &diffs[0]);
        assert_eq!(*index, 0);
        assert_matches!(&value.kind, TimelineEventKind::Decrypted { .. });

        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());
    }

    #[async_test]
    async fn test_redecryptor_updating_encryption_info() {
        let bob_span = tracing::info_span!("bob");

        let room_id = room_id!("!test:localhost");

        let (alice, bob, matrix_mock_server, _) = set_up_clients(room_id, false, false).await;

        let (event, room_key) = send_encrypted(
            &matrix_mock_server,
            &alice,
            room_id,
            event_id!("$some_id"),
            RoomMessageEventContent::text_plain("It's a secret to everybody"),
        )
        .await;

        // Let's now see what Bob's event cache does.

        let event_cache = bob.event_cache().unwrap();
        let (room_cache, _) = event_cache
            .room(room_id)
            .instrument(bob_span.clone())
            .await
            .expect("We should be able to get to the event cache for a specific room");

        let (_, mut subscriber) = room_cache.subscribe().await.unwrap();
        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        // Let us forward the event to Bob.
        sync_room(
            &matrix_mock_server,
            &bob,
            JoinedRoomBuilder::new(room_id).add_timeline_event(event),
        )
        .instrument(bob_span.clone())
        .await;

        // Alright, Bob has received an update from the cache.

        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );

        // There should be a single new event, and it should be a UTD as we did
        // not receive the room key yet.
        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Append { values } = &diffs[0]);
        assert_eq!(values.len(), 1);
        assert_matches!(&values[0].kind, TimelineEventKind::UnableToDecrypt { .. });

        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());

        // Now we send the room key to Bob.
        sync_room_keys(&matrix_mock_server, &bob, &[room_key]).instrument(bob_span.clone()).await;

        // Bob should receive a new update from the cache.
        assert_let_timeout!(
            Duration::from_secs(1),
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );

        // It should replace the UTD with a decrypted event.
        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Set { index: 0, value } = &diffs[0]);
        assert_matches!(&value.kind, TimelineEventKind::Decrypted { .. });

        let encryption_info = value.encryption_info().unwrap();
        assert_matches!(&encryption_info.verification_state, VerificationState::Unverified(_));

        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());

        let session_id = encryption_info.session_id().unwrap().to_owned();
        let alice_user_id = alice.user_id().unwrap();

        // Alice now creates the identity.
        alice
            .encryption()
            .bootstrap_cross_signing(None)
            .await
            .expect("Alice should be able to create the cross-signing keys");

        bob.update_tracked_users_for_testing([alice_user_id]).instrument(bob_span.clone()).await;
        matrix_mock_server
            .mock_sync()
            .ok_and_run(&bob, |builder| {
                builder.add_change_device(alice_user_id);
            })
            .instrument(bob_span.clone())
            .await;

        bob.event_cache().unwrap().request_decryption(DecryptionRetryRequest {
            room_id: room_id.into(),
            utd_session_ids: BTreeSet::new(),
            refresh_info_session_ids: BTreeSet::from([session_id]),
        });

        // Bob should again receive a new update from the cache, this time
        // updating the encryption info.
        assert_let_timeout!(
            Duration::from_secs(1),
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );

        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Set { index: 0, value } = &diffs[0]);
        assert_matches!(&value.kind, TimelineEventKind::Decrypted { .. });
        let encryption_info = value.encryption_info().unwrap();

        assert_matches!(
            &encryption_info.verification_state,
            VerificationState::Unverified(_),
            "The event should now know about the identity but still be unverified"
        );

        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());
    }

    #[async_test]
    async fn test_event_is_redecrypted_even_if_key_arrives_while_event_processing() {
        let room_id = room_id!("!test:localhost");

        let (alice, bob, matrix_mock_server, delayed_store) =
            set_up_clients(room_id, true, true).await;

        let delayed_store = delayed_store.unwrap();

        let (event, room_key) = send_encrypted(
            &matrix_mock_server,
            &alice,
            room_id,
            event_id!("$some_id"),
            RoomMessageEventContent::text_plain("It's a secret to everybody"),
        )
        .await;

        let event_cache = bob.event_cache().unwrap();

        // Let's now see what Bob's event cache does.
        let (room_cache, _) = event_cache
            .room(room_id)
            .await
            .expect("We should be able to get to the event cache for a specific room");

        let (_, mut subscriber) = room_cache.subscribe().await.unwrap();
        let mut generic_stream = event_cache.subscribe_to_room_generic_updates();

        // Custom type to mock the `/sync` endpoints.
        struct Responder<'a> {
            sync_response_builder: Mutex<(usize, SyncResponseBuilder)>,
            room_id: &'a RoomId,
            event: Raw<AnySyncTimelineEvent>,
            room_key: Raw<EncryptedToDeviceEvent>,
        }

        impl<'a> Responder<'a> {
            fn new(
                room_id: &'a RoomId,
                event: Raw<AnySyncTimelineEvent>,
                room_key: Raw<EncryptedToDeviceEvent>,
            ) -> Self {
                Self {
                    sync_response_builder: Mutex::new((0, SyncResponseBuilder::new())),
                    room_id,
                    event,
                    room_key,
                }
            }
        }

        impl<'a> Respond for Responder<'a> {
            fn respond(&self, _request: &Request) -> ResponseTemplate {
                let (nth_sync, sync_response_builder) = &mut *self.sync_response_builder.lock();

                match nth_sync {
                    // First request for `sync_room`.
                    0 => {
                        *nth_sync = 1;
                        ResponseTemplate::new(200).set_body_json(
                            sync_response_builder
                                .add_joined_room(
                                    JoinedRoomBuilder::new(self.room_id)
                                        .add_timeline_event(self.event.clone()),
                                )
                                .build_json_sync_response(),
                        )
                    }

                    // Second request for `sync_room_keys`.
                    1 => {
                        *nth_sync = 2;
                        ResponseTemplate::new(200).set_body_json(
                            sync_response_builder
                                .add_to_device_event(self.room_key.deserialize_as().unwrap())
                                .build_json_sync_response(),
                        )
                    }

                    _ => panic!("`/sync` is called once too much"),
                }
            }
        }

        let mock = matrix_mock_server
            .mock_sync()
            .respond_with(Responder::new(room_id, event, room_key))
            .mount_as_scoped()
            .await;

        let sync_room = spawn({
            let bob = bob.clone();

            // Let us forward the event to Bob, immediately. It will stop
            // before persisting everything in the store.
            async move {
                let _ = bob.sync_once(Default::default()).await.unwrap();
            }
        });

        let sync_room_keys = spawn({
            let bob = bob.clone();

            // Now we send the room key to Bob, let's say after a delay of
            // 1sec, so that the Event Cache had time to start handling the
            // event and being blocked when persisting it.
            async move {
                // Wait on `sync_room` to hang.
                sleep(Duration::from_secs(1)).await;

                let _ = bob.sync_once(Default::default()).await.unwrap();

                // Allow the redecryptor some time to retry any UTDs.
                sleep(Duration::from_millis(100)).await;
            }
        });

        let delay = spawn({
            // Unblock `sync_room` after 2 secs, so that `sync_room_keys` has
            // finished before `sync_room` finishes.
            async move {
                sleep(Duration::from_secs(2)).await;
                info!("Stopping the delay");
                delayed_store.unblock_writes();
                delayed_store.wait_for_write_to_finish().await;
            }
        });

        assert!(
            join_all([sync_room, sync_room_keys, delay]).await.into_iter().all(|res| res.is_ok()),
            "all tasks should succeed"
        );

        drop(mock);

        // The first decryption attempt has failed because the first sync (the
        // one with the event) did not contain the room key. The decryptor has
        // later received the room key.

        // Alright, Bob has received an update from the cache.
        assert_let_timeout!(
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );

        // There should be a single new event, and it should be a UTD as we did
        // not receive the room key yet.
        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Append { values } = &diffs[0]);
        assert_eq!(values.len(), 1);
        assert_matches!(&values[0].kind, TimelineEventKind::UnableToDecrypt { .. });

        // And the companion generic update.
        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);

        // Bob should receive a new update from the cache.
        assert_let_timeout!(
            Duration::from_secs(1),
            Ok(RoomEventCacheUpdate::UpdateTimelineEvents(TimelineVectorDiffs { diffs, .. })) =
                subscriber.recv()
        );

        // It should replace the UTD with a decrypted event.
        assert_eq!(diffs.len(), 1);
        assert_let!(VectorDiff::Set { index, value } = &diffs[0]);
        assert_eq!(*index, 0);
        assert_matches!(&value.kind, TimelineEventKind::Decrypted { .. });

        // And the companion generic update.
        assert_let_timeout!(
            Ok(RoomEventCacheGenericUpdate { room_id: expected_room_id }) = generic_stream.recv()
        );
        assert_eq!(expected_room_id, room_id);
        assert!(generic_stream.is_empty());
    }

    /// Helper method to send an encrypted message to a room, and capture both
    /// the sent event and the to-device message sharing its room key.
    ///
    /// The message must share a new room key: it has to be the first message in
    /// the room, or the first one after the room key was discarded.
    async fn send_encrypted(
        matrix_mock_server: &MatrixMockServer,
        client: &Client,
        room_id: &RoomId,
        event_id: &EventId,
        content: impl MessageLikeEventContent,
    ) -> (Raw<AnySyncTimelineEvent>, Raw<EncryptedToDeviceEvent>) {
        let user_id = client.user_id().unwrap();
        let room = client.get_room(room_id).unwrap();

        let (event_receiver, mock) =
            matrix_mock_server.mock_room_send().ok_with_capture(event_id, user_id);
        // Keep the guards bound until the end of the method, or the mocks are
        // dropped immediately.
        let _send_guard = mock.mock_once().mount_as_scoped().await;
        let (_to_device_guard, room_key) =
            matrix_mock_server.mock_capture_put_to_device(user_id).await;

        room.send(content).await.unwrap();

        (event_receiver.await.unwrap(), room_key.await)
    }

    /// Bundle `child` as the latest thread event of `root`.
    fn with_bundled_thread(
        root: &Raw<AnySyncTimelineEvent>,
        child: &Raw<AnySyncTimelineEvent>,
    ) -> Raw<AnySyncTimelineEvent> {
        let mut root: serde_json::Value = root.deserialize_as().unwrap();
        root["unsigned"] = json!({
            "m.relations": {
                "m.thread": {
                    "latest_event": child,
                    "count": 1,
                    "current_user_participated": false,
                },
            },
        });
        Raw::new(&root).unwrap().cast_unchecked()
    }

    /// Helper method to sync room keys to a client, in a single sync response.
    async fn sync_room_keys(
        matrix_mock_server: &MatrixMockServer,
        client: &Client,
        room_keys: &[Raw<EncryptedToDeviceEvent>],
    ) {
        matrix_mock_server
            .mock_sync()
            .ok_and_run(client, |builder| {
                for room_key in room_keys {
                    builder.add_to_device_event(room_key.deserialize_as().unwrap());
                }
            })
            .await;
        // Allow the redecryptor some time to retry any UTDs.
        sleep(Duration::from_millis(100)).await;
    }

    /// Helper method to sync a joined room update to a client.
    async fn sync_room(
        matrix_mock_server: &MatrixMockServer,
        client: &Client,
        room: JoinedRoomBuilder,
    ) {
        matrix_mock_server
            .mock_sync()
            .ok_and_run(client, |builder| {
                builder.add_joined_room(room);
            })
            .await;
        // Allow the redecryptor some time to retry any UTDs.
        sleep(Duration::from_millis(200)).await;
    }

    /// Get the cached timeline event kind for a given event ID in a room, if it
    /// exists. Returns `None` if the event is not in the cache.
    async fn get_cached_timeline_event_kind(
        client: &Client,
        room_id: &RoomId,
        event_id: &EventId,
    ) -> Option<TimelineEventKind> {
        client
            .get_room(room_id)
            .unwrap()
            .load_or_fetch_event(event_id, None)
            .await
            .map(|event| event.kind)
            // An error here means the event is not in the cache, so we return `None`.
            .ok()
    }

    /// Helper method to create a thread reply event contents.
    fn make_thread_reply_event_content(
        root_id: &EventId,
        sender: &UserId,
    ) -> RoomMessageEventContent {
        RoomMessageEventContent::text_plain("In the thread").make_for_thread(
            ReplyMetadata::new(
                root_id,
                sender,
                Some(&Thread::plain(root_id.to_owned(), root_id.to_owned())),
            ),
            ReplyWithinThread::No,
            AddMentions::No,
        )
    }

    /// Case 1 (normal): the key arrives first, then the root and the reply as
    /// separate events.
    #[async_test]
    async fn test_thread_reply_in_timeline_after_key() {
        let room_id = room_id!("!test:localhost");
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        // Alice and Bob are in an encrypted room ...
        let (alice, bob, server, _) = set_up_clients(room_id, true, false).await;
        let alice_id = alice.user_id().unwrap();

        // ... in which Alice sends a message.
        let (root, root_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            root_id,
            RoomMessageEventContent::text_plain("Root"),
        )
        .await;

        // Alice discards the room key ...
        alice.get_room(room_id).unwrap().discard_room_key().await.unwrap();

        // ... then sends a reply in a new thread using a newly generated room
        // key.
        let (reply, reply_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            reply_id,
            make_thread_reply_event_content(root_id, alice_id),
        )
        .await;

        // Bob receives both room keys first, then the root and reply events.
        sync_room_keys(&server, &bob, &[root_key, reply_key]).await;
        sync_room(&server, &bob, JoinedRoomBuilder::new(room_id).add_timeline_bulk([root, reply]))
            .await;

        // Bob should now have both events in his cache, and they should be
        // decrypted.
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, root_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, reply_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
    }

    /// Case 2: The key arrives first, then the root and bundled reply arrive in
    /// a single sync.
    #[async_test]
    async fn test_bundled_thread_reply_after_key_decryptable_root() {
        let room_id = room_id!("!test:localhost");
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        // Alice and Bob are in an encrypted room ...
        let (alice, bob, server, _) = set_up_clients(room_id, true, false).await;
        let alice_id = alice.user_id().unwrap();

        // ... in which Alice sends a message.
        let (root, root_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            root_id,
            RoomMessageEventContent::text_plain("Root"),
        )
        .await;

        // Alice discards the room key ...
        alice.get_room(room_id).unwrap().discard_room_key().await.unwrap();

        // ... then sends a reply in a new thread using a newly generated room
        // key.
        let (reply, reply_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            reply_id,
            make_thread_reply_event_content(root_id, alice_id),
        )
        .await;

        // Bob receives both room keys first, then the reply bundled as the
        // latest thread event of the root.
        sync_room_keys(&server, &bob, &[root_key, reply_key]).await;
        sync_room(
            &server,
            &bob,
            // Servers only bundle aggregations into limited timelines, per https://spec.matrix.org/latest/client-server-api/#aggregations-of-child-events
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(with_bundled_thread(&root, &reply))
                .set_timeline_limited()
                .set_timeline_prev_batch("prev_batch"),
        )
        .await;

        // Bob should have both events in his cache, and they should be
        // decrypted.
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, root_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, reply_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
    }

    /// Case 3: The root key arrives first, then the root and bundled reply
    /// arrive in a single sync, then the reply key arrives.
    #[async_test]
    async fn test_bundled_thread_reply_key_arrives_later() {
        let room_id = room_id!("!test:localhost");
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        // Alice and Bob are in an encrypted room ...
        let (alice, bob, server, _) = set_up_clients(room_id, true, false).await;
        let alice_id = alice.user_id().unwrap();

        // ... in which Alice sends a message.
        let (root, root_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            root_id,
            RoomMessageEventContent::text_plain("Root"),
        )
        .await;

        // Alice discards the room key ...
        alice.get_room(room_id).unwrap().discard_room_key().await.unwrap();

        // ... then sends a reply in a new thread using a newly generated room
        // key.
        let (reply, reply_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            reply_id,
            make_thread_reply_event_content(root_id, alice_id),
        )
        .await;

        // Bob receives the root key first, then the root and reply events
        // bundled together, but not the reply key.
        sync_room_keys(&server, &bob, &[root_key]).await;
        sync_room(
            &server,
            &bob,
            // Servers only bundle aggregations into limited timelines, per https://spec.matrix.org/latest/client-server-api/#aggregations-of-child-events
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(with_bundled_thread(&root, &reply))
                .set_timeline_limited()
                .set_timeline_prev_batch("prev_batch"),
        )
        .await;

        // Bob should have both events in his cache, but should only be able to
        // decrypt the root.
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, root_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
        // Bob should also know why the decryption failed, rather than a generic
        // `UnableToDecryptReason::Unknown`.
        assert_let!(
            Some(TimelineEventKind::UnableToDecrypt { utd_info, .. }) =
                get_cached_timeline_event_kind(&bob, room_id, reply_id).await
        );
        assert_matches!(
            utd_info.reason,
            UnableToDecryptReason::MissingMegolmSession { withheld_code: None }
        );

        // Now Bob receives the reply key ...
        sync_room_keys(&server, &bob, &[reply_key]).await;

        // ... and should therefore be able to decrypt the reply as well.
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, reply_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
    }

    /// Case 4: The reply key arrives first, then the root and bundled reply
    /// arrive in a single sync, then the root key arrives.
    #[async_test]
    async fn test_bundled_thread_reply_root_key_arrives_later() {
        let room_id = room_id!("!test:localhost");
        let root_id = event_id!("$root");
        let reply_id = event_id!("$reply");

        // Alice and Bob are in an encrypted room ...
        let (alice, bob, server, _) = set_up_clients(room_id, true, false).await;
        let alice_id = alice.user_id().unwrap();

        // ... in which Alice sends a message.
        let (root, root_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            root_id,
            RoomMessageEventContent::text_plain("Root"),
        )
        .await;

        // Alice discards the room key ...
        alice.get_room(room_id).unwrap().discard_room_key().await.unwrap();

        // ... then sends a reply in a new thread using a newly generated room
        // key.
        let (reply, reply_key) = send_encrypted(
            &server,
            &alice,
            room_id,
            reply_id,
            make_thread_reply_event_content(root_id, alice_id),
        )
        .await;

        // Bob receives the reply key first, then the root and reply events
        // bundled together, but not the root key.
        sync_room_keys(&server, &bob, &[reply_key]).await;
        sync_room(
            &server,
            &bob,
            // Servers only bundle aggregations into limited timelines, per https://spec.matrix.org/latest/client-server-api/#aggregations-of-child-events
            JoinedRoomBuilder::new(room_id)
                .add_timeline_event(with_bundled_thread(&root, &reply))
                .set_timeline_limited()
                .set_timeline_prev_batch("prev_batch"),
        )
        .await;

        // Bob should have both events in his cache. The root stays a UTD, since
        // its room key is still missing, but the reply must be
        // decrypted: it was bundled inside a UTD, so nothing decrypted
        // it on the way in, but Bob does have its room key, and the
        // redecryptor is asked to retry bundled UTDs as soon as they're
        // saved.
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, root_id).await,
            Some(TimelineEventKind::UnableToDecrypt { .. })
        );
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, reply_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );

        // Now Bob receives the root key ...
        sync_room_keys(&server, &bob, &[root_key]).await;

        // ... and should therefore be able to decrypt both the root and the
        // reply.
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, root_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
        assert_matches!(
            get_cached_timeline_event_kind(&bob, room_id, reply_id).await,
            Some(TimelineEventKind::Decrypted { .. })
        );
    }

    /// The key of a stored event arrives while the server sends a page that has
    /// this event and a new one.
    #[async_test]
    async fn test_a_key_that_arrives_during_a_backfill_reaches_the_handlers() {
        use std::ops::ControlFlow;

        use crate::event_cache::{BackfillEnd, EventHandlerCause};

        let room_id = room_id!("!test:localhost");
        let event_id = event_id!("$late_key");
        let (alice, bob, server) = set_up_clients_with(room_id, true, |builder| {
            builder.with_enable_automatic_back_pagination(true)
        })
        .await;
        let event_cache = bob.event_cache().unwrap();
        let (sender, mut decrypted) = tokio::sync::mpsc::unbounded_channel();
        event_cache.add_event_handler_with_cause(move |_, event, cause| {
            if event.event_id() == Some(event_id!("$late_key")) && !event.kind.is_utd() {
                sender.send(cause).unwrap();
            }
            Box::pin(async {})
        });

        let content = RoomMessageEventContent::text_plain("The key comes later");
        let (event, room_key) = send_encrypted(&server, &alice, room_id, event_id, content).await;
        let builder = JoinedRoomBuilder::new(room_id).add_timeline_event(event.clone());
        sync_room(&server, &bob, builder).await;
        let (room_event_cache, _drop_handles) = event_cache.room(room_id).await.unwrap();
        // The user's own message, so that no sync looks for unread ones
        let factory = EventFactory::new().room(room_id).sender(bob.user_id().unwrap());
        let builder = JoinedRoomBuilder::new(room_id)
            .set_timeline_limited()
            .set_timeline_prev_batch("gap")
            .add_timeline_event(factory.text_msg("mine").event_id(event_id!("$mine")));
        sync_room(&server, &bob, builder).await;
        let stored = room_event_cache.find_event(event_id).await.unwrap().unwrap();
        assert!(stored.kind.is_utd());

        let mut event: serde_json::Value = event.deserialize_as().unwrap();
        event["room_id"] = json!(room_id);
        let other = factory.text_msg("other").event_id(event_id!("$other")).into_raw_timeline();
        let (sender, is_asked) = tokio::sync::oneshot::channel();
        let sender = std::sync::Mutex::new(Some(sender));
        let response = ResponseTemplate::new(200)
            .set_delay(Duration::from_millis(600))
            .set_body_json(json!({ "start": "gap", "chunk": [other, event] }));
        server
            .mock_room_messages()
            .expect_any_access_token()
            .match_from("gap")
            .respond_with(move |_: &Request| {
                if let Some(sender) = sender.lock().unwrap().take() {
                    sender.send(()).unwrap();
                }
                response.clone()
            })
            .mount()
            .await;
        let cache = event_cache.clone();
        let backfill =
            spawn(async move { cache.backfill_room(room_id, |_| ControlFlow::Continue(())).await });
        timeout(is_asked, Duration::from_secs(5)).await.unwrap().unwrap();

        // The redecryptor can't get at the room before the backfill is done.
        let blocked = event_cache.inner.by_room.write().await;
        let new_keys = [room_key];
        let (_, end) = tokio::join!(sync_room_keys(&server, &bob, &new_keys), async move {
            let end = backfill.await.unwrap();
            drop(blocked);
            end
        });
        assert_eq!(end, BackfillEnd::ReachedStart);

        let cause = timeout(decrypted.recv(), Duration::from_secs(5)).await.unwrap().unwrap();
        assert_eq!(cause, EventHandlerCause::Decrypted);
        let stored = room_event_cache.find_event(event_id).await.unwrap().unwrap();
        assert_matches!(stored.kind, TimelineEventKind::Decrypted { .. });
    }
}
