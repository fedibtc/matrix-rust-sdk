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

//! The logic to paginate a cache (room, thread…) over the disk or the network.

use std::{pin::Pin, sync::Arc, time::Duration};

use eyeball::{ObservableWriteGuard, SharedObservable};
use futures_util::{
    FutureExt as _,
    future::{Either, Shared, ready},
};
use matrix_sdk_base::{
    SendOutsideWasm, SyncOutsideWasm, event_cache::Event, executor::AbortOnDrop, timeout::timeout,
};
use matrix_sdk_common::executor::spawn;
use tracing::{debug, instrument, trace, warn};

use super::super::Result;

/// Type to run paginations.
#[derive(Clone, Debug)]
pub(in super::super) struct Pagination<C: SendOutsideWasm + 'static> {
    pub cache: C,
}

impl<C: SendOutsideWasm + 'static> Pagination<C> {
    /// Create a new [`Pagination`].
    pub fn new(cache: C) -> Self {
        Self { cache }
    }
}

impl<C> Pagination<C>
where
    C: Clone + PaginatedCache + SendOutsideWasm + 'static + SyncOutsideWasm,
{
    /// Starts a back-pagination for the requested number of events.
    ///
    /// This automatically takes care of waiting for a pagination token from
    /// sync, if we haven't done that before.
    ///
    /// It will run multiple back-paginations until one of these two conditions
    /// is met:
    ///
    /// - either we've reached the start of the timeline,
    /// - or we've obtained enough events to fulfill the requested number of
    ///   events.
    #[instrument(skip(self))]
    pub async fn run_backwards_until(
        &self,
        num_requested_events: u16,
    ) -> Result<BackPaginationOutcome> {
        let mut events = Vec::new();

        loop {
            if let Some(outcome) = self.run_backwards_impl(num_requested_events).await? {
                events.extend(outcome.events);

                if outcome.reached_start || events.len() >= num_requested_events as usize {
                    return Ok(BackPaginationOutcome {
                        reached_start: outcome.reached_start,
                        events,
                    });
                }

                trace!(
                    "restarting back-pagination, because we haven't reached \
                     the start or obtained enough events yet"
                );
            }

            debug!("restarting back-pagination because of a timeline reset.");
        }
    }

    /// Run a single back-pagination for the requested number of events.
    ///
    /// This automatically takes care of waiting for a pagination token from
    /// sync, if we haven't done that before.
    #[instrument(skip(self))]
    pub async fn run_backwards_once(&self, batch_size: u16) -> Result<BackPaginationOutcome> {
        loop {
            if let Some(outcome) = self.run_backwards_impl(batch_size).await? {
                return Ok(outcome);
            }

            debug!("restarting back-pagination because of a timeline reset");
        }
    }

    /// Paginate from either the storage or the network, and let pagination
    /// status observers know about updates.
    ///
    /// Returns `Ok(None)` if the pagination token used during a network
    /// pagination has disappeared from the in-memory linked chunk after
    /// handling the response.
    // Implementation note: return a future instead of making the function
    // async, so as to not cause issues because the `cache` field is borrowed
    // across await points.
    fn run_backwards_impl(
        &self,
        batch_size: u16,
    ) -> impl Future<Output = Result<Option<BackPaginationOutcome>>> {
        // There is at least one gap that must be resolved; reach the network.
        // First, ensure there's no other ongoing back-pagination.
        let status_observable = self.cache.status();

        let mut status_guard = status_observable.write();
        let mut replaced = None;

        match &*status_guard {
            SharedPaginationStatus::Idle { hit_timeline_start } => {
                if *hit_timeline_start {
                    // Force an extra notification for observers.
                    ObservableWriteGuard::set(
                        &mut status_guard,
                        SharedPaginationStatus::Idle { hit_timeline_start: true },
                    );

                    return Either::Left(ready(Ok(Some(BackPaginationOutcome {
                        reached_start: true,
                        events: Vec::new(),
                    }))));
                }
            }

            SharedPaginationStatus::Paginating { shared_task: shared }
                if shared.is_backfill && !self.cache.is_backfill() =>
            {
                // Take over from the backfill: the events must go to the
                // handlers of those that are paginated.
                replaced = Some(shared.clone());
            }

            SharedPaginationStatus::Paginating { shared_task: shared } => {
                // There was already a back-pagination request in progress; wait
                // for it to finish and return its result.
                let shared = shared.clone();
                drop(status_guard);
                return Either::Right(shared.fut.clone());
            }
        }

        let id = PaginationId::default();

        let end_status_guard = SetStatusOnDrop {
            id: id.clone(),
            prev_status: if replaced.is_some() {
                SharedPaginationStatus::Idle { hit_timeline_start: false }
            } else {
                status_guard.clone()
            },
            pagination_status: status_observable.clone(),
        };

        let this = self.clone();

        let fut: Pin<Box<dyn SharedPaginationFuture>> = Box::pin(async move {
            match this.paginate_backwards_impl(batch_size, &end_status_guard).await? {
                Some(outcome) => {
                    // Back-pagination's over and successful: notify subscribers
                    // that it ended, instead of resetting the status to the
                    // previous value.
                    let was_current = end_status_guard.finish(SharedPaginationStatus::Idle {
                        hit_timeline_start: outcome.reached_start,
                    });

                    // If the status has been reset since the events were
                    // loaded, the cache has unloaded them again: don't return
                    // them, restart instead.
                    Ok(was_current.then_some(outcome))
                }

                None => Ok(None),
            }
        });

        let shared_task = fut.shared();

        // Start polling in the background, in a spawned task.
        let shared_task_clone = shared_task.clone();
        let join_handle = spawn(async move {
            if let Err(err) = shared_task_clone.await {
                warn!("event cache back-pagination failed: {err}");
            }
        });

        ObservableWriteGuard::set(
            &mut status_guard,
            SharedPaginationStatus::Paginating {
                shared_task: SharedPaginationTask {
                    id,
                    fut: shared_task.clone(),
                    is_backfill: self.cache.is_backfill(),
                    _replaced: replaced.map(Box::new),
                    _join_handle: Arc::new(AbortOnDrop::new(join_handle)),
                },
            },
        );

        // Release the shared lock before waiting for the task to complete.
        drop(status_guard);

        Either::Right(shared_task)
    }

    /// Paginate from either the storage or the network.
    ///
    /// This method isn't concerned with setting the pagination status; only the
    /// caller is.
    ///
    /// Returns `Ok(None)` if the pagination must be restarted: either the
    /// pagination token used during a network pagination has disappeared from
    /// the in-memory linked chunk after handling the response, or the status
    /// isn't about this pagination anymore.
    async fn paginate_backwards_impl(
        &self,
        batch_size: u16,
        status_guard: &SetStatusOnDrop,
    ) -> Result<Option<BackPaginationOutcome>> {
        // A linked chunk might not be entirely loaded (if it's been
        // lazy-loaded). Try to load from disk/storage first, then from network
        // if disk/storage indicated there's no previous events chunk to load.

        loop {
            match self.cache.load_more_events_backwards(|| status_guard.is_current()).await? {
                LoadMoreEventsBackwardsOutcome::Gap {
                    prev_token,
                    waited_for_initial_prev_token,
                } => {
                    if prev_token.is_none() && !waited_for_initial_prev_token {
                        // We didn't reload a pagination token, and we haven't
                        // waited for one; wait and start over.

                        const DEFAULT_WAIT_FOR_TOKEN_DURATION: Duration = Duration::from_secs(3);

                        // Otherwise, wait for a notification that we received a
                        // previous-batch token.
                        trace!("waiting for a pagination token…");

                        let _ = timeout(
                            self.cache.wait_for_prev_token(),
                            DEFAULT_WAIT_FOR_TOKEN_DURATION,
                        )
                        .await;

                        trace!("done waiting");

                        self.cache.mark_has_waited_for_initial_prev_token().await?;

                        // Retry!
                        //
                        // Note: the next call to `load_more_events_backwards`
                        // should not return `WaitForInitialPrevToken` because
                        // we've just marked we've waited for the initial
                        // `prev_token`, so this is not an infinite loop.
                        //
                        // Note 2: not a recursive call, because recursive and
                        // async have a bad time together.
                        continue;
                    }

                    // We have a gap, so resolve it with a network
                    // back-pagination.
                    return self
                        .paginate_backwards_with_network(batch_size, prev_token, status_guard)
                        .await;
                }

                LoadMoreEventsBackwardsOutcome::Outdated => return Ok(None),

                LoadMoreEventsBackwardsOutcome::StartOfTimeline => {
                    return Ok(Some(BackPaginationOutcome { reached_start: true, events: vec![] }));
                }

                LoadMoreEventsBackwardsOutcome::Events { events, reached_start } => {
                    return Ok(Some(BackPaginationOutcome {
                        reached_start,
                        // This is a backwards pagination.
                        // `BackPaginationOutcome` expects events to be in
                        // “reverse order”.
                        events: events.into_iter().rev().collect(),
                    }));
                }
            }
        }
    }

    /// Run a single pagination request to the server.
    ///
    /// Returns `Ok(None)` if the pagination token used during the request has
    /// disappeared from the in-memory linked chunk after handling the response.
    async fn paginate_backwards_with_network(
        &self,
        batch_size: u16,
        prev_token: Option<String>,
        status_guard: &SetStatusOnDrop,
    ) -> Result<Option<BackPaginationOutcome>> {
        let Some((events, new_token)) =
            self.cache.paginate_backwards_with_network(batch_size, &prev_token).await?
        else {
            // Return an empty default response.
            return Ok(Some(BackPaginationOutcome {
                reached_start: false,
                events: Default::default(),
            }));
        };

        self.cache
            .conclude_backwards_pagination_from_network(events, prev_token, new_token, || {
                status_guard.is_current()
            })
            .await
    }
}

trait SharedPaginationFuture:
    Future<Output = Result<Option<BackPaginationOutcome>>> + SendOutsideWasm
{
}

impl<T: Future<Output = Result<Option<BackPaginationOutcome>>> + SendOutsideWasm>
    SharedPaginationFuture for T
{
}

/// Identifies a single pagination run.
#[derive(Clone, Default)]
struct PaginationId(Arc<()>);

impl PartialEq for PaginationId {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// State for having a pagination run in the background, and be awaited upon by
/// several tasks.
///
/// Such a pagination may be started automatically or manually. It's possible
/// for a manual caller to wait upon its completion, by awaiting the underlying
/// shared future.
#[derive(Clone)]
pub(in super::super) struct SharedPaginationTask {
    /// Which pagination run this is.
    id: PaginationId,

    /// The shared future for a pagination request running in the background, so
    /// that multiple callers can await it.
    fut: Shared<Pin<Box<dyn SharedPaginationFuture>>>,

    /// Whether this is a backfill, which any other pagination replaces.
    is_backfill: bool,

    /// The backfill that this pagination has replaced. Dropping it aborts it,
    /// and it may be saving a page. Once this pagination is over, it isn't:
    /// both do that under the lock on the state.
    _replaced: Option<Box<SharedPaginationTask>>,

    /// The owned task that started the above future.
    _join_handle: Arc<AbortOnDrop<()>>,
}

#[derive(Clone)]
pub(in super::super) enum SharedPaginationStatus {
    /// No pagination is happening right now.
    Idle {
        /// Have we hit the start of the timeline, i.e. paginating wouldn't have
        /// any effect?
        hit_timeline_start: bool,
    },

    /// Pagination is already running in the background.
    Paginating { shared_task: SharedPaginationTask },
}

pub(in super::super) trait PaginatedCache {
    fn status(&self) -> &SharedObservable<SharedPaginationStatus>;

    /// Whether this paginates for a backfill, which any other pagination
    /// replaces.
    fn is_backfill(&self) -> bool {
        false
    }

    /// Load the previous chunk from the store, if any, and send the
    /// corresponding update to the observers.
    ///
    /// Resetting the status and unloading events happen under the lock on the
    /// state. So `is_current`, which tells whether the status is still about
    /// the calling pagination, must be checked after having acquired this lock
    /// and before changing anything: if the status is reset later, the cache has
    /// since shrunk to its last chunk, and what this call has loaded may be
    /// gone.
    fn load_more_events_backwards(
        &self,
        is_current: impl Fn() -> bool + SendOutsideWasm + SyncOutsideWasm,
    ) -> impl Future<Output = Result<LoadMoreEventsBackwardsOutcome>> + SendOutsideWasm;

    fn mark_has_waited_for_initial_prev_token(
        &self,
    ) -> impl Future<Output = Result<()>> + SendOutsideWasm;

    fn wait_for_prev_token(&self) -> impl Future<Output = ()> + SendOutsideWasm;

    fn paginate_backwards_with_network(
        &self,
        batch_size: u16,
        prev_token: &Option<String>,
    ) -> impl Future<Output = Result<Option<(Vec<Event>, Option<String>)>>> + SendOutsideWasm;

    /// Insert the events of a network response, and send the corresponding
    /// update to the observers.
    ///
    /// Returns `Ok(None)` if the pagination must be restarted. See
    /// [`Self::load_more_events_backwards`] about `is_current`.
    fn conclude_backwards_pagination_from_network(
        &self,
        events: Vec<Event>,
        prev_token: Option<String>,
        new_token: Option<String>,
        is_current: impl Fn() -> bool + SendOutsideWasm + SyncOutsideWasm,
    ) -> impl Future<Output = Result<Option<BackPaginationOutcome>>> + SendOutsideWasm;
}

/// Status for the pagination on a cache.
#[derive(Debug, PartialEq, Clone, Copy)]
#[cfg_attr(feature = "uniffi", derive(uniffi::Enum))]
pub enum PaginationStatus {
    /// No pagination is happening right now.
    Idle {
        /// Have we hit the start of the timeline, i.e. paginating wouldn't have
        /// any effect?
        hit_timeline_start: bool,
    },

    /// Pagination is already running in the background.
    Paginating,
}

/// Small RAII guard to set the pagination status when a pagination ends: to the
/// status given to [`Self::finish`], or to the previous status if the
/// pagination failed or was cancelled.
///
/// It does nothing if the status isn't about this pagination anymore. The cache
/// may have reset the status in the meantime, because it has unloaded events:
/// this pagination's result, like having reached the start of the timeline, is
/// then outdated. Another pagination may even have started since.
struct SetStatusOnDrop {
    id: PaginationId,
    prev_status: SharedPaginationStatus,
    pagination_status: SharedObservable<SharedPaginationStatus>,
}

impl SetStatusOnDrop {
    /// Whether the status is still about this pagination.
    fn is_current(&self) -> bool {
        self.is_about_this_pagination(&self.pagination_status.read())
    }

    /// End the pagination with this status.
    ///
    /// Returns whether the status was still about this pagination.
    fn finish(self, status: SharedPaginationStatus) -> bool {
        self.set_if_current(status)
    }

    fn is_about_this_pagination(&self, status: &SharedPaginationStatus) -> bool {
        matches!(
            status,
            SharedPaginationStatus::Paginating { shared_task } if shared_task.id == self.id
        )
    }

    fn set_if_current(&self, status: SharedPaginationStatus) -> bool {
        let mut status_guard = self.pagination_status.write();

        if !self.is_about_this_pagination(&status_guard) {
            return false;
        }

        let prev_status = ObservableWriteGuard::set(&mut status_guard, status);

        // Release the lock before dropping the shared task, as this may run
        // arbitrary destructors.
        drop(status_guard);
        drop(prev_status);

        true
    }
}

impl Drop for SetStatusOnDrop {
    fn drop(&mut self) {
        // This has no effect after `Self::finish`.
        self.set_if_current(self.prev_status.clone());
    }
}

/// The result of a single back-pagination request.
#[derive(Clone, Debug)]
pub struct BackPaginationOutcome {
    /// Did the back-pagination reach the start of the timeline?
    pub reached_start: bool,

    /// All the events that have been returned in the back-pagination request.
    ///
    /// Events are presented in reverse order: the first element of the vec, if
    /// present, is the most "recent" event from the chunk (or technically, the
    /// last one in the topological ordering).
    pub events: Vec<Event>,
}

/// Internal type to represent the output of
/// [`PaginatedCache::load_more_events_backwards`].
#[derive(Debug)]
pub(in super::super) enum LoadMoreEventsBackwardsOutcome {
    /// A gap has been inserted.
    Gap {
        /// The previous batch token to be used as the "end" parameter in the
        /// back-pagination request.
        prev_token: Option<String>,

        waited_for_initial_prev_token: bool,
    },

    /// The start of the timeline has been reached.
    StartOfTimeline,

    /// The pagination status isn't about this pagination anymore; nothing has
    /// been loaded.
    Outdated,

    /// Events have been inserted.
    Events { events: Vec<Event>, reached_start: bool },
}

#[cfg(all(test, not(target_family = "wasm")))]
mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };

    use eyeball::SharedObservable;
    use matrix_sdk_base::event_cache::Event;
    use matrix_sdk_common::{SendOutsideWasm, SyncOutsideWasm};
    use matrix_sdk_test::async_test;
    use tokio::sync::oneshot;

    use super::{
        super::super::Result, BackPaginationOutcome, LoadMoreEventsBackwardsOutcome,
        PaginatedCache, Pagination, SharedPaginationStatus,
    };

    /// A cache whose paginations reach the start of the timeline once the test
    /// lets them.
    #[derive(Clone)]
    struct ControlledCache {
        status: SharedObservable<SharedPaginationStatus>,
        /// One receiver per pagination, in order.
        gates: Arc<Mutex<VecDeque<oneshot::Receiver<()>>>>,
    }

    impl PaginatedCache for ControlledCache {
        fn status(&self) -> &SharedObservable<SharedPaginationStatus> {
            &self.status
        }

        async fn load_more_events_backwards(
            &self,
            _is_current: impl Fn() -> bool + SendOutsideWasm + SyncOutsideWasm,
        ) -> Result<LoadMoreEventsBackwardsOutcome> {
            let gate = self.gates.lock().unwrap().pop_front().unwrap();
            gate.await.unwrap();
            Ok(LoadMoreEventsBackwardsOutcome::StartOfTimeline)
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

    /// Start a pagination, reset the status as shrinking the cache does, then
    /// start a second pagination.
    ///
    /// The first pagination is still awaited by its caller, so it isn't
    /// cancelled.
    macro_rules! two_paginations {
        ($pagination:ident, $first:ident, $first_gate:ident, $second:ident, $second_gate:ident) => {
            let ($first_gate, first_rx) = oneshot::channel();
            let ($second_gate, second_rx) = oneshot::channel();

            let $pagination = Pagination::new(ControlledCache {
                status: SharedObservable::new(SharedPaginationStatus::Idle {
                    hit_timeline_start: false,
                }),
                gates: Arc::new(Mutex::new(VecDeque::from([first_rx, second_rx]))),
            });

            let mut $first = Box::pin($pagination.run_backwards_once(20));
            assert!(futures_util::poll!(&mut $first).is_pending());

            $pagination
                .cache
                .status
                .set(SharedPaginationStatus::Idle { hit_timeline_start: false });

            let mut $second = Box::pin($pagination.run_backwards_once(20));
            assert!(futures_util::poll!(&mut $second).is_pending());
        };
    }

    #[async_test]
    async fn test_superseded_pagination_does_not_change_the_status_when_it_ends() {
        two_paginations!(pagination, first, first_gate, second, second_gate);

        // The result of the first pagination is outdated, so its caller waits
        // for the second one.
        first_gate.send(()).unwrap();
        assert!(futures_util::poll!(&mut first).is_pending());
        assert!(matches!(pagination.cache.status.get(), SharedPaginationStatus::Paginating { .. }));

        second_gate.send(()).unwrap();
        assert!(second.await.unwrap().reached_start);
        assert!(first.await.unwrap().reached_start);
        assert!(matches!(
            pagination.cache.status.get(),
            SharedPaginationStatus::Idle { hit_timeline_start: true }
        ));
    }

    #[async_test]
    async fn test_superseded_pagination_does_not_change_the_status_when_it_is_dropped() {
        two_paginations!(pagination, first, _first_gate, second, second_gate);

        // Drop the last caller, and let the runtime drop the aborted task.
        drop(first);
        tokio::task::yield_now().await;
        assert!(matches!(pagination.cache.status.get(), SharedPaginationStatus::Paginating { .. }));

        second_gate.send(()).unwrap();
        assert!(second.await.unwrap().reached_start);
        assert!(matches!(
            pagination.cache.status.get(),
            SharedPaginationStatus::Idle { hit_timeline_start: true }
        ));
    }
}
