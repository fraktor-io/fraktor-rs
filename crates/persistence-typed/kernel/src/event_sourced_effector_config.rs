// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Configuration of an [`EventSourcedEffector`](crate::EventSourcedEffector). The settings mean the same
//! as those of Pekko's `EventSourcedBehavior` (`EventSourcedBehaviorImpl.scala:100-124,258-308`).

use alloc::{string::String, sync::Arc, vec::Vec};
use core::num::NonZeroU64;

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, drop_one_by_one::DropOneByOne, UserValue};
use fraktor_actor_typed_kernel::behavior::BackoffSupervisorStrategy;
use fraktor_persistence_domain::event_sourcing::Recovery;
use fraktor_persistence_port::PersistencePluginId;
use fraktor_persistence_typed_domain::{
  effector::TypedStashOverflowStrategy, event_sourcing::RetentionCriteria, identity::PersistenceId,
};

use crate::{
  internal::{EventSourcedSettings, NoOpSnapshotAdapter},
  signal::EffectorSignal,
  EventAdapter, SnapshotAdapter,
};

type InitialState<S> = Arc<dyn Fn() -> S + Send + Sync>;
type ApplyEvent<S, E> = Arc<dyn Fn(S, &E, u64) -> S + Send + Sync>;
type Tagger<S, E> = Arc<dyn Fn(&S, &E) -> Vec<String> + Send + Sync>;
type SnapshotWhen<S, E> = Arc<dyn Fn(&S, &E, u64) -> bool + Send + Sync>;
type SignalHandler<S> = Arc<dyn Fn(&S, &EffectorSignal, Option<u64>) -> Result<bool, ActorError> + Send + Sync>;
type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;

/// Configuration of an [`EventSourcedEffector`](crate::EventSourcedEffector) for state `S` and
/// events `E`. The state is `Clone` and `Sync`, because the aggregate keeps the state before a write
/// next to the one after it; put a large state into an `Arc`.
///
/// The last owner drops each closure and each adapter by itself, and keeps a panic of the drop inside.
///
/// Connects directly to the shared `/system` journal, snapshot store, and `/system/recoveryPermitter`
/// actors registered in [`PersistenceSetup`](fraktor_persistence_kernel::extension::PersistenceSetup).
pub struct EventSourcedEffectorConfig<S, E> {
  pub(crate) persistence_id: String,
  pub(crate) recovery: Recovery,
  pub(crate) retention: RetentionCriteria,
  pub(crate) settings: EventSourcedSettings,
  pub(crate) writer_id: String,
  pub(crate) initial_state: UserValue<InitialState<S>>,
  pub(crate) apply_event: UserValue<ApplyEvent<S, E>>,
  pub(crate) adapter: UserValue<Arc<dyn EventAdapter<E>>>,
  pub(crate) snapshot_adapter: UserValue<Arc<dyn SnapshotAdapter<S>>>,
  pub(crate) tagger: UserValue<Tagger<S, E>>,
  pub(crate) snapshot_when: UserValue<SnapshotWhen<S, E>>,
  pub(crate) on_persist_failure: Option<BackoffSupervisorStrategy>,
  pub(crate) signal_handler: DropOneByOne<Option<SignalHandler<S>>>,
  pub(crate) clock: UserValue<Clock>,
}

impl<S, E> EventSourcedEffectorConfig<S, E>
where
  S: Clone + Send + Sync + 'static,
{
  /// Creates the configuration for entity `persistence_id` backed by the actor system's shared
  /// [`Persistence`](fraktor_persistence_kernel::extension::Persistence) plugin actors.
  ///
  /// Recovery loads the latest snapshot (when a snapshot store is configured) and folds replayed
  /// events over `initial_state` via `apply_event`. Live writes apply `apply_event` before sending
  /// to the journal, separating state updates from side effects (`Running.scala:558-566,797-833`).
  ///
  /// # Panics
  ///
  /// Panics when `persistence_id` is empty or contains only characters up to U+0020, matching
  /// Pekko (`PersistenceId.scala:159-160`).
  pub fn new(
    persistence_id: impl Into<String>,
    initial_state: impl Fn() -> S + Send + Sync + 'static,
    apply_event: impl Fn(S, &E) -> S + Send + Sync + 'static,
    adapter: impl EventAdapter<E>,
  ) -> Self {
    Self::new_with_sequence_number(
      persistence_id,
      initial_state,
      move |state, event, _| apply_event(state, event),
      adapter,
    )
  }

  /// The same with an event handler whose last argument is the sequence number of the event
  /// ([`EventSourcedBehavior::last_sequence_number`](crate::behavior::EventSourcedBehavior::last_sequence_number)).
  ///
  /// The number has moved to the event before the handler runs, during recovery and for each event of
  /// a batch (`Running.scala:544,617`, `ReplayingEvents.scala:146`).
  ///
  /// # Panics
  ///
  /// Panics as [`new`](Self::new) does.
  pub fn new_with_sequence_number(
    persistence_id: impl Into<String>,
    initial_state: impl Fn() -> S + Send + Sync + 'static,
    apply_event: impl Fn(S, &E, u64) -> S + Send + Sync + 'static,
    adapter: impl EventAdapter<E>,
  ) -> Self {
    // They come before the check of the ID, whose panic would drop them.
    let initial_state: UserValue<InitialState<S>> = UserValue::new(Arc::new(initial_state));
    let apply_event: UserValue<ApplyEvent<S, E>> = UserValue::new(Arc::new(apply_event));
    let adapter: UserValue<Arc<dyn EventAdapter<E>>> = UserValue::new(Arc::new(adapter));
    let Ok(persistence_id) = PersistenceId::of_unique_id(persistence_id) else {
      panic!("persistenceId must not be empty");
    };
    let persistence_id = String::from(persistence_id);
    Self {
      writer_id: persistence_id.clone(),
      persistence_id,
      recovery: Recovery::Default,
      retention: RetentionCriteria::Disabled,
      settings: EventSourcedSettings::default(),
      initial_state,
      apply_event,
      adapter,
      snapshot_adapter: UserValue::new(Arc::new(NoOpSnapshotAdapter)),
      tagger: UserValue::new(Arc::new(|_, _| Vec::new())),
      snapshot_when: UserValue::new(Arc::new(|_, _, _| false)),
      on_persist_failure: None,
      signal_handler: DropOneByOne(None),
      clock: UserValue::new(Arc::new(|| 0)),
    }
  }

  /// Names the writer prefix used by replay filtering to distinguish overlapping writers.
  ///
  /// Each incarnation appends the actor system UID, actor UID, and a monotonic instance id so
  /// restarts never collide (`EventSourcedBehaviorImpl.scala:68-78`).
  #[must_use]
  pub fn with_writer_id(mut self, writer_id: impl Into<String>) -> Self {
    self.writer_id = writer_id.into();
    self
  }

  /// Limits how many commands can wait in the internal stash during recovery, writing, or
  /// snapshotting (`EventSourcedBehavior.withStashCapacity`). The default is `4096`.
  #[must_use]
  pub const fn with_stash_capacity(mut self, capacity: NonZeroU64) -> Self {
    self.settings.stash_capacity = capacity;
    self
  }

  /// Sets the response to a full command stash. By default a warning names the command
  /// and a dropped event is published. The fail policy raises a stash overflow error.
  #[must_use]
  pub const fn with_stash_overflow_strategy(mut self, strategy: TypedStashOverflowStrategy) -> Self {
    self.settings.stash_overflow_strategy = strategy;
    self
  }

  /// Selects a named journal plugin from `PersistenceSetup` instead of the default journal
  /// (`EventSourcedBehavior.withJournalPluginId`).
  #[must_use]
  pub fn with_journal_plugin(mut self, plugin_id: PersistencePluginId) -> Self {
    self.settings.journal_plugin_id = Some(plugin_id);
    self
  }

  /// Selects a named snapshot store plugin from `PersistenceSetup` instead of the default snapshot
  /// store (`EventSourcedBehavior.withSnapshotPluginId`).
  #[must_use]
  pub fn with_snapshot_plugin(mut self, plugin_id: PersistencePluginId) -> Self {
    self.settings.snapshot_plugin_id = Some(plugin_id);
    self
  }

  /// Configures the [`SnapshotAdapter`] converting state `S` to and from snapshot store payloads
  /// (`EventSourcedBehavior.snapshotAdapter`). Without one, the state itself is the payload, so its
  /// type needs a serializer (`NoOpSnapshotAdapter.scala:24-26`).
  #[must_use]
  pub fn with_snapshot_adapter(mut self, adapter: impl SnapshotAdapter<S>) -> Self {
    self.snapshot_adapter = UserValue::new(Arc::new(adapter));
    self
  }

  /// Configures a predicate deciding whether to save a snapshot after persisting an event
  /// (`EventSourcedBehavior.snapshotWhen`, `BehaviorSetup.scala:189-200`).
  #[must_use]
  pub fn with_snapshot_when(mut self, predicate: impl Fn(&S, &E, u64) -> bool + Send + Sync + 'static) -> Self {
    self.snapshot_when = UserValue::new(Arc::new(predicate));
    self
  }

  /// Configures automatic snapshot and event/snapshot retention (`EventSourcedBehavior.withRetention`).
  #[must_use]
  pub const fn with_retention(mut self, retention: RetentionCriteria) -> Self {
    self.retention = retention;
    self
  }

  /// Configures an event tagger independent of state (`EventSourcedBehavior.withTagger`).
  #[must_use]
  pub fn with_tagger(mut self, tagger: impl Fn(&E) -> Vec<String> + Send + Sync + 'static) -> Self {
    self.tagger = UserValue::new(Arc::new(move |_, event| tagger(event)));
    self
  }

  /// Configures an event tagger receiving the post-event state and event
  /// (`EventSourcedBehavior.withTaggerForState`, `Running.scala:679`).
  #[must_use]
  pub fn with_tagger_for_state(mut self, tagger: impl Fn(&S, &E) -> Vec<String> + Send + Sync + 'static) -> Self {
    self.tagger = UserValue::new(Arc::new(tagger));
    self
  }

  /// Configures recovery snapshot criteria and replay bounds (`EventSourcedBehavior.withRecovery`).
  #[must_use]
  pub const fn with_recovery(mut self, recovery: Recovery) -> Self {
    self.recovery = recovery;
    self
  }

  /// Configures backoff supervision for [`JournalFailureError`](crate::JournalFailureError) while
  /// preserving stashed commands across restarts (`EventSourcedBehavior.onPersistFailure`,
  /// `EventSourcedBehaviorImpl.scala:145-146,253`).
  ///
  /// Rejected writes raise [`EventRejectedError`](crate::EventRejectedError) and are not caught by
  /// this strategy.
  #[must_use]
  pub fn with_on_persist_failure(mut self, strategy: BackoffSupervisorStrategy) -> Self {
    self.on_persist_failure = Some(strategy);
    self
  }

  /// Configures the signal handler receiving actor signals (including during recovery) and
  /// [`EventSourcedSignal`](crate::signal::EventSourcedSignal) lifecycle notifications
  /// (`EventSourcedBehavior.receiveSignal`, `BehaviorSetup.scala:170-187`).
  ///
  /// Return `Ok(true)` if the signal was handled, `Ok(false)` to leave it unhandled (falling back
  /// to default logging for persistence signals or death pact for unhandled `Terminated`), or
  /// `Err(err)` to fail.
  #[must_use]
  pub fn with_signal_handler(
    mut self,
    handler: impl Fn(&S, &EffectorSignal) -> Result<bool, ActorError> + Send + Sync + 'static,
  ) -> Self {
    self.signal_handler = DropOneByOne(Some(Arc::new(move |state, signal, _| handler(state, signal))));
    self
  }

  /// Sets the source of event timestamps, in milliseconds since the Unix epoch.
  ///
  /// Without a configured clock, events are stored with timestamp `0`. The snapshot store stamps
  /// snapshots with its own wall clock (`SnapshotStore.scala:65-70`).
  #[must_use]
  pub fn with_clock(mut self, clock: impl Fn() -> u64 + Send + Sync + 'static) -> Self {
    self.clock = UserValue::new(Arc::new(clock));
    self
  }
}
