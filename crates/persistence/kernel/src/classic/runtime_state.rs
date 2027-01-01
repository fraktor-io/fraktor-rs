// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal runtime state shared between [`EventsourcedActor`](super::EventsourcedActor),
//! [`CommandContext`](super::CommandContext), and [`RecoveryContext`](super::RecoveryContext).

use alloc::{
  boxed::Box,
  collections::VecDeque,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  mem,
  sync::atomic::{AtomicI32, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    actor_selection::ActorSelection,
    dead_letter::{DeadLetter, DeadLetterSuppression},
    dispatch_settings::CapacityLimit,
    error::{StashError, StashOverflowError},
    receive_timeout::NotInfluenceReceiveTimeout,
    scheduler::Cancellable,
    supervision::ActorError,
    ActorContext,
  },
  drop_one_by_one::DropOneByOne,
  message::Message,
  sync::Arc,
};
use fraktor_actor_port::execution_host;
use fraktor_persistence_domain::{
  at_least_once_delivery::is_wildcard_selection,
  effector::{CommandDecision, EventsourcedMode},
  event_sourcing::{PersistRefusal, Recovery, SnapshotSelectionCriteria},
};
use fraktor_persistence_port::snapshot::SnapshotSelection;

use super::{
  pending_handler_invocation::{PendingHandlerInvocation, PersistAllCallback, PersistCallback},
  AtLeastOnceDeliveryConfig, CommandContext, EventsourcedError, InternalStashOverflowStrategy, PersistentActorBehavior,
  UnconfirmedWarning,
};
use crate::{
  adapter::PersistentRepr,
  delivery::{AtLeastOnceDelivery, DeliveryError, DeliverySnapshot},
  journal::protocol::{
    AtomicWrite, DeleteMessagesFailure, DeleteMessagesTo, NonPersistentRepr, PersistentEnvelope, WriteMessages,
  },
  permitter::ReturnRecoveryPermit,
  snapshot::protocol::{delete_many::DeleteSnapshots, DeleteSnapshot, SaveSnapshot, SnapshotMetadata},
};

static INSTANCE_ID_COUNTER: AtomicI32 = AtomicI32::new(1);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RecoveryTick {
  pub(super) snapshot: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct RedeliveryTickMessage;

// `AtLeastOnceDelivery.scala:87`.
impl NotInfluenceReceiveTimeout for RedeliveryTickMessage {}
impl DeadLetterSuppression for RedeliveryTickMessage {}

pub(super) struct IntegratedDelivery {
  pub(super) config: AtLeastOnceDeliveryConfig,
  pub(super) state: AtLeastOnceDelivery<ActorPath, Message>,
  pub(super) timer: Option<Arc<dyn Cancellable>>,
}

pub(super) struct RuntimeState<B: PersistentActorBehavior> {
  pub(super) persistence_id: Arc<str>,
  pub(super) instance_id: i32,
  pub(super) writer_uuid: Arc<str>,
  pub(super) journal: Option<ActorRef>,
  pub(super) snapshot_store: Option<ActorRef>,
  pub(super) recovery_permitter: Option<ActorRef>,
  pub(super) recovery_event_timeout: Duration,
  pub(super) snapshot_is_optional: bool,
  /// What the behavior asked for when this incarnation requested its permit (`Eventsourced.scala:274-277`).
  pub(super) recovery: Recovery,
  pub(super) mode: EventsourcedMode,
  pub(super) sequence_nr: u64,
  pub(super) last_sequence_nr: u64,
  pub(super) write_in_progress: bool,
  pub(super) event_batch: DropOneByOne<Vec<PersistentEnvelope>>,
  pub(super) journal_batch: DropOneByOne<VecDeque<PersistentEnvelope>>,
  pub(super) pending_invocations: DropOneByOne<VecDeque<PendingHandlerInvocation<B>>>,
  pub(super) pending_stashing_persist_invocations: u64,
  pub(super) internal_stash: DropOneByOne<VecDeque<(Message, ActorRef)>>,
  /// Whether the message being handled is a journal response (`Eventsourced.scala:582-588`).
  pub(super) handling_journal_response: bool,
  pub(super) internal_stash_capacity: CapacityLimit,
  /// `None` fails the actor. The drop of the response may panic, as that of the behavior may.
  pub(super) internal_stash_overflow_strategy: DropOneByOne<Option<InternalStashOverflowStrategy>>,
  pub(super) recovery_timer: Option<Arc<dyn Cancellable>>,
  pub(super) event_seen_in_interval: bool,
  pub(super) holding_recovery_permit: bool,
  pub(super) delivery: Option<IntegratedDelivery>,
}

impl<B: PersistentActorBehavior> RuntimeState<B> {
  pub(super) fn new(behavior: &B) -> Self {
    let instance_id = INSTANCE_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    Self {
      persistence_id: Arc::from(behavior.persistence_id()),
      instance_id,
      writer_uuid: Arc::from(random_uuid()),
      journal: None,
      snapshot_store: None,
      recovery_permitter: None,
      recovery_event_timeout: Duration::from_secs(30),
      snapshot_is_optional: false,
      recovery: Recovery::Default,
      mode: EventsourcedMode::WaitingRecoveryPermit,
      sequence_nr: 0,
      last_sequence_nr: 0,
      write_in_progress: false,
      event_batch: DropOneByOne::default(),
      journal_batch: DropOneByOne::default(),
      pending_invocations: DropOneByOne::default(),
      pending_stashing_persist_invocations: 0,
      internal_stash: DropOneByOne::default(),
      handling_journal_response: false,
      internal_stash_capacity: CapacityLimit::Unlimited,
      internal_stash_overflow_strategy: DropOneByOne(None),
      recovery_timer: None,
      event_seen_in_interval: false,
      holding_recovery_permit: false,
      delivery: None,
    }
  }

  /// Enables at-least-once delivery with `config`, or leaves it disabled without one.
  pub(super) fn configure_delivery(&mut self, config: Option<AtLeastOnceDeliveryConfig>) {
    self.delivery = config.map(|config| IntegratedDelivery {
      state: AtLeastOnceDelivery::new(config.max_unconfirmed_messages, config.redelivery_policy()),
      config,
      timer: None,
    });
  }

  pub(super) fn now_wall_clock_millis() -> u64 {
    u64::try_from(execution_host().wall_clock_millis().unwrap_or(0)).unwrap_or(0)
  }

  /// Returns the number of the last one of `count` events, if the actor may persist them now.
  fn last_number_of(&self, count: usize) -> Result<u64, ActorError> {
    self.mode.last_sequence_nr_of(self.sequence_nr, count).map_err(|refusal| match refusal {
      | PersistRefusal::DuringReplay => EventsourcedError::PersistDuringReplay.into(),
      | PersistRefusal::SequenceNrOverflow => EventsourcedError::SequenceNrOverflow.into(),
    })
  }

  pub(super) fn update_last_sequence_nr(&mut self, seq_nr: u64) {
    if seq_nr > self.last_sequence_nr {
      self.last_sequence_nr = seq_nr;
    }
  }

  fn push_invocation(&mut self, stashing: bool, handler: PersistCallback<B>) {
    if stashing {
      self.pending_stashing_persist_invocations = self.pending_stashing_persist_invocations.saturating_add(1);
    }
    self.pending_invocations.push_back(PendingHandlerInvocation::new_once(stashing, handler));
  }

  fn push_shared_invocation(&mut self, stashing: bool, count: usize, handler: PersistAllCallback<B>) {
    if stashing {
      self.pending_stashing_persist_invocations =
        self.pending_stashing_persist_invocations.saturating_add(u64::try_from(count).unwrap_or(u64::MAX));
    }
    self.pending_invocations.push_back(PendingHandlerInvocation::new_shared(stashing, count, handler));
  }

  /// Completes one event, including rejected events that skipped the handler. The panic of a dropped
  /// handler stays inside, so that the hook for the failed or rejected event still runs.
  pub(super) fn complete_front_invocation(&mut self) -> bool {
    let Some(front) = self.pending_invocations.front_mut() else {
      return false;
    };
    let stashing = front.is_stashing();
    if front.complete_one() {
      drop(DropOneByOne(self.pending_invocations.pop_front()));
    }
    stashing
  }

  pub(super) fn clear_pending_invocations(&mut self) {
    self.pending_invocations.clear();
    self.pending_stashing_persist_invocations = 0;
  }

  pub(super) fn enqueue_persist(
    &mut self,
    sender: Option<ActorRef>,
    event: Message,
    stashing: bool,
    handler: PersistCallback<B>,
  ) -> Result<(), ActorError> {
    let seq_nr = match self.last_number_of(1) {
      | Ok(seq_nr) => seq_nr,
      | Err(cause) => return Err(refuse([event], handler, cause)),
    };
    self.sequence_nr = seq_nr;
    self.push_invocation(stashing, handler);
    let repr = Arc::new(PersistentRepr {
      persistence_id: Arc::clone(&self.persistence_id),
      sequence_nr: seq_nr,
      writer_uuid: Arc::clone(&self.writer_uuid),
      timestamp_millis: Self::now_wall_clock_millis(),
      manifest: Arc::default(),
      tags: Vec::new(),
      deleted: false,
      payload: event,
      sender,
    });
    let atomic = AtomicWrite::new(vec![repr])?;
    self.event_batch.push(PersistentEnvelope::Atomic(atomic));
    Ok(())
  }

  pub(super) fn enqueue_persist_all<F>(
    &mut self,
    sender: Option<ActorRef>,
    events: Vec<Message>,
    stashing: bool,
    handler: F,
  ) -> Result<(), ActorError>
  where
    F: FnMut(&mut B, &mut CommandContext<'_, '_, B>, Message) -> Result<(), ActorError> + Send + 'static,
  {
    let count = events.len();
    let final_seq_nr = match self.last_number_of(count) {
      | Ok(final_seq_nr) => final_seq_nr,
      | Err(cause) => return Err(refuse(events, handler, cause)),
    };
    if events.is_empty() {
      drop(handler);
      return Ok(());
    }
    let timestamp_millis = Self::now_wall_clock_millis();
    let mut reprs = Vec::with_capacity(count);
    for (seq_nr, event) in (self.sequence_nr + 1..=final_seq_nr).zip(events) {
      reprs.push(Arc::new(PersistentRepr {
        persistence_id: Arc::clone(&self.persistence_id),
        sequence_nr: seq_nr,
        writer_uuid: Arc::clone(&self.writer_uuid),
        timestamp_millis,
        manifest: Arc::default(),
        tags: Vec::new(),
        deleted: false,
        payload: event,
        sender: sender.clone(),
      }));
    }
    let atomic = AtomicWrite::new(reprs)?;
    self.sequence_nr = final_seq_nr;
    self.push_shared_invocation(stashing, count, Box::new(handler));
    self.event_batch.push(PersistentEnvelope::Atomic(atomic));
    Ok(())
  }

  /// Queues `handler` behind the pending invocations, or gives it back with `event` when there is
  /// none, for the caller to run it at once (`Eventsourced.scala:494-521`).
  pub(super) fn enqueue_defer(
    &mut self,
    sender: Option<ActorRef>,
    event: Message,
    stashing: bool,
    handler: PersistCallback<B>,
  ) -> Result<Option<(PersistCallback<B>, Message)>, ActorError> {
    if !self.mode.can_persist() {
      return Err(refuse([event], handler, EventsourcedError::DeferDuringReplay.into()));
    }
    if self.pending_invocations.is_empty() {
      return Ok(Some((handler, event)));
    }
    self.push_invocation(stashing, handler);
    self.event_batch.push(PersistentEnvelope::NonPersistent(NonPersistentRepr { payload: event, sender }));
    Ok(None)
  }

  pub(super) fn flush_batch(&mut self, context: &ActorContext<'_>) {
    if !self.event_batch.is_empty() {
      for envelope in self.event_batch.drain(..) {
        self.journal_batch.push_back(envelope);
      }
    }
    self.flush_journal_batch(context);
  }

  pub(super) fn flush_journal_batch(&mut self, context: &ActorContext<'_>) {
    if !self.write_in_progress && !self.journal_batch.is_empty() {
      if let Some(journal) = &self.journal {
        let messages: Vec<PersistentEnvelope> = self.journal_batch.drain(..).collect();
        let req = WriteMessages::new(messages, context.self_ref(), self.instance_id);
        journal.tell(req, context.self_ref());
        self.write_in_progress = true;
      }
    }
  }

  pub(super) fn delete_messages(&self, context: &ActorContext<'_>, to_sequence_nr: u64) {
    if EventsourcedMode::delete_messages_allowed(to_sequence_nr, self.last_sequence_nr) {
      if let Some(journal) = &self.journal {
        journal.tell(
          DeleteMessagesTo {
            persistence_id: self.persistence_id.to_string(),
            to_sequence_nr,
            persistent_actor: context.self_ref(),
          },
          context.self_ref(),
        );
      }
    } else {
      let self_ref = context.self_ref();
      let cause =
        EventsourcedError::DeleteBeyondLastSequenceNr { to_sequence_nr, last_sequence_nr: self.last_sequence_nr }
          .into();
      self_ref.tell(DeleteMessagesFailure { cause, to_sequence_nr }, self_ref.no_sender());
    }
  }

  pub(super) fn save_snapshot(&self, context: &ActorContext<'_>, snapshot: Message) {
    if let Some(store) = &self.snapshot_store {
      let metadata = SnapshotMetadata {
        persistence_id: self.persistence_id.to_string(),
        sequence_nr: self.last_sequence_nr,
        timestamp_millis: Self::now_wall_clock_millis(),
      };
      store.tell(SaveSnapshot { metadata, snapshot }, context.self_ref());
    }
  }

  pub(super) fn delete_snapshot(&self, context: &ActorContext<'_>, sequence_nr: u64) {
    if let Some(store) = &self.snapshot_store {
      let metadata =
        SnapshotMetadata { persistence_id: self.persistence_id.to_string(), sequence_nr, timestamp_millis: 0 };
      store.tell(DeleteSnapshot { metadata }, context.self_ref());
    }
  }

  pub(super) fn delete_snapshots(&self, context: &ActorContext<'_>, criteria: SnapshotSelectionCriteria) {
    if let Some(store) = &self.snapshot_store {
      let selection = SnapshotSelection {
        min_sequence_nr: criteria.min_sequence_nr(),
        max_sequence_nr: criteria.max_sequence_nr(),
        min_timestamp_millis: criteria.min_timestamp(),
        max_timestamp_millis: criteria.max_timestamp(),
      };
      store.tell(
        DeleteSnapshots { persistence_id: self.persistence_id.to_string(), criteria: selection },
        context.self_ref(),
      );
    }
  }

  pub(super) fn stash_internally(&mut self, context: &ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let bound = self.internal_stash_capacity.bound();
    match EventsourcedMode::internal_stash_decision(self.internal_stash.len() as u64, bound.map(|c| c as u64)) {
      | CommandDecision::Stash => {
        self.internal_stash.push_back((message, context.sender()));
        Ok(())
      },
      | CommandDecision::Overflow | CommandDecision::Handle | CommandDecision::Discard => {
        match &self.internal_stash_overflow_strategy.0 {
          | Some(InternalStashOverflowStrategy::DiscardToDeadLetter) => {
            let sender = context.sender();
            let dl = DeadLetter::from_message(message, sender.clone(), context.self_ref());
            context.dead_letters().tell(dl, sender);
            Ok(())
          },
          | Some(InternalStashOverflowStrategy::ReplyTo(response)) => {
            context.sender().tell(response.clone(), context.self_ref());
            Ok(())
          },
          | Some(InternalStashOverflowStrategy::ThrowOverflowException) | None => {
            Err(StashError::from(StashOverflowError::new(bound.unwrap_or(0))).into())
          },
        }
      },
    }
  }

  /// Returns the oldest internally stashed message, or `all` of them, to the front of the mailbox
  /// (`Eventsourced.scala:237-238`).
  pub(super) fn unstash_internally(&mut self, context: &mut ActorContext<'_>, all: bool) {
    let count = if all { self.internal_stash.len() } else { self.internal_stash.len().min(1) };
    let messages = self.internal_stash.drain(..count).collect();
    context.enqueue_first(messages);
  }

  /// Puts the user stash in front of the internal stash (`Eventsourced.scala:590-595`).
  pub(super) fn unstash_user_stash(&mut self, context: &mut ActorContext<'_>) {
    for envelope in context.clear_stash().into_iter().rev() {
      self.internal_stash.push_front(envelope);
    }
  }

  pub(super) fn cancel_recovery_timer(&mut self) {
    if let Some(timer) = self.recovery_timer.take() {
      timer.cancel();
    }
  }

  pub(super) fn cancel_delivery_timer(&mut self) {
    if let Some(delivery) = &mut self.delivery {
      if let Some(timer) = delivery.timer.take() {
        timer.cancel();
      }
    }
  }

  pub(super) fn cancel_all_timers(&mut self) {
    self.cancel_recovery_timer();
    self.cancel_delivery_timer();
  }

  pub(super) fn return_recovery_permit(&mut self, context: &ActorContext<'_>) {
    if self.holding_recovery_permit {
      self.holding_recovery_permit = false;
      if let Some(permitter) = &self.recovery_permitter {
        permitter.tell(ReturnRecoveryPermit, context.self_ref());
      }
    }
  }

  pub(super) fn now_nanos(context: &ActorContext<'_>) -> u64 {
    context
      .system()
      .monotonic_clock()
      .map_or(0, |clock| u64::try_from(clock.monotonic().as_nanos()).unwrap_or(u64::MAX))
  }

  pub(super) fn start_redeliver_task(&mut self, context: &ActorContext<'_>) {
    let Some(delivery) = &mut self.delivery else {
      return;
    };
    if delivery.timer.is_some() {
      return;
    }
    // `AtLeastOnceDelivery.scala:251`: a tick comes twice in each redeliver interval.
    // The half of one nanosecond is zero, which no timer may have as its period.
    let interval = (delivery.config.redeliver_interval / 2).max(Duration::from_nanos(1));
    let self_ref = context.self_ref();
    if let Ok(handle) = context.scheduler().schedule_with_fixed_delay_message(
      interval,
      interval,
      self_ref.clone(),
      Message::new(RedeliveryTickMessage),
      self_ref,
      context.dispatcher(),
    ) {
      delivery.timer = Some(handle);
    }
  }

  pub(super) fn deliver(
    &mut self,
    context: &ActorContext<'_>,
    destination: ActorPath,
    build_message: impl FnOnce(u64) -> Message,
  ) -> Result<(), DeliveryError> {
    let now = Self::now_nanos(context);
    let Some(delivery) = &mut self.delivery else {
      return Err(DeliveryError::MaxUnconfirmedExceeded { max_unconfirmed: 0 });
    };
    let to_send = delivery.state.deliver(destination, build_message, now)?;
    if let Some(item) = to_send {
      context.actor_selection(&item.destination).tell(item.message, context.self_ref());
      self.start_redeliver_task(context);
    }
    Ok(())
  }

  /// Delivers to the path that `selection` stands for (`AtLeastOnceDelivery.scala:293-301`).
  pub(super) fn deliver_to_selection(
    &mut self,
    context: &ActorContext<'_>,
    selection: &ActorSelection,
    build_message: impl FnOnce(u64) -> Message,
  ) -> Result<(), DeliveryError> {
    if is_wildcard_selection(selection.path_string().as_bytes()) {
      return Err(DeliveryError::WildcardSelection);
    }
    let destination =
      ActorPath::from_string(&selection.to_serialization_format()).ok_or(DeliveryError::MalformedSelection)?;
    self.deliver(context, destination, build_message)
  }

  pub(super) fn confirm_delivery(&mut self, delivery_id: u64) -> bool {
    let Some(delivery) = &mut self.delivery else {
      return false;
    };
    let confirmed = delivery.state.confirm_delivery(delivery_id);
    if confirmed && delivery.state.number_of_unconfirmed() == 0 {
      if let Some(timer) = delivery.timer.take() {
        timer.cancel();
      }
    }
    confirmed
  }

  pub(super) fn complete_delivery_recovery(&mut self, context: &mut ActorContext<'_>) {
    let now = Self::now_nanos(context);
    let Some(delivery) = &mut self.delivery else {
      return;
    };
    let mut tick = delivery.state.complete_recovery(now);
    let has_unconfirmed = delivery.state.number_of_unconfirmed() > 0;
    for item in mem::take(&mut tick.redeliveries) {
      context.actor_selection(&item.destination).tell(item.message, context.self_ref());
    }
    if !tick.warnings.is_empty() {
      context.tell(&context.self_ref(), UnconfirmedWarning { unconfirmed_deliveries: mem::take(&mut tick.warnings) });
    }
    if has_unconfirmed {
      self.start_redeliver_task(context);
    }
  }

  pub(super) fn redeliver_overdue(&mut self, context: &mut ActorContext<'_>) {
    let now = Self::now_nanos(context);
    let Some(delivery) = &mut self.delivery else {
      return;
    };
    let mut tick = delivery.state.on_redeliver_tick(now);
    let sent_any = !tick.redeliveries.is_empty();
    for item in mem::take(&mut tick.redeliveries) {
      context.actor_selection(&item.destination).tell(item.message, context.self_ref());
    }
    if !tick.warnings.is_empty() {
      context.tell(&context.self_ref(), UnconfirmedWarning { unconfirmed_deliveries: mem::take(&mut tick.warnings) });
    }
    if sent_any {
      self.start_redeliver_task(context);
    }
  }

  pub(super) fn number_of_unconfirmed(&self) -> u64 {
    self.delivery.as_ref().map_or(0, |d| d.state.number_of_unconfirmed())
  }

  pub(super) fn get_delivery_snapshot(&self) -> Option<DeliverySnapshot<ActorPath, Message>> {
    self.delivery.as_ref().map(|d| d.state.get_delivery_snapshot())
  }

  /// Replaces the delivery state only: the next tick delivers (`AtLeastOnceDelivery.scala:371-377`).
  pub(super) fn set_delivery_snapshot(&mut self, snapshot: DeliverySnapshot<ActorPath, Message>) {
    if let Some(delivery) = &mut self.delivery {
      delivery.state.set_delivery_snapshot(snapshot);
    }
  }
}

/// Lets go of what the actor may not persist now, one value at a time, and returns the `cause`.
fn refuse<H>(events: impl IntoIterator<Item = Message>, handler: H, cause: ActorError) -> ActorError {
  events.into_iter().for_each(|event| drop(DropOneByOne(Some(event))));
  drop(DropOneByOne(Some(handler)));
  cause
}

/// Draws a version 4 UUID, as `UUID.randomUUID` does (`Eventsourced.scala:92`).
fn random_uuid() -> String {
  let host = execution_host();
  let high = (host.random_u64() & !0xF000) | 0x4000;
  let low = (host.random_u64() & !(0b11 << 62)) | (0b10 << 62);
  format!(
    "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
    high >> 32,
    (high >> 16) & 0xFFFF,
    high & 0xFFFF,
    low >> 48,
    low & 0xFFFF_FFFF_FFFF
  )
}
