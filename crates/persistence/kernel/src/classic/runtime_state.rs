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
  collections::VecDeque,
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  sync::atomic::{AtomicI32, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_path::ActorPath,
    actor_ref::ActorRef,
    dead_letter::DeadLetter,
    error::{IllegalStateException, StashOverflowException},
    scheduler::Cancellable,
    supervision::ActorError,
    ActorContext,
  },
  message::Message,
  sync::Arc,
};
use fraktor_actor_port::execution_host;
use fraktor_persistence_domain::{
  effector::{CommandDecision, EventsourcedMode},
  event_sourcing::SnapshotSelectionCriteria,
};
use fraktor_persistence_port::snapshot::SnapshotSelection;

use super::{
  pending_handler_invocation::{PendingHandlerInvocation, PersistCallback},
  AtLeastOnceDeliveryConfig, InternalStashOverflowStrategy, PersistentActorBehavior, UnconfirmedWarning,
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

#[derive(Clone)]
pub(super) struct InternalUnstashed(pub(super) Message);

pub(super) struct IntegratedDelivery {
  pub(super) config: AtLeastOnceDeliveryConfig,
  pub(super) state: AtLeastOnceDelivery<ActorPath, Message>,
  pub(super) timer: Option<Arc<dyn Cancellable>>,
}

pub(super) struct RuntimeState<B: PersistentActorBehavior> {
  pub(super) persistence_id: String,
  pub(super) instance_id: i32,
  pub(super) writer_uuid: String,
  pub(super) journal: Option<ActorRef>,
  pub(super) snapshot_store: Option<ActorRef>,
  pub(super) recovery_permitter: Option<ActorRef>,
  pub(super) recovery_event_timeout: Duration,
  pub(super) snapshot_is_optional: bool,
  pub(super) mode: EventsourcedMode,
  pub(super) sequence_nr: u64,
  pub(super) last_sequence_nr: u64,
  pub(super) write_in_progress: bool,
  pub(super) event_batch: Vec<PersistentEnvelope>,
  pub(super) journal_batch: VecDeque<PersistentEnvelope>,
  pub(super) pending_invocations: VecDeque<PendingHandlerInvocation<B>>,
  pub(super) pending_stashing_persist_invocations: u64,
  pub(super) internal_stash: VecDeque<(Message, ActorRef)>,
  pub(super) internal_unstash_in_flight: bool,
  pub(super) internal_stash_capacity: Option<usize>,
  pub(super) internal_stash_overflow_strategy: InternalStashOverflowStrategy,
  pub(super) recovery_timer: Option<Arc<dyn Cancellable>>,
  pub(super) event_seen_in_interval: bool,
  pub(super) holding_recovery_permit: bool,
  pub(super) delivery: Option<IntegratedDelivery>,
}

impl<B: PersistentActorBehavior> RuntimeState<B> {
  pub(super) fn new(behavior: &B) -> Self {
    let instance_id = INSTANCE_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let writer_uuid = format!("fraktor-writer-{instance_id}");
    let delivery = behavior.at_least_once_delivery_config().map(|config| IntegratedDelivery {
      state: AtLeastOnceDelivery::new(config.max_unconfirmed_messages, config.redelivery_policy()),
      config,
      timer: None,
    });
    Self {
      persistence_id: behavior.persistence_id().to_string(),
      instance_id,
      writer_uuid,
      journal: None,
      snapshot_store: None,
      recovery_permitter: None,
      recovery_event_timeout: Duration::from_secs(30),
      snapshot_is_optional: false,
      mode: EventsourcedMode::WaitingRecoveryPermit,
      sequence_nr: 0,
      last_sequence_nr: 0,
      write_in_progress: false,
      event_batch: Vec::new(),
      journal_batch: VecDeque::new(),
      pending_invocations: VecDeque::new(),
      pending_stashing_persist_invocations: 0,
      internal_stash: VecDeque::new(),
      internal_unstash_in_flight: false,
      internal_stash_capacity: behavior.internal_stash_capacity(),
      internal_stash_overflow_strategy: behavior.internal_stash_overflow_strategy(),
      recovery_timer: None,
      event_seen_in_interval: false,
      holding_recovery_permit: false,
      delivery,
    }
  }

  pub(super) fn reset_for_restart(&mut self, behavior: &B) {
    self.cancel_all_timers();
    let instance_id = INSTANCE_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    self.instance_id = instance_id;
    self.writer_uuid = format!("fraktor-writer-{instance_id}");
    self.mode = EventsourcedMode::WaitingRecoveryPermit;
    self.sequence_nr = 0;
    self.last_sequence_nr = 0;
    self.write_in_progress = false;
    self.event_batch.clear();
    self.journal_batch.clear();
    self.pending_invocations.clear();
    self.pending_stashing_persist_invocations = 0;
    self.internal_unstash_in_flight = false;
    self.event_seen_in_interval = false;
    self.holding_recovery_permit = false;
    self.delivery = behavior.at_least_once_delivery_config().map(|config| IntegratedDelivery {
      state: AtLeastOnceDelivery::new(config.max_unconfirmed_messages, config.redelivery_policy()),
      config,
      timer: None,
    });
  }

  pub(super) fn now_wall_clock_millis() -> u64 {
    u64::try_from(execution_host().wall_clock_millis().unwrap_or(0)).unwrap_or(0)
  }

  pub(super) fn next_sequence_nr(&mut self) -> Result<u64, ActorError> {
    let Some(next) = self.sequence_nr.checked_add(1) else {
      return Err(IllegalStateException::new("sequence number overflow".to_string()).into());
    };
    self.sequence_nr = next;
    Ok(next)
  }

  pub(super) fn update_last_sequence_nr(&mut self, seq_nr: u64) {
    if seq_nr > self.last_sequence_nr {
      self.last_sequence_nr = seq_nr;
    }
  }

  pub(super) fn enqueue_persist(
    &mut self,
    sender: Option<ActorRef>,
    event: Message,
    stashing: bool,
    handler: PersistCallback<B>,
  ) -> Result<(), ActorError> {
    if self.mode.recovery_running() {
      return Err(
        IllegalStateException::new(
          "Cannot persist during replay. Events can be persisted when receiving RecoveryCompleted or later."
            .to_string(),
        )
        .into(),
      );
    }
    let seq_nr = self.next_sequence_nr()?;
    if stashing {
      self.pending_stashing_persist_invocations = self.pending_stashing_persist_invocations.saturating_add(1);
      self.pending_invocations.push_back(PendingHandlerInvocation::Stashing { handler });
    } else {
      self.pending_invocations.push_back(PendingHandlerInvocation::Async { handler });
    }
    let repr = Arc::new(PersistentRepr {
      persistence_id: self.persistence_id.clone(),
      sequence_nr: seq_nr,
      writer_uuid: self.writer_uuid.clone(),
      timestamp_millis: Self::now_wall_clock_millis(),
      manifest: String::new(),
      tags: Vec::new(),
      deleted: false,
      payload: event,
      sender,
    });
    let atomic = AtomicWrite::new(vec![repr])
      .map_err(|err| IllegalStateException::new(format!("failed to create AtomicWrite: {err}")))?;
    self.event_batch.push(PersistentEnvelope::Atomic(atomic));
    Ok(())
  }

  pub(super) fn enqueue_persist_all(
    &mut self,
    sender: Option<ActorRef>,
    events: Vec<Message>,
    stashing: bool,
    handlers: Vec<PersistCallback<B>>,
  ) -> Result<(), ActorError> {
    if self.mode.recovery_running() {
      return Err(
        IllegalStateException::new(
          "Cannot persist during replay. Events can be persisted when receiving RecoveryCompleted or later."
            .to_string(),
        )
        .into(),
      );
    }
    if events.is_empty() {
      return Ok(());
    }
    let timestamp_millis = Self::now_wall_clock_millis();
    let mut reprs = Vec::with_capacity(events.len());
    for (event, handler) in events.into_iter().zip(handlers) {
      let seq_nr = self.next_sequence_nr()?;
      if stashing {
        self.pending_stashing_persist_invocations = self.pending_stashing_persist_invocations.saturating_add(1);
        self.pending_invocations.push_back(PendingHandlerInvocation::Stashing { handler });
      } else {
        self.pending_invocations.push_back(PendingHandlerInvocation::Async { handler });
      }
      reprs.push(Arc::new(PersistentRepr {
        persistence_id: self.persistence_id.clone(),
        sequence_nr: seq_nr,
        writer_uuid: self.writer_uuid.clone(),
        timestamp_millis,
        manifest: String::new(),
        tags: Vec::new(),
        deleted: false,
        payload: event,
        sender: sender.clone(),
      }));
    }
    let atomic = AtomicWrite::new(reprs)
      .map_err(|err| IllegalStateException::new(format!("failed to create AtomicWrite: {err}")))?;
    self.event_batch.push(PersistentEnvelope::Atomic(atomic));
    Ok(())
  }

  pub(super) fn enqueue_defer(
    &mut self,
    sender: Option<ActorRef>,
    event: Message,
    stashing: bool,
    handler: PersistCallback<B>,
  ) -> Result<Option<(PersistCallback<B>, Message)>, ActorError> {
    if self.mode.recovery_running() {
      return Err(
        IllegalStateException::new(
          "Cannot defer during replay. Events can be deferred when receiving RecoveryCompleted or later.".to_string(),
        )
        .into(),
      );
    }
    if self.pending_invocations.is_empty() {
      return Ok(Some((handler, event)));
    }
    if stashing {
      self.pending_stashing_persist_invocations = self.pending_stashing_persist_invocations.saturating_add(1);
      self.pending_invocations.push_back(PendingHandlerInvocation::Stashing { handler });
    } else {
      self.pending_invocations.push_back(PendingHandlerInvocation::Async { handler });
    }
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
            persistence_id: self.persistence_id.clone(),
            to_sequence_nr,
            persistent_actor: context.self_ref(),
          },
          context.self_ref(),
        );
      }
    } else {
      let self_ref = context.self_ref();
      let cause = IllegalStateException::new(format!(
        "toSequenceNr [{to_sequence_nr}] must be less than or equal to lastSequenceNr [{}]",
        self.last_sequence_nr
      ))
      .into();
      self_ref.tell(DeleteMessagesFailure { cause, to_sequence_nr }, self_ref.no_sender());
    }
  }

  pub(super) fn save_snapshot(&self, context: &ActorContext<'_>, snapshot: Message) {
    if let Some(store) = &self.snapshot_store {
      let metadata = SnapshotMetadata {
        persistence_id: self.persistence_id.clone(),
        sequence_nr: self.last_sequence_nr,
        timestamp_millis: Self::now_wall_clock_millis(),
      };
      store.tell(SaveSnapshot { metadata, snapshot }, context.self_ref());
    }
  }

  pub(super) fn delete_snapshot(&self, context: &ActorContext<'_>, sequence_nr: u64) {
    if let Some(store) = &self.snapshot_store {
      let metadata = SnapshotMetadata { persistence_id: self.persistence_id.clone(), sequence_nr, timestamp_millis: 0 };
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
      store
        .tell(DeleteSnapshots { persistence_id: self.persistence_id.clone(), criteria: selection }, context.self_ref());
    }
  }

  pub(super) fn stash_internally(&mut self, context: &ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let cap = self.internal_stash_capacity.map(|c| c as u64);
    match EventsourcedMode::internal_stash_decision(self.internal_stash.len() as u64, cap) {
      | CommandDecision::Stash => {
        self.internal_stash.push_back((message, context.sender()));
        Ok(())
      },
      | CommandDecision::Overflow | CommandDecision::Handle | CommandDecision::Discard => {
        match &self.internal_stash_overflow_strategy {
          | InternalStashOverflowStrategy::DiscardToDeadLetter => {
            let sender = context.sender();
            let dl = DeadLetter::from_message(message, sender.clone(), context.self_ref());
            context.dead_letters().tell(dl, sender);
            Ok(())
          },
          | InternalStashOverflowStrategy::ReplyTo(response) => {
            context.sender().tell(response.clone(), context.self_ref());
            Ok(())
          },
          | InternalStashOverflowStrategy::ThrowOverflowException => {
            Err(StashOverflowException::new(self.internal_stash_capacity.unwrap_or(0)).into())
          },
        }
      },
    }
  }

  pub(super) fn unstash_one_internal(&mut self, context: &ActorContext<'_>) {
    if self.internal_unstash_in_flight {
      return;
    }
    if let Some((msg, sender)) = self.internal_stash.pop_front() {
      self.internal_unstash_in_flight = true;
      context.self_ref().tell(InternalUnstashed(msg), sender);
    }
  }

  pub(super) fn unstash_all_internal_to_mailbox(&mut self, context: &ActorContext<'_>) {
    self.internal_unstash_in_flight = false;
    let self_ref = context.self_ref();
    while let Some((msg, sender)) = self.internal_stash.pop_front() {
      self_ref.tell(msg, sender);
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
    let interval = delivery.config.redeliver_interval;
    if interval.is_zero() {
      return;
    }
    let self_ref = context.self_ref();
    let no_sender = self_ref.no_sender();
    if let Ok(handle) = context.scheduler().schedule_with_fixed_delay_message(
      interval,
      interval,
      self_ref,
      Message::new(RedeliveryTickMessage),
      no_sender,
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

  pub(super) fn complete_delivery_recovery(&mut self, context: &ActorContext<'_>) {
    let now = Self::now_nanos(context);
    let Some(delivery) = &mut self.delivery else {
      return;
    };
    let tick = delivery.state.complete_recovery(now);
    let has_unconfirmed = delivery.state.number_of_unconfirmed() > 0;
    for item in tick.redeliveries {
      context.actor_selection(&item.destination).tell(item.message, context.self_ref());
    }
    if !tick.warnings.is_empty() {
      let self_ref = context.self_ref();
      self_ref.tell(UnconfirmedWarning { unconfirmed_deliveries: tick.warnings }, self_ref.no_sender());
    }
    if has_unconfirmed {
      self.start_redeliver_task(context);
    }
  }

  pub(super) fn redeliver_overdue(&mut self, context: &ActorContext<'_>) {
    let now = Self::now_nanos(context);
    let Some(delivery) = &mut self.delivery else {
      return;
    };
    let tick = delivery.state.on_redeliver_tick(now);
    for item in tick.redeliveries {
      context.actor_selection(&item.destination).tell(item.message, context.self_ref());
    }
    if !tick.warnings.is_empty() {
      let self_ref = context.self_ref();
      self_ref.tell(UnconfirmedWarning { unconfirmed_deliveries: tick.warnings }, self_ref.no_sender());
    }
  }

  pub(super) fn number_of_unconfirmed(&self) -> u64 {
    self.delivery.as_ref().map_or(0, |d| d.state.number_of_unconfirmed())
  }

  pub(super) fn get_delivery_snapshot(&self) -> Option<DeliverySnapshot<ActorPath, Message>> {
    self.delivery.as_ref().map(|d| d.state.get_delivery_snapshot())
  }

  pub(super) fn set_delivery_snapshot(
    &mut self,
    context: &ActorContext<'_>,
    snapshot: DeliverySnapshot<ActorPath, Message>,
  ) {
    let has_unconfirmed = if let Some(delivery) = &mut self.delivery {
      delivery.state.set_delivery_snapshot(snapshot);
      delivery.state.number_of_unconfirmed() > 0
    } else {
      false
    };
    if has_unconfirmed && !self.mode.recovery_running() {
      self.redeliver_overdue(context);
      self.start_redeliver_task(context);
    }
  }
}
