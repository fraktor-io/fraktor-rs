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

//! Real `fraktor-actor` host for Classic `PersistentActor` (`Eventsourced.scala`).

use alloc::{format, string::ToString, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::{
  actor::{
    error::{IllegalArgumentException, IllegalStateException},
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  message::Message,
};
use fraktor_persistence_domain::effector::EventsourcedMode;
use fraktor_persistence_port::snapshot::SnapshotSelection;

use super::{
  pending_handler_invocation::{PendingHandlerInvocation, PersistCallback},
  runtime_state::{InternalUnstashed, RecoveryTick, RedeliveryTickMessage, RuntimeState},
  CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use crate::{
  extension::Persistence,
  journal::protocol::{ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse, WriteResponse},
  permitter::{RecoveryPermitGranted, RequestRecoveryPermit},
  snapshot::protocol::{LoadSnapshot, LoadSnapshotFailed, LoadSnapshotResult, SelectedSnapshot},
};

/// Hosts a [`PersistentActorBehavior`] as a real [`Actor`] wired to `/system/recoveryPermitter`,
/// shared journal and snapshot store actors, dual stashes, and optional integrated
/// `AtLeastOnceDelivery` (`Eventsourced.scala:55-61,251-314,440-571,704-994`).
pub struct EventsourcedActor<B: PersistentActorBehavior> {
  behavior: B,
  runtime: RuntimeState<B>,
}

impl<B: PersistentActorBehavior> EventsourcedActor<B> {
  /// Builds [`Props`] hosting `behavior` as a classic persistent actor.
  #[must_use]
  pub fn props(factory: impl Fn() -> B + Send + Sync + 'static) -> Props {
    Props::new(move || {
      let behavior = factory();
      let runtime = RuntimeState::new(&behavior);
      Self { behavior, runtime }
    })
  }

  fn initialize_plugins(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.runtime.persistence_id.trim().is_empty() {
      return Err(
        IllegalArgumentException::new(format!(
          "persistenceId cannot be empty for PersistentActor [{}]",
          context.self_ref()
        ))
        .into(),
      );
    }
    let system = context.system();
    let persistence = Persistence::get(&system).map_err(|err| IllegalStateException::new(err.to_string()))?;
    let journal_id = self.behavior.journal_plugin_id();
    let snapshot_id = self.behavior.snapshot_plugin_id();
    let journal = persistence.journal_for(journal_id).map_err(|err| IllegalStateException::new(err.to_string()))?;
    let snapshot_store =
      persistence.snapshot_store_for(snapshot_id).map_err(|err| IllegalStateException::new(err.to_string()))?;
    let journal_settings =
      persistence.journal_settings_for(journal_id).map_err(|err| IllegalStateException::new(err.to_string()))?;
    let snapshot_settings = persistence
      .snapshot_store_settings_for(snapshot_id)
      .map_err(|err| IllegalStateException::new(err.to_string()))?;
    self.runtime.journal = Some(journal);
    self.runtime.snapshot_store = Some(snapshot_store);
    self.runtime.recovery_permitter = Some(persistence.recovery_permitter());
    self.runtime.recovery_event_timeout = journal_settings.recovery_event_timeout();
    self.runtime.snapshot_is_optional = snapshot_settings.snapshot_is_optional();
    self.request_recovery_permit(context);
    Ok(())
  }

  fn request_recovery_permit(&mut self, context: &ActorContext<'_>) {
    self.runtime.mode = EventsourcedMode::WaitingRecoveryPermit;
    if let Some(permitter) = &self.runtime.recovery_permitter {
      permitter.tell(RequestRecoveryPermit, context.self_ref());
    }
  }

  fn start_recovery(&mut self, context: &ActorContext<'_>) {
    let recovery = self.behavior.recovery();
    self.runtime.mode = EventsourcedMode::RecoveryStarted;
    self.runtime.holding_recovery_permit = true;
    self.schedule_recovery_tick(context, true);
    let criteria = recovery.snapshot_criteria();
    let selection = SnapshotSelection {
      min_sequence_nr: criteria.min_sequence_nr(),
      max_sequence_nr: criteria.max_sequence_nr(),
      min_timestamp_millis: criteria.min_timestamp(),
      max_timestamp_millis: criteria.max_timestamp(),
    };
    if let Some(store) = &self.runtime.snapshot_store {
      store.tell(
        LoadSnapshot {
          persistence_id: self.runtime.persistence_id.clone(),
          criteria: selection,
          to_sequence_nr: recovery.to_sequence_nr(),
        },
        context.self_ref(),
      );
    }
  }

  fn schedule_recovery_tick(&mut self, context: &ActorContext<'_>, snapshot: bool) {
    self.runtime.cancel_recovery_timer();
    let timeout = self.runtime.recovery_event_timeout;
    if timeout.is_zero() {
      return;
    }
    let self_ref = context.self_ref();
    let no_sender = self_ref.no_sender();
    let tick = Message::new(RecoveryTick { snapshot });
    let result = if snapshot {
      context.scheduler().schedule_once_message(timeout, self_ref, tick, no_sender, context.dispatcher())
    } else {
      context.scheduler().schedule_with_fixed_delay_message(
        timeout,
        timeout,
        self_ref,
        tick,
        no_sender,
        context.dispatcher(),
      )
    };
    if let Ok(handle) = result {
      self.runtime.recovery_timer = Some(handle);
    }
  }

  fn handle_load_snapshot_result(
    &mut self,
    context: &mut ActorContext<'_>,
    snapshot: Option<SelectedSnapshot>,
    to_sequence_nr: u64,
  ) -> Result<(), ActorError> {
    self.runtime.cancel_recovery_timer();
    if let Some(selected) = snapshot {
      self.runtime.update_last_sequence_nr(selected.metadata.sequence_nr);
      self.runtime.sequence_nr = self.runtime.last_sequence_nr;
      let res = {
        let mut rctx = RecoveryContext::new(context, &mut self.runtime);
        self.behavior.receive_recover(&mut rctx, RecoveryEvent::SnapshotOffer(selected))
      };
      if let Err(err) = res {
        self.fail_recovery(context, &err, None);
        return Ok(());
      }
    }
    let recovery = self.behavior.recovery();
    let from_sequence_nr = self.runtime.last_sequence_nr.saturating_add(1);
    self.runtime.mode = EventsourcedMode::Recovering;
    self.runtime.event_seen_in_interval = false;
    self.schedule_recovery_tick(context, false);
    if let Some(journal) = &self.runtime.journal {
      let self_ref = context.self_ref();
      journal.tell(ReplayControl::WithBatching { actor_instance_id: self.runtime.instance_id }, self_ref.clone());
      journal.tell(
        ReplayMessages {
          from_sequence_nr,
          to_sequence_nr,
          max: recovery.replay_max(),
          persistence_id: self.runtime.persistence_id.clone(),
          persistent_actor: self_ref.clone(),
        },
        self_ref,
      );
    }
    Ok(())
  }

  fn fail_recovery(&mut self, context: &mut ActorContext<'_>, cause: &ActorError, event: Option<&Message>) {
    self.runtime.cancel_recovery_timer();
    self.runtime.mode = EventsourcedMode::Stopped;
    self.behavior.on_recovery_failure(cause, event);
    let self_ref = context.self_ref();
    context.stop(&self_ref);
    self.runtime.return_recovery_permit(context);
  }

  fn handle_replay_response(
    &mut self,
    context: &mut ActorContext<'_>,
    response: ReplayResponse,
  ) -> Result<(), ActorError> {
    match response {
      | ReplayResponse::ReplayedMessage(repr) => {
        self.runtime.event_seen_in_interval = true;
        self.runtime.update_last_sequence_nr(repr.sequence_nr);
        let payload = repr.payload.clone();
        let res = {
          let mut rctx = RecoveryContext::new(context, &mut self.runtime);
          self.behavior.receive_recover(&mut rctx, RecoveryEvent::Event(repr))
        };
        if let Err(err) = res {
          self.fail_recovery(context, &err, Some(&payload));
        }
        Ok(())
      },
      | ReplayResponse::ReplayBatchReady { replay_id } => {
        self.runtime.event_seen_in_interval = true;
        if let Some(journal) = &self.runtime.journal {
          journal.tell(ReplayControl::BatchAck { replay_id }, context.self_ref());
        }
        Ok(())
      },
      | ReplayResponse::RecoverySuccess { highest_sequence_nr } => {
        self.runtime.cancel_recovery_timer();
        self.runtime.complete_delivery_recovery(context);
        let highest = highest_sequence_nr.max(self.runtime.last_sequence_nr);
        self.runtime.sequence_nr = highest;
        self.runtime.last_sequence_nr = highest;
        self.runtime.mode = EventsourcedMode::ProcessingCommands;
        {
          let mut cctx = CommandContext::new(context, &mut self.runtime);
          self.behavior.on_replay_success(&mut cctx);
          let defers = mem::take(&mut cctx.immediate_defers);
          self.run_immediate_defers(context, defers)?;
        }
        let recover_res = {
          let mut rctx = RecoveryContext::new(context, &mut self.runtime);
          let res = self.behavior.receive_recover(&mut rctx, RecoveryEvent::RecoveryCompleted);
          let defers = mem::take(&mut rctx.immediate_defers);
          (res, defers)
        };
        let (res, defers) = recover_res;
        if res.is_ok() {
          self.run_immediate_defers(context, defers)?;
        }
        self.transit_to_processing_state(context);
        self.runtime.return_recovery_permit(context);
        res
      },
      | ReplayResponse::ReplayMessagesFailure { cause } => {
        self.fail_recovery(context, &cause, None);
        Ok(())
      },
    }
  }

  fn transit_to_processing_state(&mut self, context: &ActorContext<'_>) {
    self.runtime.flush_batch(context);
    self.runtime.mode = EventsourcedMode::next_processing_mode(self.runtime.pending_stashing_persist_invocations);
    if self.runtime.mode == EventsourcedMode::ProcessingCommands {
      self.runtime.unstash_one_internal(context);
    }
  }

  fn run_immediate_defers(
    &mut self,
    context: &mut ActorContext<'_>,
    mut defers: Vec<(PersistCallback<B>, Message)>,
  ) -> Result<(), ActorError> {
    while !defers.is_empty() {
      let current = mem::take(&mut defers);
      for (handler, msg) in current {
        let mut cctx = CommandContext::new(context, &mut self.runtime);
        let res = handler(&mut self.behavior, &mut cctx, msg);
        let nested = mem::take(&mut cctx.immediate_defers);
        defers.extend(nested);
        res?;
      }
    }
    Ok(())
  }

  fn handle_write_response(
    &mut self,
    context: &mut ActorContext<'_>,
    response: WriteResponse,
  ) -> Result<(), ActorError> {
    match response {
      | WriteResponse::WriteMessageSuccess { persistent, actor_instance_id } => {
        if actor_instance_id != self.runtime.instance_id {
          return Ok(());
        }
        self.runtime.update_last_sequence_nr(persistent.sequence_nr);
        let res = self.invoke_front_handler(context, persistent.payload.clone());
        self.runtime.flush_batch(context);
        let is_err = res.is_err();
        self.on_write_message_complete(context, is_err);
        res
      },
      | WriteResponse::WriteMessageRejected { message, cause, actor_instance_id } => {
        if actor_instance_id != self.runtime.instance_id {
          return Ok(());
        }
        self.runtime.update_last_sequence_nr(message.sequence_nr);
        drop(self.pop_front_invocation());
        self.on_write_message_complete(context, false);
        self.behavior.on_persist_rejected(&cause, &message.payload, message.sequence_nr);
        Ok(())
      },
      | WriteResponse::WriteMessageFailure { message, cause, actor_instance_id } => {
        if actor_instance_id != self.runtime.instance_id {
          return Ok(());
        }
        drop(self.pop_front_invocation());
        self.on_write_message_complete(context, false);
        self.behavior.on_persist_failure(&cause, &message.payload, message.sequence_nr);
        self.runtime.mode = EventsourcedMode::Stopped;
        let self_ref = context.self_ref();
        context.stop(&self_ref);
        Ok(())
      },
      | WriteResponse::LoopMessageSuccess { message, actor_instance_id } => {
        if actor_instance_id != self.runtime.instance_id {
          return Ok(());
        }
        let res = self.invoke_front_handler(context, message);
        self.runtime.flush_batch(context);
        let is_err = res.is_err();
        self.on_write_message_complete(context, is_err);
        res
      },
      | WriteResponse::WriteMessagesSuccessful => {
        self.runtime.write_in_progress = false;
        self.runtime.flush_journal_batch(context);
        Ok(())
      },
      | WriteResponse::WriteMessagesFailed { write_count, .. } => {
        if write_count == 0 {
          self.runtime.write_in_progress = false;
        }
        Ok(())
      },
    }
  }

  fn pop_front_invocation(&mut self) -> Option<PendingHandlerInvocation<B>> {
    let invocation = self.runtime.pending_invocations.pop_front()?;
    if invocation.is_stashing() {
      self.runtime.pending_stashing_persist_invocations =
        EventsourcedMode::on_stashing_complete(self.runtime.pending_stashing_persist_invocations);
    }
    Some(invocation)
  }

  fn invoke_front_handler(&mut self, context: &mut ActorContext<'_>, payload: Message) -> Result<(), ActorError> {
    let Some(invocation) = self.pop_front_invocation() else {
      return Ok(());
    };
    let handler = invocation.into_handler();
    let (res, defers) = {
      let mut cctx = CommandContext::new(context, &mut self.runtime);
      let res = handler(&mut self.behavior, &mut cctx, payload);
      let defers = mem::take(&mut cctx.immediate_defers);
      (res, defers)
    };
    if res.is_ok() {
      self.run_immediate_defers(context, defers)?;
    }
    res
  }

  fn on_write_message_complete(&mut self, context: &ActorContext<'_>, err: bool) {
    if self.runtime.mode != EventsourcedMode::Stopped {
      self.runtime.mode = EventsourcedMode::next_processing_mode(self.runtime.pending_stashing_persist_invocations);
    }
    if self.runtime.mode == EventsourcedMode::ProcessingCommands {
      if err {
        self.runtime.unstash_all_internal_to_mailbox(context);
      } else {
        self.runtime.unstash_one_internal(context);
      }
    }
  }

  fn dispatch_command(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let (res, defers) = {
      let mut cctx = CommandContext::new(context, &mut self.runtime);
      let res = self.behavior.receive_command(&mut cctx, message);
      let defers = mem::take(&mut cctx.immediate_defers);
      (res, defers)
    };
    let final_res = if res.is_ok() { self.run_immediate_defers(context, defers) } else { res };
    self.runtime.flush_batch(context);
    self.runtime.mode = EventsourcedMode::next_processing_mode(self.runtime.pending_stashing_persist_invocations);
    if self.runtime.mode == EventsourcedMode::ProcessingCommands {
      if final_res.is_err() {
        self.runtime.unstash_all_internal_to_mailbox(context);
      } else {
        self.runtime.unstash_one_internal(context);
      }
    }
    final_res
  }
}

impl<B: PersistentActorBehavior> Actor for EventsourcedActor<B> {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.initialize_plugins(context)?;
    self.behavior.pre_start(context)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<RedeliveryTickMessage>() {
      self.runtime.redeliver_overdue(context);
      return Ok(());
    }
    if let Some(batch) = message.downcast_ref::<ReplayBatchResponse>() {
      if batch.actor_instance_id == self.runtime.instance_id && self.runtime.mode.recovery_running() {
        let response = batch.response.clone();
        return self.handle_replay_response(context, response);
      }
      return Ok(());
    }
    if message.is::<WriteResponse>() && self.runtime.mode.recovery_running() {
      // Stale journal write reply from a previous incarnation; never stash as a user command.
      return Ok(());
    }
    let (from_internal_stash, message) = match message.downcast_ref::<InternalUnstashed>() {
      | Some(wrapped) => {
        self.runtime.internal_unstash_in_flight = false;
        (true, wrapped.0.clone())
      },
      | None => (false, message),
    };
    match self.runtime.mode {
      | EventsourcedMode::WaitingRecoveryPermit => {
        if message.is::<RecoveryPermitGranted>() {
          self.start_recovery(context);
          Ok(())
        } else {
          self.runtime.stash_internally(context, message)
        }
      },
      | EventsourcedMode::RecoveryStarted => {
        if let Some(res) = message.downcast_ref::<LoadSnapshotResult>() {
          let snapshot = res.snapshot.clone();
          let to_seq = res.to_sequence_nr;
          self.handle_load_snapshot_result(context, snapshot, to_seq)
        } else if let Some(failed) = message.downcast_ref::<LoadSnapshotFailed>() {
          if self.runtime.snapshot_is_optional {
            let to_seq = self.behavior.recovery().to_sequence_nr();
            self.handle_load_snapshot_result(context, None, to_seq)
          } else {
            let cause = failed.cause.clone();
            self.fail_recovery(context, &cause, None);
            Ok(())
          }
        } else if let Some(tick) = message.downcast_ref::<RecoveryTick>() {
          if tick.snapshot {
            let cause = IllegalStateException::new(format!(
              "Recovery timed out, didn't get snapshot within {:?}",
              self.runtime.recovery_event_timeout
            ))
            .into();
            self.fail_recovery(context, &cause, None);
          }
          Ok(())
        } else {
          self.runtime.stash_internally(context, message)
        }
      },
      | EventsourcedMode::Recovering => {
        if let Some(response) = message.downcast_ref::<ReplayResponse>() {
          let response = response.clone();
          self.handle_replay_response(context, response)
        } else if let Some(tick) = message.downcast_ref::<RecoveryTick>() {
          if !tick.snapshot {
            if !self.runtime.event_seen_in_interval {
              let cause = IllegalStateException::new(format!(
                "Recovery timed out, didn't get event within {:?}, highest sequence number seen {}",
                self.runtime.recovery_event_timeout, self.runtime.last_sequence_nr
              ))
              .into();
              self.fail_recovery(context, &cause, None);
            } else {
              self.runtime.event_seen_in_interval = false;
            }
          }
          Ok(())
        } else {
          self.runtime.stash_internally(context, message)
        }
      },
      | EventsourcedMode::ProcessingCommands => {
        if let Some(write_resp) = message.downcast_ref::<WriteResponse>() {
          let write_resp = write_resp.clone();
          self.handle_write_response(context, write_resp)
        } else if message.is::<RecoveryTick>() {
          Ok(())
        } else if !from_internal_stash
          && (self.runtime.internal_unstash_in_flight || !self.runtime.internal_stash.is_empty())
        {
          self.runtime.stash_internally(context, message)
        } else {
          self.dispatch_command(context, message)
        }
      },
      | EventsourcedMode::PersistingEvents => {
        if let Some(write_resp) = message.downcast_ref::<WriteResponse>() {
          let write_resp = write_resp.clone();
          self.handle_write_response(context, write_resp)
        } else if message.is::<RecoveryTick>() {
          Ok(())
        } else {
          self.runtime.stash_internally(context, message)
        }
      },
      | EventsourcedMode::Stopped => Ok(()),
    }
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.runtime.cancel_all_timers();
    self.runtime.return_recovery_permit(context);
    self.runtime.unstash_all_internal_to_mailbox(context);
    context.unstash_all();
    self.runtime.flush_journal_batch(context);
    for child in context.children() {
      context.unwatch(&child);
      context.stop(&child);
    }
    self.behavior.pre_restart(context, reason, message)?;
    self.behavior.post_stop(context)
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.runtime.reset_for_restart(&self.behavior);
    self.initialize_plugins(context)?;
    self.behavior.post_restart(context, reason)
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.runtime.cancel_all_timers();
    self.runtime.return_recovery_permit(context);
    self.runtime.unstash_all_internal_to_mailbox(context);
    context.unstash_all();
    self.behavior.post_stop(context)
  }
}
