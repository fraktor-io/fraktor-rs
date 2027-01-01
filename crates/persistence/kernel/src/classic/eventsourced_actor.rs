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

use alloc::{format, string::ToString};

use fraktor_actor_kernel::kernel::{
  actor::{
    dispatch_settings::{CapacityLimit, DispatchResolutionError, DispatchSettings},
    error::ActorInitializationError,
    supervision::{ActorError, FailureCause},
    Actor, ActorContext, Props,
  },
  drop_one_by_one::DropOneByOne,
  message::Message,
};
use fraktor_persistence_domain::effector::EventsourcedMode;
use fraktor_persistence_port::snapshot::SnapshotSelection;

use super::{
  failure_log,
  pending_handler_invocation::{ActiveHandler, PendingHandlerInvocation},
  runtime_state::{RecoveryTick, RedeliveryTickMessage, RuntimeState},
  CommandContext, EventsourcedError, PersistentActorBehavior, RecoveryContext, RecoveryEvent, RecoveryTimedOutError,
};
use crate::{
  catch_panic::catch_panic,
  extension::Persistence,
  journal::protocol::{
    DeleteMessagesFailure, DeleteMessagesSuccess, ReplayBatchResponse, ReplayControl, ReplayMessages, ReplayResponse,
    WriteResponse,
  },
  permitter::{RecoveryPermitGranted, RequestRecoveryPermit},
  snapshot::protocol::{LoadSnapshot, LoadSnapshotFailed, LoadSnapshotResult, SelectedSnapshot},
};

/// Hosts a [`PersistentActorBehavior`] as a real [`Actor`] wired to `/system/recoveryPermitter`,
/// shared journal and snapshot store actors, dual stashes, and optional integrated
/// `AtLeastOnceDelivery` (`Eventsourced.scala:62-995`).
pub struct EventsourcedActor<B: PersistentActorBehavior> {
  behavior: B,
  state: RuntimeState<B>,
}

impl<B: PersistentActorBehavior> EventsourcedActor<B> {
  /// Builds [`Props`] hosting `behavior` as a classic persistent actor.
  #[must_use]
  pub fn props(factory: impl Fn() -> B + Send + Sync + 'static) -> Props {
    Props::new(move || {
      let behavior = factory();
      let state = RuntimeState::new(&behavior);
      Self { behavior, state }
    })
  }

  fn initialize_plugins(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if self.state.persistence_id.trim().is_empty() {
      return Err(EventsourcedError::EmptyPersistenceId { actor: context.self_ref().to_string() }.into());
    }
    self.state.internal_stash_capacity = stash_capacity(context)?;
    let system = context.system();
    let persistence = Persistence::get(&system)?;
    let journal_id = self.behavior.journal_plugin_id();
    let snapshot_id = self.behavior.snapshot_plugin_id();
    let runtime_config = self.behavior.runtime_plugin_config();
    let journal = persistence.journal_for_with_config(journal_id, runtime_config.journal_plugin_config())?;
    let snapshot_store =
      persistence.snapshot_store_for_with_config(snapshot_id, runtime_config.snapshot_plugin_config())?;
    let journal_settings =
      persistence.journal_settings_for_with_config(journal_id, runtime_config.journal_plugin_config())?;
    let snapshot_settings =
      persistence.snapshot_store_settings_for_with_config(snapshot_id, runtime_config.snapshot_plugin_config())?;
    self.state.journal = Some(journal);
    self.state.snapshot_store = Some(snapshot_store);
    self.state.recovery_permitter = Some(persistence.recovery_permitter());
    self.state.recovery_event_timeout = journal_settings.recovery_event_timeout();
    self.state.snapshot_is_optional = snapshot_settings.snapshot_is_optional();
    let overflow_strategy = self
      .behavior
      .internal_stash_overflow_strategy()
      .unwrap_or_else(|| persistence.default_internal_stash_overflow_strategy().clone());
    self.state.internal_stash_overflow_strategy = DropOneByOne(Some(overflow_strategy));
    // `AtLeastOnceDelivery.scala:181-241`: the extension gives the defaults, the actor may override
    // them.
    let delivery_defaults = persistence.settings().at_least_once_delivery();
    self.state.configure_delivery(self.behavior.at_least_once_delivery_config(delivery_defaults));
    // The redelivery tick carries Pekko's markers (`AtLeastOnceDelivery.scala:87`), which Rust has to register.
    system.register_not_influence_receive_timeout::<RedeliveryTickMessage>();
    system.register_dead_letter_suppression::<RedeliveryTickMessage>();
    self.request_recovery_permit(context);
    Ok(())
  }

  fn request_recovery_permit(&mut self, context: &ActorContext<'_>) {
    self.state.mode = EventsourcedMode::WaitingRecoveryPermit;
    self.state.recovery = self.behavior.recovery();
    if let Some(permitter) = &self.state.recovery_permitter {
      permitter.tell(RequestRecoveryPermit, context.self_ref());
    }
  }

  fn start_recovery(&mut self, context: &ActorContext<'_>) {
    let recovery = self.state.recovery;
    self.state.mode = EventsourcedMode::RecoveryStarted;
    self.state.holding_recovery_permit = true;
    self.schedule_recovery_tick(context, true);
    let criteria = recovery.snapshot_criteria();
    let selection = SnapshotSelection {
      min_sequence_nr: criteria.min_sequence_nr(),
      max_sequence_nr: criteria.max_sequence_nr(),
      min_timestamp_millis: criteria.min_timestamp(),
      max_timestamp_millis: criteria.max_timestamp(),
    };
    if let Some(store) = &self.state.snapshot_store {
      store.tell(
        LoadSnapshot {
          persistence_id: self.state.persistence_id.to_string(),
          criteria: selection,
          to_sequence_nr: recovery.to_sequence_nr(),
        },
        context.self_ref(),
      );
    }
  }

  fn schedule_recovery_tick(&mut self, context: &ActorContext<'_>, snapshot: bool) {
    self.state.cancel_recovery_timer();
    let timeout = self.state.recovery_event_timeout;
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
      self.state.recovery_timer = Some(handle);
    }
  }

  fn handle_load_snapshot_result(
    &mut self,
    context: &mut ActorContext<'_>,
    snapshot: Option<SelectedSnapshot>,
    to_sequence_nr: u64,
  ) -> Result<(), ActorError> {
    self.state.cancel_recovery_timer();
    if let Some(selected) = snapshot {
      let sequence_nr_before = self.state.last_sequence_nr;
      self.state.update_last_sequence_nr(selected.metadata.sequence_nr);
      let offer = RecoveryEvent::SnapshotOffer(selected);
      match self.receive_recover(context, offer.clone()) {
        | Ok(true) => {},
        | Ok(false) => {
          // The replay starts from the first event (`Eventsourced.scala:697-716`).
          self.state.last_sequence_nr = sequence_nr_before;
          context.unhandled(offer);
        },
        | Err(err) => return self.fail_recovery(context, &err, None),
      }
    }
    let from_sequence_nr = self.state.last_sequence_nr.saturating_add(1);
    self.state.mode = EventsourcedMode::Recovering;
    self.state.event_seen_in_interval = false;
    self.schedule_recovery_tick(context, false);
    if let Some(journal) = &self.state.journal {
      let self_ref = context.self_ref();
      journal.tell(ReplayControl::WithBatching { actor_instance_id: self.state.instance_id }, self_ref.clone());
      journal.tell(
        ReplayMessages {
          from_sequence_nr,
          to_sequence_nr,
          max: self.state.recovery.replay_max(),
          persistence_id: self.state.persistence_id.to_string(),
          persistent_actor: self_ref.clone(),
        },
        self_ref,
      );
    }
    Ok(())
  }

  /// Hands `event` to the behavior, and returns whether the behavior handles it.
  fn receive_recover(&mut self, context: &mut ActorContext<'_>, event: RecoveryEvent) -> Result<bool, ActorError> {
    let mut rctx = RecoveryContext::new(context, &mut self.state);
    catch_panic(|| self.behavior.receive_recover(&mut rctx, event))?;
    Ok(rctx.handled)
  }

  /// Stops the actor after `on_recovery_failure`, and then fails with its panic, if there is one
  /// (`Eventsourced.scala:780-783,825-829`).
  fn fail_recovery(
    &mut self,
    context: &mut ActorContext<'_>,
    cause: &ActorError,
    event: Option<&Message>,
  ) -> Result<(), ActorError> {
    self.state.cancel_all_timers();
    let called = catch_panic(|| {
      self.behavior.on_recovery_failure(&mut RecoveryContext::new(context, &mut self.state), cause, event);
      Ok(())
    });
    self.state.mode = EventsourcedMode::Stopped;
    let self_ref = context.self_ref();
    context.stop(&self_ref);
    self.state.return_recovery_permit(context);
    called
  }

  fn handle_replay_response(
    &mut self,
    context: &mut ActorContext<'_>,
    response: ReplayResponse,
  ) -> Result<(), ActorError> {
    match response {
      | ReplayResponse::ReplayedMessage(repr) => {
        self.state.event_seen_in_interval = true;
        self.state.update_last_sequence_nr(repr.sequence_nr);
        match self.receive_recover(context, RecoveryEvent::Event(repr.clone())) {
          | Ok(true) => Ok(()),
          | Ok(false) => {
            context.unhandled(repr);
            Ok(())
          },
          | Err(err) => self.fail_recovery(context, &err, Some(&repr.payload)),
        }
      },
      | ReplayResponse::ReplayBatchReady { replay_id } => {
        self.state.event_seen_in_interval = true;
        if let Some(journal) = &self.state.journal {
          journal.tell(ReplayControl::BatchAck { replay_id }, context.self_ref());
        }
        Ok(())
      },
      | ReplayResponse::RecoverySuccess { highest_sequence_nr } => {
        self.state.cancel_recovery_timer();
        self.state.complete_delivery_recovery(context);
        let called = catch_panic(|| {
          self.behavior.on_replay_success(&mut CommandContext::new(context, &mut self.state));
          Ok(())
        });
        if called.is_err() {
          // `Eventsourced.scala:825-829`
          self.state.return_recovery_permit(context);
          return called;
        }
        let highest = highest_sequence_nr.max(self.state.last_sequence_nr);
        self.state.sequence_nr = highest;
        self.state.last_sequence_nr = highest;
        self.state.mode = EventsourcedMode::ProcessingCommands;
        let res = self.receive_recover(context, RecoveryEvent::RecoveryCompleted).map(|_| ());
        self.transit_to_processing_state(context);
        self.state.return_recovery_permit(context);
        res.map_err(|cause| {
          ActorError::from(ActorInitializationError::new(format!(
            "Exception in receiveRecover when handling RecoveryCompleted for persistenceId [{}]",
            self.state.persistence_id
          )))
          .with_cause(cause)
        })
      },
      | ReplayResponse::ReplayMessagesFailure { cause } => self.fail_recovery(context, &cause, None),
    }
  }

  fn transit_to_processing_state(&mut self, context: &mut ActorContext<'_>) {
    self.state.flush_batch(context);
    self.state.mode = EventsourcedMode::next_processing_mode(self.state.pending_stashing_persist_invocations);
    if self.state.mode == EventsourcedMode::ProcessingCommands {
      self.state.unstash_internally(context, true);
    }
  }

  fn handle_write_response(
    &mut self,
    context: &mut ActorContext<'_>,
    response: WriteResponse,
  ) -> Result<(), ActorError> {
    match response {
      | WriteResponse::WriteMessageSuccess { persistent, actor_instance_id } => {
        if actor_instance_id != self.state.instance_id {
          return Ok(());
        }
        self.state.update_last_sequence_nr(persistent.sequence_nr);
        let res = self.invoke_front_handler(context, persistent.payload.clone());
        self.state.flush_batch(context);
        let is_err = res.is_err();
        self.on_write_message_complete(context, is_err);
        res
      },
      | WriteResponse::WriteMessageRejected { message, cause, actor_instance_id } => {
        if actor_instance_id != self.state.instance_id {
          return Ok(());
        }
        self.state.update_last_sequence_nr(message.sequence_nr);
        self.on_write_message_complete(context, false);
        let mut ctx = CommandContext::new(context, &mut self.state);
        self.behavior.on_persist_rejected(&mut ctx, &cause, &message.payload, message.sequence_nr);
        Ok(())
      },
      | WriteResponse::WriteMessageFailure { message, cause, actor_instance_id } => {
        if actor_instance_id != self.state.instance_id {
          return Ok(());
        }
        self.on_write_message_complete(context, false);
        // The actor stops after a panic too (`Eventsourced.scala:906-907`).
        let called = catch_panic(|| {
          let mut ctx = CommandContext::new(context, &mut self.state);
          self.behavior.on_persist_failure(&mut ctx, &cause, &message.payload, message.sequence_nr);
          Ok(())
        });
        self.state.cancel_all_timers();
        self.state.mode = EventsourcedMode::Stopped;
        self.state.clear_pending_invocations();
        let self_ref = context.self_ref();
        context.stop(&self_ref);
        called
      },
      | WriteResponse::LoopMessageSuccess { message, actor_instance_id } => {
        if actor_instance_id != self.state.instance_id {
          return Ok(());
        }
        let res = self.invoke_front_handler(context, message);
        self.state.flush_batch(context);
        let is_err = res.is_err();
        self.on_write_message_complete(context, is_err);
        res
      },
      | WriteResponse::WriteMessagesSuccessful => {
        self.state.write_in_progress = false;
        self.state.flush_journal_batch(context);
        Ok(())
      },
      | WriteResponse::WriteMessagesFailed { write_count, .. } => {
        if write_count == 0 {
          self.state.write_in_progress = false;
        }
        Ok(())
      },
    }
  }

  /// Runs the handler of the front invocation. A panic becomes an error, so that the caller completes
  /// the invocation before it fails, as the `catch` of Pekko does (`Eventsourced.scala:886-891,913-918`).
  fn invoke_front_handler(&mut self, context: &mut ActorContext<'_>, payload: Message) -> Result<(), ActorError> {
    let Some(active) = self.state.pending_invocations.front_mut().and_then(PendingHandlerInvocation::take_handler)
    else {
      return Ok(());
    };
    // Catch inside the invocation so even a panic reaches flush and completion
    // before supervision (Eventsourced.scala:855-857,881-892,909-918).
    match active {
      | ActiveHandler::Once(handler) => {
        catch_panic(|| handler(&mut self.behavior, &mut CommandContext::new(context, &mut self.state), payload))
      },
      | ActiveHandler::Shared(mut handler) => {
        let res =
          catch_panic(|| handler(&mut self.behavior, &mut CommandContext::new(context, &mut self.state), payload));
        if let Some(front) = self.state.pending_invocations.front_mut() {
          front.restore_shared(handler);
        }
        res
      },
    }
  }

  /// Completes one event of the front invocation. `processingCommands` only unstashes after it
  /// (`Eventsourced.scala:961-964`): a stashing invocation that an async handler added takes effect
  /// with the next command (`Eventsourced.scala:954-959`). `persistingEvents` counts the stashing
  /// invocations down and unstashes when none is left (`Eventsourced.scala:979-993`).
  fn on_write_message_complete(&mut self, context: &mut ActorContext<'_>, err: bool) {
    let was_stashing = self.state.complete_front_invocation();
    if self.state.mode == EventsourcedMode::PersistingEvents {
      if was_stashing {
        self.state.pending_stashing_persist_invocations =
          EventsourcedMode::on_stashing_complete(self.state.pending_stashing_persist_invocations);
      }
      self.state.mode = EventsourcedMode::next_processing_mode(self.state.pending_stashing_persist_invocations);
    }
    if self.state.mode == EventsourcedMode::ProcessingCommands {
      self.state.unstash_internally(context, err);
    }
  }

  fn dispatch_command(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    // `aroundReceiveComplete` follows a panic too (`Eventsourced.scala:947-952`).
    let res =
      catch_panic(|| self.behavior.receive_command(&mut CommandContext::new(context, &mut self.state), message));
    self.state.flush_batch(context);
    self.state.mode = EventsourcedMode::next_processing_mode(self.state.pending_stashing_persist_invocations);
    if self.state.mode == EventsourcedMode::ProcessingCommands {
      self.state.unstash_internally(context, res.is_err());
    }
    res
  }
}

/// Returns the stash capacity that the mailbox and the dispatcher of the actor set, as each
/// `StashSupport` of Pekko reads it (`Stash.scala:150-151`, `Mailboxes.scala:292-321`).
fn stash_capacity(context: &ActorContext<'_>) -> Result<CapacityLimit, DispatchResolutionError> {
  let props = context.props();
  let resolved = context.system().read_setup(|setup| {
    let settings = setup.get::<DispatchSettings>()?;
    let capacities = settings.resolve_capacities(props.dispatcher(), props.mailbox());
    // The alias leads to a dispatcher that these settings do not define. It sets no capacity, as
    // the empty section of `Dispatchers.getConfig` does (`Dispatchers.scala:87-97`).
    Some(match capacities {
      | Err(DispatchResolutionError::AliasTargetUnknown { name }) => {
        settings.resolve_capacities(Some(&name), props.mailbox())
      },
      | capacities => capacities,
    })
  });
  resolved.flatten().map_or(Ok(CapacityLimit::Unlimited), |capacities| capacities.map(|(_, stash)| stash))
}

/// Returns whether `message` is a `JournalProtocol.Response`, which `stash()` refuses
/// (`Eventsourced.scala:582-588`, `JournalProtocol.scala:33,276,281`).
fn is_journal_response(message: &Message) -> bool {
  message.is::<WriteResponse>()
    || message.is::<ReplayResponse>()
    || message.is::<ReplayBatchResponse>()
    || message.is::<DeleteMessagesSuccess>()
    || message.is::<DeleteMessagesFailure>()
}

/// Returns what `pre_restart` is told of the failed `message`: the event of a journal response
/// instead of the response (`Eventsourced.scala:284-298`).
fn restart_message(message: &Message) -> Message {
  if let Some(WriteResponse::WriteMessageSuccess { persistent, .. }) = message.downcast_ref::<WriteResponse>() {
    return Message::new(persistent.clone());
  }
  if let Some(WriteResponse::LoopMessageSuccess { message, .. }) = message.downcast_ref::<WriteResponse>() {
    return message.clone();
  }
  if let Some(ReplayResponse::ReplayedMessage(persistent)) = message.downcast_ref::<ReplayResponse>() {
    return Message::new(persistent.clone());
  }
  message.clone()
}

impl<B: PersistentActorBehavior> Actor for EventsourcedActor<B> {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.initialize_plugins(context)?;
    self.behavior.pre_start(context)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if self.state.mode == EventsourcedMode::Stopped {
      return Ok(());
    }
    self.state.handling_journal_response = is_journal_response(&message);
    if message.is::<RedeliveryTickMessage>() {
      self.state.redeliver_overdue(context);
      return Ok(());
    }
    if let Some(batch) = message.downcast_ref::<ReplayBatchResponse>() {
      if batch.actor_instance_id == self.state.instance_id && self.state.mode.recovery_running() {
        let response = batch.response.clone();
        return self.handle_replay_response(context, response);
      }
      return Ok(());
    }
    if message.is::<WriteResponse>() && self.state.mode.recovery_running() {
      // Stale journal write reply from a previous incarnation; never stash as a user command.
      return Ok(());
    }
    match self.state.mode {
      | EventsourcedMode::WaitingRecoveryPermit => {
        if message.is::<RecoveryPermitGranted>() {
          self.start_recovery(context);
          Ok(())
        } else {
          self.state.stash_internally(context, message)
        }
      },
      | EventsourcedMode::RecoveryStarted => {
        if let Some(res) = message.downcast_ref::<LoadSnapshotResult>() {
          let snapshot = res.snapshot.clone();
          let to_seq = res.to_sequence_nr;
          self.handle_load_snapshot_result(context, snapshot, to_seq)
        } else if let Some(failed) = message.downcast_ref::<LoadSnapshotFailed>() {
          if self.state.snapshot_is_optional {
            failure_log::snapshot_skipped(context, &self.state.persistence_id);
            let to_seq = self.state.recovery.to_sequence_nr();
            self.handle_load_snapshot_result(context, None, to_seq)
          } else {
            let cause = failed.cause.clone();
            self.fail_recovery(context, &cause, None)
          }
        } else if let Some(tick) = message.downcast_ref::<RecoveryTick>() {
          if tick.snapshot {
            let timeout = self.state.recovery_event_timeout;
            let cause = ActorError::no_stack_trace(RecoveryTimedOutError::Snapshot { timeout });
            return self.fail_recovery(context, &cause, None);
          }
          Ok(())
        } else {
          self.state.stash_internally(context, message)
        }
      },
      | EventsourcedMode::Recovering => {
        if let Some(response) = message.downcast_ref::<ReplayResponse>() {
          let response = response.clone();
          self.handle_replay_response(context, response)
        } else if let Some(tick) = message.downcast_ref::<RecoveryTick>() {
          if !tick.snapshot {
            if !self.state.event_seen_in_interval {
              let cause = ActorError::no_stack_trace(RecoveryTimedOutError::Event {
                timeout: self.state.recovery_event_timeout,
                highest_sequence_nr: self.state.last_sequence_nr,
              });
              return self.fail_recovery(context, &cause, None);
            }
            self.state.event_seen_in_interval = false;
          }
          Ok(())
        } else {
          self.state.stash_internally(context, message)
        }
      },
      | EventsourcedMode::ProcessingCommands => {
        if let Some(write_resp) = message.downcast_ref::<WriteResponse>() {
          let write_resp = write_resp.clone();
          self.handle_write_response(context, write_resp)
        } else if message.is::<RecoveryTick>() {
          Ok(())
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
          self.state.stash_internally(context, message)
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
    self.state.cancel_all_timers();
    self.state.return_recovery_permit(context);
    self.state.unstash_internally(context, true);
    context.unstash_all();
    self.state.flush_journal_batch(context);
    self.state.clear_pending_invocations();
    let message = message.map(restart_message);
    self.behavior.pre_restart(context, reason, message.as_ref())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    self.initialize_plugins(context)?;
    self.behavior.post_restart(context, reason)
  }

  fn post_stop_with_context(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.state.cancel_all_timers();
    self.state.return_recovery_permit(context);
    self.state.unstash_internally(context, true);
    context.unstash_all();
    self.state.clear_pending_invocations();
    self.behavior.post_stop(context)
  }
}
