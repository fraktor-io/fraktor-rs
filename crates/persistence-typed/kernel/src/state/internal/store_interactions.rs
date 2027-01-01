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

//! What a state-sourced aggregate sends to its store, to the recovery permitter and to the scheduler
//! (`DurableStateStoreInteractions.scala`, `BehaviorSetup.scala:74-93`).

use alloc::{boxed::Box, string::String};

use fraktor_actor_kernel::kernel::{
  actor::{
    scheduler::{InlineTaskExecutor, TaskExecutor},
    supervision::ActorError,
  },
  message::Message,
  pattern::detached::DetachedFuture,
  sync::Arc as KernelArc,
  UserValue,
};
use fraktor_actor_typed_kernel::{
  adapter::typed::TypedActorContextOps,
  behavior::{Behavior, Behaviors},
  context::ActorContext,
};
use fraktor_persistence_domain::DurableStateRevision;
use fraktor_persistence_kernel::{
  durable_state::DurableStateObjectError,
  permitter::{RequestRecoveryPermit, ReturnRecoveryPermit},
};
use fraktor_persistence_port::PortFuture;
use fraktor_persistence_typed_domain::state_effector::{StateEffectorEvent, StateEffectorStep};

use super::{state_reply::StateReply, store_call::StoreCall, PendingWrite, StateCell};
use crate::{internal::IncarnationReply, state::DurableStateStoreError};

/// Asks for a recovery permit (`DurableStateStoreInteractions.scala:92-94`).
pub(crate) fn request_recovery_permit<S, M: 'static>(cell: &StateCell<S, M>) {
  cell.recovery_permitter().tell(RequestRecoveryPermit, cell.self_classic().clone());
}

/// Does what `step` says about the recovery (`DurableStateStoreInteractions.scala:106-113`).
pub(super) fn end_recovery<S, M: 'static>(cell: &StateCell<S, M>, step: StateEffectorStep) {
  if step.cancel_timer {
    cell.cancel_recovery_timer();
  }
  if step.return_permit {
    cell.recovery_permitter().tell(ReturnRecoveryPermit, cell.self_classic().clone());
  }
}

/// Lets the recovery fail when the store takes too long (`BehaviorSetup.scala:74-82`).
///
/// Fails when the scheduler refuses the timer, because the recovery could then wait without a limit.
pub(super) fn start_recovery_timer<S, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &StateCell<S, M>,
) -> Result<(), ActorError> {
  let reply = reply_of(cell, StateReply::RecoveryTimeout);
  let timer = ctx
    .to_classic(|classic| {
      let to = classic.self_ref();
      let no_sender = to.no_sender();
      let executor = classic.task_executor();
      let scheduler = classic.system().scheduler();
      scheduler.schedule_once_message(cell.recovery_timeout(), to, Message::new(reply), no_sender, executor)
    })
    .ok_or_else(|| ActorError::message("a recovery timer requires a running actor system"))??;
  cell.set_recovery_timer(timer);
  Ok(())
}

/// Asks the store for the state (`DurableStateStoreInteractions.scala:41-47`).
pub(super) fn load<S, M: 'static>(ctx: &mut dyn ActorContext<M>, cell: &StateCell<S, M>) -> Result<(), ActorError> {
  let (store, persistence_id) = (cell.store(), String::from(cell.persistence_id()));
  let call = async move { store.get_object(&persistence_id).await };
  pipe_to_self(ctx, cell, call, |outcome| {
    StateReply::Loaded(outcome.and_then(|loaded| loaded.map_err(DurableStateObjectError::into_actor_error)))
  })
}

/// Hands `value` to the store at the next revision, or deletes the state when there is none
/// (`Running.scala:204-226`).
pub(crate) fn begin_write<S, M: 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &StateCell<S, M>,
  event: StateEffectorEvent,
  value: Option<UserValue<Message>>,
  write: PendingWrite<S, M>,
) -> Result<Behavior<M>, ActorError> {
  let Some(proposed) = cell.step(event).proposed_revision else {
    let cause = ActorError::message("the last revision has been stored");
    let error = DurableStateStoreError::persist(cell.persistence_id(), cell.last_revision(), false, cause.clone());
    return Err(ActorError::from(error).with_cause(cause));
  };
  let revision = DurableStateRevision::new(proposed.value());
  cell.hold_write(write);
  let store = cell.store();
  let persistence_id = String::from(cell.persistence_id());
  let written = |outcome: Result<Result<(), DurableStateObjectError>, ActorError>| {
    StateReply::Written(match outcome {
      | Ok(written) => written.map_err(Into::into),
      | Err(crashed) => Err(crashed.into()),
    })
  };
  match value {
    | Some(value) => {
      let config = cell.config();
      let (tag, timestamp_millis) = (config.tag.clone(), (config.clock)());
      let call = async move {
        let value = value.into_inner();
        store.upsert_object(persistence_id, revision, value, tag, timestamp_millis).await
      };
      pipe_to_self(ctx, cell, call, written)?;
    },
    | None => {
      let call = async move { store.delete_object(&persistence_id, revision).await };
      pipe_to_self(ctx, cell, call, written)?;
    },
  }
  Ok(Behaviors::same())
}

// The one that ends the call also sends the reply, as `pipeToSelf` does (`ActorContextImpl.scala:280-283`).
fn pipe_to_self<S, M: 'static, T: Send + 'static>(
  ctx: &mut dyn ActorContext<M>,
  cell: &StateCell<S, M>,
  call: impl PortFuture<Output = T> + 'static,
  reply: impl FnOnce(Result<T, ActorError>) -> StateReply + Send + 'static,
) -> Result<(), ActorError> {
  let dispatcher = ctx
    .to_classic(|classic| classic.dispatcher())
    .ok_or_else(|| ActorError::message("a store call requires a running actor system"))?;
  let to = cell.self_classic().clone();
  let actor_instance_id = cell.instance_id();
  let inline: KernelArc<dyn TaskExecutor> =
    KernelArc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
  DetachedFuture::start(StoreCall::new(call), dispatcher).on_complete(
    move |outcome| {
      let payload = Message::new(reply(outcome));
      to.tell(IncarnationReply { actor_instance_id, payload }, to.no_sender());
    },
    inline,
  );
  Ok(())
}

fn reply_of<S, M: 'static>(cell: &StateCell<S, M>, reply: StateReply) -> IncarnationReply {
  IncarnationReply { actor_instance_id: cell.instance_id(), payload: Message::new(reply) }
}
