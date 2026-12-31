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

//! Stage actors: the `ActorRef` a stage answers to, hosted on the stream supervisor's cell
//! (`GraphStage.scala:205-500`, `GraphStageLogic.getStageActor`).
//!
//! The minimal actor of one stage (`GraphStageLogic.StageActor`, `GraphStage.scala:211-318`).

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, FunctionRef, Terminated},
  message::Message,
};
use fraktor_stream_domain::actor_interop::TerminatedRouting;

use crate::kernel::{
  buffer::release,
  error::StreamError,
  stage::{callback::AsyncCallback, AsyncBinding},
  sync::Arc,
};

mod actor_ref_name;
mod ignored_control;
mod snapshot_collector;
mod stage_actor_error;
mod stage_actor_input;
mod stage_actor_mailbox;
mod stage_actor_mailbox_state;
mod stage_actor_receive;
mod stream_supervisor;
mod stream_supervisor_actor;
mod stream_supervisor_command;
mod stream_supervisor_reply;
mod supervisor_aborts;
mod unstarted_interpreter_slot;
mod unstarted_supervisor_guard;

pub(crate) use actor_ref_name::ActorRefName;
pub(crate) use ignored_control::IgnoredControl;
use snapshot_collector::SnapshotCollector;
pub use stage_actor_error::StageActorError;
pub(crate) use stage_actor_input::StageActorInput;
pub(crate) use stage_actor_mailbox::StageActorMailbox;
use stage_actor_mailbox_state::StageActorMailboxState;
pub use stage_actor_receive::StageActorReceive;
pub use stream_supervisor::StreamSupervisor;
use stream_supervisor_actor::StreamSupervisorActor;
pub use stream_supervisor_command::StreamSupervisorCommand;
pub use stream_supervisor_reply::StreamSupervisorReply;
pub(crate) use supervisor_aborts::{AbortHook, SupervisorAborts};
pub(crate) use unstarted_interpreter_slot::UnstartedInterpreterSlot;
use unstarted_supervisor_guard::UnstartedSupervisorGuard;

/// The `ActorRef` a stage answers to, with `become`, `watch`, and `unwatch`.
///
/// Messages run the current behaviour inside the interpreter, one at a time; a `PoisonPill` or
/// `Kill` is logged and ignored. The function reference is removed when the stage stops.
pub struct StageActor {
  function_ref: FunctionRef,
  supervisor: StreamSupervisor,
  mailbox: Option<Arc<StageActorMailbox>>,
  behaviour: Option<StageActorReceive>,
  replaced: bool,
  stopped: bool,
}

impl StageActor {
  /// Creates a lazy stage actor: the first tell schedules a drain in the interpreter's queue
  /// (`StageActor.LazyDispatch`).
  pub(crate) fn lazy(
    supervisor: &StreamSupervisor,
    name: &str,
    binding: AsyncBinding,
    receive: StageActorReceive,
  ) -> Result<Self, StreamError> {
    let mailbox = Arc::new(StageActorMailbox::new(binding));
    let queue = mailbox.clone();
    let function_ref = supervisor.try_register_function_ref("StageActor", name, move |sender, message| {
      queue.tell(sender, message);
    })?;
    Ok(Self::with_ref(function_ref, supervisor, Some(mailbox), receive))
  }

  /// Creates an eager stage actor: each tell is one async callback invocation
  /// (`getEagerStageActor`).
  pub(crate) fn eager(
    supervisor: &StreamSupervisor,
    name: &str,
    callback: AsyncCallback<StageActorInput>,
    receive: StageActorReceive,
  ) -> Result<Self, StreamError> {
    let function_ref = supervisor.try_register_function_ref("StageActor", name, move |sender, message| {
      callback.invoke(StageActorInput { sender, message });
    })?;
    Ok(Self::with_ref(function_ref, supervisor, None, receive))
  }

  fn with_ref(
    function_ref: FunctionRef,
    supervisor: &StreamSupervisor,
    mailbox: Option<Arc<StageActorMailbox>>,
    receive: StageActorReceive,
  ) -> Self {
    Self {
      function_ref,
      supervisor: supervisor.clone(),
      mailbox,
      behaviour: Some(receive),
      replaced: false,
      stopped: false,
    }
  }

  /// Returns the actor reference other actors address this stage by (`StageActor.ref`).
  #[must_use]
  pub fn actor_ref(&self) -> ActorRef {
    self.function_ref.as_actor_ref()
  }

  /// Watches `target`; a delivered `Terminated` clears the watch before invoking the behaviour.
  pub fn watch(&self, target: &ActorRef) {
    let _watched = self.supervisor.system().function_ref_watch(&self.function_ref, target);
  }

  /// Stops watching `target` (`StageActor.unwatch`).
  pub fn unwatch(&self, target: &ActorRef) {
    let _unwatched = self.supervisor.system().function_ref_unwatch(&self.function_ref, target);
  }

  /// Returns whether the stage actor watches `target`.
  #[must_use]
  pub(crate) fn is_watching(&self, target: &ActorRef) -> bool {
    self.supervisor.system().function_ref_is_watching(&self.function_ref, target)
  }

  pub(crate) fn mailbox(&self) -> Option<Arc<StageActorMailbox>> {
    self.mailbox.clone()
  }

  pub(crate) const fn drain_batch(&self) -> usize {
    self.supervisor.drain_batch()
  }

  /// Replaces the behaviour (`StageActor.become`); inside a handler the new behaviour applies
  /// from the next message.
  pub(crate) fn become_receive(&mut self, receive: StageActorReceive) {
    let previous = self.behaviour.replace(receive);
    self.replaced = true;
    release(previous);
  }

  pub(crate) fn take_behaviour(&mut self, message: &Message) -> Option<StageActorReceive> {
    if let Some(notice) = message.downcast_ref::<Terminated>() {
      match TerminatedRouting::route(self.is_watching(notice.target())) {
        | TerminatedRouting::Drop => return None,
        | TerminatedRouting::UnwatchAndDeliver => self.unwatch(notice.target()),
      }
    }
    self.replaced = false;
    self.behaviour.take()
  }

  /// Puts back the behaviour that just ran, unless the handler replaced it or the stage stopped;
  /// returns the one to drop.
  pub(crate) fn restore_behaviour(&mut self, ran: StageActorReceive) -> Option<StageActorReceive> {
    if self.stopped || self.replaced || self.behaviour.is_some() {
      self.replaced = false;
      Some(ran)
    } else {
      self.behaviour = Some(ran);
      None
    }
  }

  /// Removes the function reference, drops the queued messages, and releases the behaviour
  /// (`StageActor.stop`, `GraphStage.scala:299-301`, and `afterPostStop` clearing `_stageActor`).
  /// `outcome` keeps the first panic of a destructor.
  pub(crate) fn stop(&mut self, outcome: &mut Result<(), StreamError>) {
    if self.stopped {
      return;
    }
    self.stopped = true;
    let queued = self.mailbox.as_ref().map(|mailbox| mailbox.close());
    let behaviour = self.behaviour.take();
    StreamError::release(outcome, || self.supervisor.remove_function_ref(&self.function_ref));
    StreamError::release_each(outcome, queued.into_iter().flatten());
    StreamError::release_each(outcome, behaviour);
  }
}
