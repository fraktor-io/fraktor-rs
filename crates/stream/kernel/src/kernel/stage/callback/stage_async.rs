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

//! The async callbacks of one stage (`GraphStageLogic.getAsyncCallback`, `beforePreStart`,
//! `afterPostStop`).

use alloc::{boxed::Box, string::String, vec, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, FunctionRef, PoisonPill};

use super::{AsyncCallback, AsyncCallbackLifecycle, CallbackHandler, CallbackShared, StopLeftovers};
use crate::kernel::{
  error::StreamError,
  materializer::SubFusingActorMaterializer,
  stage::AsyncBinding,
  stage_actor::{StageActor, StageActorReceive, StreamSupervisor},
  sync::Arc,
};

/// A substream port a stage created (`SubSinkInlet`, `SubSourceOutlet`), closed by the stage when
/// it stops (`cleanUpSubstreams`, `GraphStage.scala:981-999`).
pub(crate) trait SubstreamPort: Send {
  /// Returns `true` once the port closed on its own.
  fn is_closed(&self) -> bool;

  /// Closes the open port as its stage stops, failing it with the stage's `failure` if any.
  fn close_with_stage(&self, failure: Option<&StreamError>);
}

/// Owns the async callbacks of one stage: starts them when the stage starts and stops them when
/// it stops or is dropped. The handles the stage gives out hold the callbacks only weakly.
pub(crate) struct StageAsync {
  binding: Option<AsyncBinding>,
  callbacks: Vec<Box<dyn AsyncCallbackLifecycle>>,
  stage_actor: Option<StageActor>,
  stage_actor_name: String,
  supervisor: Option<StreamSupervisor>,
  sub_fusing_materializer: Option<SubFusingActorMaterializer>,
  owned_refs: Vec<(StreamSupervisor, FunctionRef)>,
  owned_actors: Vec<ActorRef>,
  /// The open substream ports, each with the callback that its source or sink invokes.
  substreams: Vec<(Box<dyn SubstreamPort>, Box<dyn AsyncCallbackLifecycle>)>,
  closed: bool,
}

impl StageAsync {
  pub(crate) const fn new() -> Self {
    Self {
      binding: None,
      callbacks: Vec::new(),
      stage_actor: None,
      stage_actor_name: String::new(),
      supervisor: None,
      sub_fusing_materializer: None,
      owned_refs: Vec::new(),
      owned_actors: Vec::new(),
      substreams: Vec::new(),
      closed: false,
    }
  }

  /// Creates an async callback of this stage (`getAsyncCallback`). A callback created after the
  /// stage started starts at once (`GraphStage.scala:1435-1437`); one created after it stopped is
  /// stopped.
  pub(crate) fn callback<T: Send + 'static>(&mut self, handler: CallbackHandler<T>) -> AsyncCallback<T> {
    let (callback, owned) = self.create_callback(handler);
    self.callbacks.push(owned);
    callback
  }

  fn create_callback<T: Send + 'static>(
    &self,
    handler: CallbackHandler<T>,
  ) -> (AsyncCallback<T>, Box<dyn AsyncCallbackLifecycle>) {
    let shared = Arc::new(CallbackShared::new(handler));
    let callback = AsyncCallback::new(&shared);
    if self.closed {
      StopLeftovers::release(vec![shared.close_intake()], || {});
    } else if let Some(binding) = &self.binding {
      shared.start(binding);
    }
    (callback, Box::new(shared))
  }

  /// Starts every callback of the started stage (`beforePreStart`, `GraphStage.scala:1647-1650`).
  /// Pekko prepends each new callback to `callbacksWaitingForInterpreter` (`:1436`), so the
  /// latest one starts, and hands its early events to the interpreter, first.
  pub(crate) fn bind(
    &mut self,
    binding: AsyncBinding,
    supervisor: Option<StreamSupervisor>,
    sub_fusing_materializer: Option<SubFusingActorMaterializer>,
  ) {
    let of_substreams = self.substreams.iter().map(|(_, callback)| callback);
    for callback in self.callbacks.iter().chain(of_substreams).rev() {
      callback.start(&binding);
    }
    self.binding = Some(binding);
    self.supervisor = supervisor;
    self.sub_fusing_materializer = sub_fusing_materializer;
  }

  pub(crate) const fn sub_fusing_materializer(&self) -> Option<&SubFusingActorMaterializer> {
    self.sub_fusing_materializer.as_ref()
  }

  /// Stops every callback and releases them (`afterPostStop`, `GraphStage.scala:1654-1667`): the
  /// intake of every callback closes before any feedback fails, any held value drops or any
  /// waiter is notified.
  pub(crate) fn close(&mut self) {
    if self.closed {
      return;
    }
    self.closed = true;
    self.sub_fusing_materializer = None;
    let of_substreams = self.substreams.iter().map(|(_, callback)| callback);
    let leftovers: Vec<StopLeftovers> =
      self.callbacks.iter().chain(of_substreams).map(|callback| callback.close()).collect();
    let released = mem::take(&mut self.callbacks);
    StopLeftovers::release(leftovers, || {
      for (supervisor, function_ref) in mem::take(&mut self.owned_refs) {
        supervisor.remove_function_ref(&function_ref);
      }
      mem::take(&mut self.owned_actors).iter().for_each(Self::poison);
      if let Some(actor) = &mut self.stage_actor {
        actor.stop();
      }
      drop(released);
    });
    self.clean_up_substreams(None);
  }

  /// Creates a substream port with `port` from the callback that runs `handler`, and keeps both
  /// until the port closes (`created`, `GraphStage.scala:1557`); a port created after the stage
  /// stopped closes at once.
  pub(crate) fn substream<T, P>(&mut self, handler: CallbackHandler<T>, port: impl FnOnce(AsyncCallback<T>) -> P) -> P
  where
    T: Send + 'static,
    P: SubstreamPort + Clone + 'static,
  {
    self.release_closed_substreams();
    let (callback, owned) = self.create_callback(handler);
    let port = port(callback);
    if self.closed {
      port.close_with_stage(None);
    } else {
      self.substreams.push((Box::new(port.clone()), owned));
    }
    port
  }

  /// Releases the closed substream ports and what their handlers hold (`completedOrFailed`,
  /// `GraphStage.scala:1560-1570`), so that a stage which opens substreams again and again does
  /// not keep all of them. Pekko leaves the callback to the garbage collector.
  pub(crate) fn release_closed_substreams(&mut self) {
    let (closed, open) = mem::take(&mut self.substreams).into_iter().partition(|(port, _)| port.is_closed());
    self.substreams = open;
    Self::release_substreams(closed);
  }

  fn release_substreams(ports: Vec<(Box<dyn SubstreamPort>, Box<dyn AsyncCallbackLifecycle>)>) {
    let leftovers = ports.iter().map(|(_, callback)| callback.close()).collect();
    StopLeftovers::release(leftovers, || drop(ports));
  }

  /// Closes every open substream port, failing it with `failure` if any
  /// (`cleanUpSubstreams`, `GraphStage.scala:977-999,1666`).
  pub(crate) fn clean_up_substreams(&mut self, failure: Option<&StreamError>) {
    let ports = mem::take(&mut self.substreams);
    for (port, _) in &ports {
      if !port.is_closed() {
        port.close_with_stage(failure);
      }
    }
    Self::release_substreams(ports);
  }

  /// Keeps a function reference the stage registered itself, removed when the stage stops
  /// (`ActorRefSource.postStop`, `ActorRefSource.scala:92-96`).
  pub(crate) fn own_function_ref(&mut self, supervisor: &StreamSupervisor, function_ref: FunctionRef) {
    if self.closed {
      supervisor.remove_function_ref(&function_ref);
    } else {
      self.owned_refs.push((supervisor.clone(), function_ref));
    }
  }

  /// Keeps an actor the stage spawned, sent `PoisonPill` when the stage stops so it first handles
  /// every message the stage sent it.
  pub(crate) fn own_actor(&mut self, actor: ActorRef) {
    if self.closed {
      Self::poison(&actor);
    } else {
      self.owned_actors.push(actor);
    }
  }

  fn poison(actor: &ActorRef) {
    actor.tell(PoisonPill, actor.no_sender());
  }

  pub(crate) fn set_stage_actor_name(&mut self, name: String) {
    self.stage_actor_name = name;
  }

  pub(crate) const fn supervisor(&self) -> Option<&StreamSupervisor> {
    self.supervisor.as_ref()
  }

  pub(crate) fn stage_actor(&self) -> Option<&StageActor> {
    self.stage_actor.as_ref()
  }

  pub(crate) fn stage_actor_mut(&mut self) -> Option<&mut StageActor> {
    self.stage_actor.as_mut()
  }

  /// `getStageActor` / `getEagerStageActor`: creates the stage actor once, and replaces its
  /// behaviour (`become`) on every later call. `supervisor` overrides the interpreter's one for a
  /// stage actor created while the stage is materialized.
  pub(crate) fn get_stage_actor(
    &mut self,
    supervisor: Option<&StreamSupervisor>,
    receive: StageActorReceive,
    eager: bool,
  ) -> Result<ActorRef, StreamError> {
    if let Some(actor) = self.stage_actor.as_mut() {
      actor.become_receive(receive);
      return Ok(actor.actor_ref());
    }
    let Some(supervisor) = supervisor.or(self.supervisor.as_ref()).cloned() else {
      return Err(StreamError::from_message(
        "IllegalStateException: a stage actor needs a stream supervisor (Materializer.supervisor)",
      ));
    };
    let name = self.stage_actor_name.clone();
    let mut actor = if eager {
      let callback = self.callback(Box::new(|cx, input| cx.receive_stage_actor_message(input)));
      StageActor::eager(&supervisor, &name, callback, receive)?
    } else {
      let Some(binding) = self.binding.clone() else {
        return Err(StreamError::from_message("IllegalStateException: a lazy stage actor needs a running interpreter"));
      };
      StageActor::lazy(&supervisor, &name, binding, receive)?
    };
    let reference = actor.actor_ref();
    if self.closed {
      actor.stop();
    }
    self.stage_actor = Some(actor);
    Ok(reference)
  }
}

impl Drop for StageAsync {
  /// A stage dropped without stopping (its interpreter was dropped) still stops its callbacks.
  fn drop(&mut self) {
    self.close();
  }
}
