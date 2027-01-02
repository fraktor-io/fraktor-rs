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
  error::{StreamDetachedError, StreamError},
  materializer::SubFusingActorMaterializer,
  stage::{AsyncBinding, StageLogic},
  stage_actor::{StageActor, StageActorError, StageActorReceive, StreamSupervisor},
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

/// What every stage of one interpreter reaches its materializers by (`GraphInterpreter.materializer`
/// and `subFusingMaterializer`, `GraphInterpreter.scala:232,282-285`).
pub(crate) struct StageSharedEnv {
  supervisor: Option<StreamSupervisor>,
  sub_fusing_materializer: Option<SubFusingActorMaterializer>,
}

impl StageSharedEnv {
  pub(crate) const fn new(
    supervisor: Option<StreamSupervisor>,
    sub_fusing_materializer: Option<SubFusingActorMaterializer>,
  ) -> Self {
    Self { supervisor, sub_fusing_materializer }
  }
}

/// The async parts that most stages never use.
#[derive(Default)]
struct StageAsyncRare {
  callbacks: Vec<Box<dyn AsyncCallbackLifecycle>>,
  stage_actor: Option<StageActor>,
  stage_actor_name: String,
  owned_refs: Vec<(StreamSupervisor, FunctionRef)>,
  owned_actors: Vec<ActorRef>,
  /// The open substream ports, each with the callback that its source or sink invokes.
  substreams: Vec<(Box<dyn SubstreamPort>, Box<dyn AsyncCallbackLifecycle>)>,
}

impl StageAsyncRare {
  /// Every callback in the order of its creation, those of the substream ports last.
  fn lifecycles(&self) -> impl DoubleEndedIterator<Item = &dyn AsyncCallbackLifecycle> {
    let of_substreams = self.substreams.iter().map(|(_, callback)| callback);
    self.callbacks.iter().chain(of_substreams).map(|callback| &**callback)
  }
}

/// Owns the async callbacks of one stage: starts them when the stage starts and stops them when
/// it stops or is dropped. The handles the stage gives out hold the callbacks only weakly.
pub(crate) struct StageAsync {
  binding: Option<AsyncBinding>,
  shared_env: Option<Arc<StageSharedEnv>>,
  /// `None` until the stage creates a callback, a substream port or an actor.
  rare: Option<Box<StageAsyncRare>>,
  closed: bool,
}

impl StageAsync {
  pub(crate) const fn new() -> Self {
    Self { binding: None, shared_env: None, rare: None, closed: false }
  }

  fn rare_mut(&mut self) -> &mut StageAsyncRare {
    self.rare.get_or_insert_default()
  }

  /// Creates an async callback of this stage (`getAsyncCallback`). A callback created after the
  /// stage started starts at once (`GraphStage.scala:1435-1437`); one created after it stopped is
  /// stopped.
  pub(crate) fn callback<T: Send + 'static>(&mut self, handler: CallbackHandler<T>) -> AsyncCallback<T> {
    let (callback, owned) = self.create_callback(handler);
    self.rare_mut().callbacks.push(owned);
    callback
  }

  fn create_callback<T: Send + 'static>(
    &self,
    handler: CallbackHandler<T>,
  ) -> (AsyncCallback<T>, Box<dyn AsyncCallbackLifecycle>) {
    let shared = Arc::new(CallbackShared::new(handler));
    let callback = AsyncCallback::new(&shared);
    if self.closed {
      let mut dropped = Ok(());
      StopLeftovers::release(vec![shared.close_intake()], CallbackShared::<()>::detached, &mut dropped, |_| {});
      StreamError::raise(dropped);
    } else if let Some(binding) = &self.binding {
      shared.start(binding);
    }
    (callback, Box::new(shared))
  }

  /// Starts every callback of the started stage (`beforePreStart`, `GraphStage.scala:1647-1650`).
  /// Pekko prepends each new callback to `callbacksWaitingForInterpreter` (`:1436`), so the
  /// latest one starts, and hands its early events to the interpreter, first.
  pub(crate) fn bind(&mut self, binding: AsyncBinding, shared_env: Option<Arc<StageSharedEnv>>) {
    if let Some(rare) = &self.rare {
      rare.lifecycles().rev().for_each(|callback| callback.start(&binding));
    }
    self.binding = Some(binding);
    self.shared_env = shared_env;
  }

  pub(crate) fn sub_fusing_materializer(&self) -> Option<&SubFusingActorMaterializer> {
    self.shared_env.as_ref()?.sub_fusing_materializer.as_ref()
  }

  /// Stops the actors of the stage, and then every callback (`afterPostStop`, `GraphStage.scala:1654-1667`).
  ///
  /// The intake of every callback closes before any feedback fails, and a waiter is notified once
  /// everything that the callbacks hold has dropped. `stage` names the stage in the error of its
  /// feedbacks. `outcome` keeps the first panic of a destructor.
  pub(crate) fn close(&mut self, stage: impl FnOnce() -> String, outcome: &mut Result<(), StreamError>) {
    if self.closed {
      return;
    }
    self.closed = true;
    self.shared_env = None;
    let Some(rare) = &mut self.rare else {
      return;
    };
    for (supervisor, function_ref) in mem::take(&mut rare.owned_refs) {
      StreamError::release(outcome, || supervisor.remove_function_ref(&function_ref));
    }
    for actor in mem::take(&mut rare.owned_actors) {
      StreamError::release(outcome, || Self::poison(&actor));
    }
    if let Some(actor) = &mut rare.stage_actor {
      actor.stop(outcome);
    }
    let leftovers: Vec<StopLeftovers> = rare.lifecycles().map(AsyncCallbackLifecycle::close).collect();
    let released = mem::take(&mut rare.callbacks);
    let detached = || StreamError::no_stack_trace(StreamDetachedError::of_stage(&stage()));
    StopLeftovers::release(leftovers, detached, outcome, |outcome| {
      StreamError::release_each(outcome, released);
    });
    self.clean_up_substreams(None, outcome);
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
      self.rare_mut().substreams.push((Box::new(port.clone()), owned));
    }
    port
  }

  /// Releases the closed substream ports and what their handlers hold (`completedOrFailed`,
  /// `GraphStage.scala:1560-1570`), so that a stage which opens substreams again and again does
  /// not keep all of them. Pekko leaves the callback to the garbage collector.
  pub(crate) fn release_closed_substreams(&mut self) {
    let Some(rare) = &mut self.rare else {
      return;
    };
    let (closed, open) = mem::take(&mut rare.substreams).into_iter().partition(|(port, _)| port.is_closed());
    rare.substreams = open;
    let mut dropped = Ok(());
    Self::release_substreams(closed, &mut dropped);
    StreamError::raise(dropped);
  }

  fn release_substreams(
    ports: Vec<(Box<dyn SubstreamPort>, Box<dyn AsyncCallbackLifecycle>)>,
    outcome: &mut Result<(), StreamError>,
  ) {
    let leftovers = ports.iter().map(|(_, callback)| callback.close()).collect();
    StopLeftovers::release(leftovers, CallbackShared::<()>::detached, outcome, |outcome| {
      StreamError::release_each(outcome, ports);
    });
  }

  /// Closes every open substream port, failing it with `failure` if any
  /// (`cleanUpSubstreams`, `GraphStage.scala:977-999,1666`). `outcome` keeps the first panic.
  pub(crate) fn clean_up_substreams(&mut self, failure: Option<&StreamError>, outcome: &mut Result<(), StreamError>) {
    let Some(rare) = &mut self.rare else {
      return;
    };
    let ports = mem::take(&mut rare.substreams);
    for (port, _) in &ports {
      if !port.is_closed() {
        StreamError::release(outcome, || port.close_with_stage(failure));
      }
    }
    Self::release_substreams(ports, outcome);
  }

  /// Keeps a function reference the stage registered itself, removed when the stage stops
  /// (`ActorRefSource.postStop`, `ActorRefSource.scala:92-96`).
  pub(crate) fn own_function_ref(&mut self, supervisor: &StreamSupervisor, function_ref: FunctionRef) {
    if self.closed {
      supervisor.remove_function_ref(&function_ref);
    } else {
      self.rare_mut().owned_refs.push((supervisor.clone(), function_ref));
    }
  }

  /// Keeps an actor the stage spawned, sent `PoisonPill` when the stage stops so it first handles
  /// every message the stage sent it.
  pub(crate) fn own_actor(&mut self, actor: ActorRef) {
    if self.closed {
      Self::poison(&actor);
    } else {
      self.rare_mut().owned_actors.push(actor);
    }
  }

  fn poison(actor: &ActorRef) {
    actor.tell(PoisonPill, actor.no_sender());
  }

  pub(crate) fn set_stage_actor_name(&mut self, name: String) {
    self.rare_mut().stage_actor_name = name;
  }

  pub(crate) fn supervisor(&self) -> Option<&StreamSupervisor> {
    self.shared_env.as_ref()?.supervisor.as_ref()
  }

  pub(crate) fn stage_actor(&self) -> Option<&StageActor> {
    self.rare.as_ref()?.stage_actor.as_ref()
  }

  pub(crate) fn stage_actor_mut(&mut self) -> Option<&mut StageActor> {
    self.rare.as_mut()?.stage_actor.as_mut()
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
    if let Some(actor) = self.stage_actor_mut() {
      actor.become_receive(receive);
      return Ok(actor.actor_ref());
    }
    let Some(supervisor) = supervisor.or(self.supervisor()).cloned() else {
      return Err(StreamError::from_error(StageActorError::NoSupervisor));
    };
    let name = self.rare_mut().stage_actor_name.clone();
    let mut actor = if eager {
      let callback = self.callback(Box::new(|cx, input| cx.receive_stage_actor_message(input)));
      StageActor::eager(&supervisor, &name, callback, receive)?
    } else {
      let Some(binding) = self.binding.clone() else {
        return Err(StreamError::from_error(StageActorError::NoInterpreter));
      };
      StageActor::lazy(&supervisor, &name, binding, receive)?
    };
    let reference = actor.actor_ref();
    let mut stopped = Ok(());
    if self.closed {
      actor.stop(&mut stopped);
    }
    self.rare_mut().stage_actor = Some(actor);
    StreamError::raise(stopped);
    Ok(reference)
  }
}

impl Drop for StageAsync {
  /// A stage dropped without stopping (its interpreter was dropped) still stops its callbacks.
  /// A panic of a destructor ends here, because a sibling of this stage may be unwinding already.
  fn drop(&mut self) {
    let mut outcome = Ok(());
    self.close(|| String::from(StageLogic::UNNAMED), &mut outcome);
    StreamError::run_cleanup(move || outcome);
  }
}
