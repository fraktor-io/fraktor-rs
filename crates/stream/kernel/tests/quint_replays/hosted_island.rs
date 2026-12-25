// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A real `ActorGraphInterpreter` in an actor system, whose turns a test takes one at a time.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  interpreter::GraphInterpreter,
  stage::{callback::AsyncCallback, StageLogic},
};
use fraktor_stream_kernel_domain::async_slots::AsyncCallbackPhase;

use super::{drive::drive_until, step_executor::StepExecutor};

const STEPPED: &str = "stream-test.hosted-island";

/// What the interpreter reports after its last turn.
#[derive(Clone, Copy, Default)]
pub(crate) struct Turn {
  pub(crate) current_limit: u32,
  pub(crate) resume_pending: bool,
}

struct Reporting(ActorGraphInterpreter, Arc<Mutex<Turn>>);

impl Reporting {
  fn report(&self) {
    *self.1.lock().unwrap() =
      Turn { current_limit: self.0.current_limit(), resume_pending: self.0.is_resume_pending() };
  }
}

impl Actor for Reporting {
  fn pre_start(&mut self, cx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let started = self.0.pre_start(cx);
    self.report();
    started
  }

  fn receive(&mut self, cx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let received = self.0.receive(cx, message);
    self.report();
    received
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    let stopped = Actor::post_stop(&mut self.0);
    self.report();
    stopped
  }
}

struct Marker;

impl Actor for Marker {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// An island actor with one shell per worker. A worker's stage runs each callback it was sent, and
/// a callback sent with `true` sends one more from inside the actor's turn.
pub(crate) struct HostedIsland {
  system: ActorSystem,
  executor: StepExecutor,
  actor: ActorRef,
  workers: Vec<(AsyncCallback<bool>, usize)>,
  ran: Arc<Mutex<Vec<usize>>>,
  turn: Arc<Mutex<Turn>>,
}

impl HostedIsland {
  /// Starts the actor. The first shell is its initial one and the others are registered on it.
  pub(crate) fn start(sync_processing_limit: u32, workers: usize, input_buffer_max: u32) -> Self {
    let executor = StepExecutor::default();
    let mut system = StepExecutor::system("HostedIsland", &[(STEPPED, &executor)]);
    let ran = Arc::new(Mutex::new(Vec::new()));
    let (mut callbacks, mut shells) = (Vec::new(), Vec::new());
    for worker in 0..workers {
      let mut stage = StageLogic::new(vec![], vec![]);
      stage.set_pre_start(|cx| {
        cx.set_keep_going(true);
        Ok(())
      });
      let (own, log) = (Arc::new(Mutex::new(None::<AsyncCallback<bool>>)), Arc::clone(&ran));
      let again = Arc::clone(&own);
      let callback = stage.async_callback(move |_, send_again| {
        log.lock().unwrap().push(worker);
        if send_again {
          again.lock().unwrap().as_ref().expect("the callback is stored").invoke(false);
        }
        Ok(())
      });
      *own.lock().unwrap() = Some(callback.clone());
      callbacks.push((callback, 0));
      let interpreter = GraphInterpreter::new(vec![stage], vec![]);
      let shell = GraphInterpreterShell::with_interpreter(worker as u64, format!("worker-{worker}"), interpreter);
      shells.push(shell.with_input_buffer_max(input_buffer_max));
    }
    let mut shells = shells.into_iter();
    let mut interpreter =
      ActorGraphInterpreter::new(STEPPED, sync_processing_limit, shells.next().expect("at least one worker"));
    shells.for_each(|shell| interpreter.register_shell(shell));
    let turn = Arc::default();
    let slot = Mutex::new(Some(Reporting(interpreter, Arc::clone(&turn))));
    let props = Props::new(move || slot.lock().unwrap().take().expect("spawned once")).with_dispatcher(STEPPED);
    let actor = system.actor_of(props);
    StepExecutor::await_runs(&mut system, &[&executor]);
    executor.settle(&mut system);
    Self { system, executor, actor, workers: callbacks, ran, turn }
  }

  /// Sends `count` callbacks to `worker` from outside the actor.
  pub(crate) fn send(&mut self, worker: usize, count: usize, send_again: bool) {
    let (callback, sent) = &mut self.workers[worker];
    for _ in 0..count {
      callback.invoke(send_again);
    }
    *sent += count * if send_again { 2 } else { 1 };
  }

  /// Takes turns until one ran a callback, and returns the workers in the order they ran.
  pub(crate) fn step_working_turn(&mut self) -> Vec<usize> {
    let before = self.ran_count();
    while self.ran_count() == before && self.executor.step() {}
    self.ran.lock().unwrap()[before..].to_vec()
  }

  fn ran_count(&self) -> usize {
    self.ran.lock().unwrap().len()
  }

  /// Returns how many callbacks of `worker` still wait.
  pub(crate) fn pending(&self, worker: usize) -> usize {
    let (callback, sent) = &self.workers[worker];
    if callback.phase() == AsyncCallbackPhase::Stopped {
      return 0;
    }
    sent - self.ran.lock().unwrap().iter().filter(|ran| **ran == worker).count()
  }

  pub(crate) fn turn(&self) -> Turn {
    *self.turn.lock().unwrap()
  }

  /// Stops the actor before it takes another message.
  pub(crate) fn stop(&mut self) {
    // `/user` stops the actor in a run of its own. It handles the marker's stop after that one, so
    // the actor has its stop once the marker has ended.
    let marker = self.system.actor_of(Props::new(|| Marker));
    self.system.stop(&self.actor);
    self.system.stop(&marker);
    assert!(drive_until(&mut self.system, |_| marker.is_terminated()), "the user guardian handled both stops");
    let stopped = drive_until(&mut self.system, |_| {
      while self.executor.step() {}
      self.actor.is_terminated()
    });
    assert!(stopped, "the island actor stops");
  }
}

impl Drop for HostedIsland {
  fn drop(&mut self) {
    StepExecutor::end(&mut self.system, &[&self.executor]);
  }
}
