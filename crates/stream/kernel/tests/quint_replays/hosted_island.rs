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
  error::StreamError,
  fusing::{ActorGraphInterpreter, GraphInterpreterShell},
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{callback::AsyncCallback, InHandler, OutHandler, StageContext, StageLogic},
};
use fraktor_stream_kernel_domain::async_slots::AsyncCallbackPhase;

use super::{drive::drive_until, step_executor::StepExecutor};

const STEPPED: &str = "stream-test.hosted-island";
const IN0: InletId = InletId::new(0);
const OUT0: OutletId = OutletId::new(0);

/// What the callback of a worker does.
#[derive(Clone)]
struct Order {
  /// The workers that get the same order from inside the callback.
  then: Vec<usize>,
  /// The callbacks that this worker takes in all. The first one sends the others.
  callbacks: usize,
  /// The interpreter events that the first callback causes.
  events: usize,
}

type Workers = Arc<Mutex<Vec<AsyncCallback<Order>>>>;

/// The ends of one connection. They pull and push until no event is left to run.
#[derive(Clone)]
struct Loop {
  worker: usize,
  left: Arc<Mutex<usize>>,
  ran: Arc<Mutex<Vec<usize>>>,
}

impl Loop {
  /// Records one event and returns whether another one follows.
  fn run_event(&self) -> bool {
    self.ran.lock().unwrap().push(self.worker);
    let mut left = self.left.lock().unwrap();
    *left -= 1;
    *left > 0
  }

  fn interpreter(self, workers: &Workers) -> GraphInterpreter {
    let (mut source, mut sink) = (StageLogic::new(vec![], vec![0]), StageLogic::new(vec![0], vec![]));
    source.set_out_handler(0, Box::new(self.clone()));
    sink.set_in_handler(0, Box::new(self.clone()));
    let all = Arc::clone(workers);
    let callback = sink.async_callback(move |cx, order| self.obey(cx, order, &all));
    workers.lock().unwrap().push(callback);
    GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]).with_chase_limit(0)
  }

  fn obey(&self, cx: &mut StageContext<'_>, order: Order, workers: &Workers) -> Result<(), StreamError> {
    self.ran.lock().unwrap().push(self.worker);
    let worker = |index: usize| workers.lock().unwrap()[index].clone();
    for _ in 1..order.callbacks {
      worker(self.worker).invoke(Order { then: vec![], callbacks: 1, events: 0 });
    }
    if let Some((next, then)) = order.then.split_first() {
      worker(*next).invoke(Order { then: then.to_vec(), ..order });
    }
    let events = {
      let mut left = self.left.lock().unwrap();
      *left += order.events;
      *left
    };
    if events > 0 && !cx.has_been_pulled(IN0) && !cx.is_available_in(IN0) {
      cx.pull(IN0).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

impl OutHandler for Loop {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.run_event() {
      cx.push(OUT0, ()).map_err(StreamError::from_protocol)
    } else {
      Ok(())
    }
  }
}

impl InHandler for Loop {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<()>(IN0)?;
    if self.run_event() {
      cx.pull(IN0).map_err(StreamError::from_protocol)
    } else {
      Ok(())
    }
  }
}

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

/// An island actor with one shell per worker. A worker's stage obeys each order it was sent.
pub(crate) struct HostedIsland {
  system: ActorSystem,
  executor: StepExecutor,
  actor: ActorRef,
  workers: Workers,
  sent: Vec<usize>,
  left: Vec<Arc<Mutex<usize>>>,
  ran: Arc<Mutex<Vec<usize>>>,
  turn: Arc<Mutex<Turn>>,
}

impl HostedIsland {
  /// Starts the actor. The first shell is its initial one and the others are registered on it.
  pub(crate) fn start(sync_processing_limit: u32, workers: usize, input_buffer_max: u32) -> Self {
    let executor = StepExecutor::default();
    let mut system = StepExecutor::system("HostedIsland", &[(STEPPED, &executor)]);
    let ran = Arc::new(Mutex::new(Vec::new()));
    let callbacks = Workers::default();
    let left: Vec<Arc<Mutex<usize>>> = (0..workers).map(|_| Arc::default()).collect();
    let mut shells = Vec::new();
    for (worker, left) in left.iter().enumerate() {
      let interpreter = Loop { worker, left: Arc::clone(left), ran: Arc::clone(&ran) }.interpreter(&callbacks);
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
    Self { system, executor, actor, workers: callbacks, sent: vec![0; workers], left, ran, turn }
  }

  /// Sends one callback from outside the actor to the first of `workers`. It sends the next worker
  /// the same order from the inside. Each of them takes `callbacks` callbacks, and then the
  /// interpreter events that the first one caused.
  pub(crate) fn send(&mut self, workers: &[usize], callbacks: usize, events: usize) {
    let (first, then) = workers.split_first().expect("a worker");
    for worker in workers {
      self.sent[*worker] += callbacks + events;
    }
    let first = self.workers.lock().unwrap()[*first].clone();
    first.invoke(Order { then: then.to_vec(), callbacks, events });
  }

  /// Takes one turn, and returns the workers in the order in which their callbacks and events ran.
  pub(crate) fn take_turn(&mut self) -> Vec<usize> {
    let before = self.ran.lock().unwrap().len();
    assert!(self.executor.step(), "a message waits for the actor");
    self.ran.lock().unwrap()[before..].to_vec()
  }

  /// Returns how many callbacks and events of `worker` still wait.
  pub(crate) fn pending(&self, worker: usize) -> usize {
    if self.workers.lock().unwrap()[worker].phase() == AsyncCallbackPhase::Stopped {
      return 0;
    }
    self.sent[worker] - self.ran.lock().unwrap().iter().filter(|ran| **ran == worker).count()
  }

  /// Returns how many interpreter events the callbacks of `worker` caused that did not run yet.
  pub(crate) fn events_left(&self, worker: usize) -> usize {
    *self.left[worker].lock().unwrap()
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
