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

//! Port of `stream-tests/.../impl/fusing/KeepGoingStageSpec.scala` (#1886, #4040).
//!
//! The stream runs in an actor, and the test reaches the sink only through its async callback. `testActor` is one
//! channel, so a `PostStop` that comes too early shows up in the next expectation.

extern crate fraktor_actor;

use std::{
  sync::{
    mpsc::{channel, Receiver, RecvTimeoutError, Sender},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  operators::basic_sources_sinks::MaybePromise,
  shape::{Inlet, InletId},
  stage::{callback::AsyncCallback, InHandler, StageContext, StageLogic},
  traversal::Keep,
};

use super::{
  restart_streams::Te, stage_blueprint::StageBlueprint, stream_system::StreamSystem, stream_test_kit_spec::dilated,
};

const WAIT: Duration = Duration::from_secs(3);

enum PingCmd {
  Register(Sender<PingEvt>),
  Ping,
  CompleteStage,
  FailStage,
  Throw,
}

#[derive(Debug, PartialEq, Eq)]
enum PingEvt {
  Pong,
  PostStop,
  UpstreamCompleted,
  EndOfEventHandler,
}

/// The handle through which the test sends commands to a running [`pingable_sink`].
struct PingRef(AsyncCallback<PingCmd>);

impl PingRef {
  fn register(&self, probe: Sender<PingEvt>) {
    self.0.invoke(PingCmd::Register(probe));
  }

  fn ping(&self) {
    self.0.invoke(PingCmd::Ping);
  }

  fn stop(&self) {
    self.0.invoke(PingCmd::CompleteStage);
  }

  fn fail(&self) {
    self.0.invoke(PingCmd::FailStage);
  }

  fn throw_ex(&self) {
    self.0.invoke(PingCmd::Throw);
  }
}

/// `listener`, which the callback, the inlet handler and `postStop` of one stage share.
#[derive(Clone, Default)]
struct Listener(Arc<Mutex<Option<Sender<PingEvt>>>>);

impl Listener {
  fn register(&self, probe: Sender<PingEvt>) {
    *self.0.lock().expect("listener") = Some(probe);
  }

  fn tell(&self, event: PingEvt) {
    if let Some(probe) = &*self.0.lock().expect("listener") {
      probe.send(event).expect("the test actor lives");
    }
  }

  fn on_command(&self, cx: &mut StageContext<'_>, command: PingCmd) -> Result<(), StreamError> {
    match command {
      | PingCmd::Register(probe) => self.register(probe),
      | PingCmd::Ping => self.tell(PingEvt::Pong),
      | PingCmd::CompleteStage => {
        cx.complete_stage();
        self.tell(PingEvt::EndOfEventHandler);
      },
      | PingCmd::FailStage => {
        cx.fail_stage(StreamError::from_error(Te("test")));
        self.tell(PingEvt::EndOfEventHandler);
      },
      | PingCmd::Throw => {
        self.tell(PingEvt::EndOfEventHandler);
        return Err(StreamError::from_error(Te("test")));
      },
    }
    Ok(())
  }
}

impl InHandler for Listener {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  }

  /// Ignores the finish: the stage does not complete itself.
  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.tell(PingEvt::UpstreamCompleted);
    Ok(())
  }
}

/// `PingableSink`. Its materialized value receives the [`PingRef`] that `preStart` creates.
fn pingable_sink(keep_alive: bool) -> Sink<i32, Receiver<PingRef>> {
  let stage = StageBlueprint::new(
    (1, 0),
    |stage| Inlet::new(stage, 0),
    move |ins, outs, _| {
      let (promise, future) = channel();
      let listener = Listener::default();
      let mut logic = StageLogic::new(ins, outs);
      let commands = listener.clone();
      logic.set_pre_start(move |cx| {
        cx.set_keep_going(keep_alive);
        let callback = cx.async_callback(move |cx, command| commands.on_command(cx, command));
        promise
          .send(PingRef(callback))
          .map_err(|_| StreamError::from_message("the test dropped the materialized value"))
      });
      logic.set_in_handler(0, Box::new(listener.clone()));
      logic.set_post_stop(move || listener.tell(PingEvt::PostStop));
      Ok((logic, future))
    },
  );
  Sink::from_graph(GraphFragment::from_stage(stage))
}

/// A running `Source.maybe[Int].toMat(new PingableSink(keepAlive))(Keep.both)`, whose listener is `testActor`.
struct Running {
  maybe_promise: MaybePromise<i32>,
  pinger: PingRef,
  _system: StreamSystem,
  test_actor: Receiver<PingEvt>,
}

impl Running {
  fn start(keep_alive: bool) -> Self {
    let system = StreamSystem::start();
    let (maybe_promise, pinger_future) =
      Source::maybe().to_mat(pingable_sink(keep_alive), Keep::both).run(&system).expect("the stream runs");
    let pinger = pinger_future.recv_timeout(dilated(WAIT)).expect("preStart hands out the callback");
    let (probe, test_actor) = channel();
    pinger.register(probe);
    Self { maybe_promise, pinger, _system: system, test_actor }
  }

  /// `expectMsg(expected)`.
  #[track_caller]
  fn expect_msg(&self, expected: PingEvt) {
    assert_eq!(self.test_actor.recv_timeout(dilated(WAIT)), Ok(expected));
  }

  /// `expectNoMessage(200.millis)`.
  #[track_caller]
  fn expect_no_message(&self) {
    let message = self.test_actor.recv_timeout(dilated(Duration::from_millis(200)));
    assert_eq!(message, Err(RecvTimeoutError::Timeout));
  }

  #[track_caller]
  fn expect_two_pongs(&self) {
    for _ in 0..2 {
      self.pinger.ping();
      self.expect_msg(PingEvt::Pong);
    }
  }

  /// Closes the only port of the sink, whose callback answers before that.
  #[track_caller]
  fn complete_upstream(&self) {
    self.expect_two_pongs();
    assert!(self.maybe_promise.try_success(None));
    self.expect_msg(PingEvt::UpstreamCompleted);
  }

  /// The sink outlives its port: it does not stop, and its callback still answers.
  #[track_caller]
  fn expect_alive_without_ports(&self) {
    self.expect_no_message();
    self.expect_two_pongs();
  }

  /// `PostStop` must not be concurrent with the event handler, which `EndOfEventHandler` tests.
  #[track_caller]
  fn expect_stop_after_event_handler(&self) {
    self.expect_msg(PingEvt::EndOfEventHandler);
    self.expect_msg(PingEvt::PostStop);
  }
}

/// `KeepGoingStageSpec.scala:106-135`.
#[test]
fn still_be_alive_after_all_ports_have_been_closed_until_explicitly_closed() {
  let stream = Running::start(true);
  stream.complete_upstream();
  stream.expect_alive_without_ports();

  stream.pinger.stop();
  stream.expect_stop_after_event_handler();
}

/// `KeepGoingStageSpec.scala:137-166`.
#[test]
fn still_be_alive_after_all_ports_have_been_closed_until_explicitly_failed() {
  let stream = Running::start(true);
  stream.complete_upstream();
  stream.expect_alive_without_ports();

  stream.pinger.fail();
  stream.expect_stop_after_event_handler();
}

/// `KeepGoingStageSpec.scala:168-197`.
#[test]
fn still_be_alive_after_all_ports_have_been_closed_until_implicitly_failed_via_exception() {
  let stream = Running::start(true);
  stream.complete_upstream();
  stream.expect_alive_without_ports();

  stream.pinger.throw_ex();
  stream.expect_stop_after_event_handler();
}

/// `KeepGoingStageSpec.scala:199-216`.
#[test]
fn close_down_early_if_keep_alive_is_not_requested() {
  let stream = Running::start(false);
  stream.complete_upstream();
  stream.expect_msg(PingEvt::PostStop);
}
