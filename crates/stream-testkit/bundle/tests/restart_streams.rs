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

//! What the cases of `RestartSpec.scala` share: the settings, the streams that the operators wrap, and
//! the log of the restarts.

use std::{
  any::Any,
  collections::VecDeque,
  error::Error,
  fmt,
  sync::{Arc, Condvar, Mutex, MutexGuard},
  thread::sleep,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::logging::{Info, LogEvent, LogLevel, Warning},
  event::EventClass,
};
use fraktor_stream_kernel::kernel::{
  async_time::restart::{RestartLogSettings, RestartSettings},
  attributes::{Attribute, Attributes},
  boundary::Publisher,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  flow_control::monitor::WatchTerminationFlow,
  graph_ops::{GraphFlow, GraphFragment, GraphStage},
  operators::MapStage,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{PublisherEvent, TestPublisher, TestSubscriber};

use crate::{
  stream_system::StreamSystem,
  stream_test_kit_spec::dilated,
  test_actor::{End, FutureDone, TellEnd},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

pub(crate) const SHORT_MIN_BACKOFF: Duration = Duration::from_millis(200);
/// `pekko.test.single-expect-default`.
const WAIT: Duration = Duration::from_secs(10);

pub(crate) fn min_backoff() -> Duration {
  dilated(Duration::from_secs(1))
}

const fn log_settings() -> RestartLogSettings {
  RestartLogSettings::new(LogLevel::Info).with_critical_log_level(LogLevel::Warning, 2)
}

/// `shortRestartSettings`
pub(crate) fn short_settings() -> RestartSettings {
  RestartSettings::new(SHORT_MIN_BACKOFF, Duration::from_millis(300), 0.0).with_log_settings(log_settings())
}

/// `restartSettings`
pub(crate) fn settings() -> RestartSettings {
  RestartSettings::new(min_backoff(), dilated(Duration::from_secs(3)), 0.0).with_log_settings(log_settings())
}

/// The error of the tests, which an operator hands on as it is.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Te(pub(crate) &'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

/// `RestartSettings.restartOn` of the cases in which the stream fails.
pub(crate) fn all_but_failed(error: &StreamError) -> bool {
  error.downcast_ref::<Te>() != Some(&Te("failed"))
}

#[derive(Default)]
struct State {
  made: usize,
  heard: VecDeque<String>,
  orders: VecDeque<&'static str>,
  newest: Option<AsyncCallback<()>>,
  attributes: Option<Attributes>,
  ends: Vec<TellEnd>,
}

/// The streams that an operator wraps, seen from the test, which hears what goes in and orders what
/// comes out. An order waits for the next stream if none runs, as in the `BroadcastHub` of the
/// original.
#[derive(Clone, Default)]
pub(crate) struct Wrapped(Arc<(Mutex<State>, Condvar)>);

impl Wrapped {
  fn state(&self) -> MutexGuard<'_, State> {
    self.0 .0.lock().expect("state")
  }

  /// How often the factory was called.
  pub(crate) fn made(&self) -> usize {
    self.state().made
  }

  fn tell(&self, word: &str) {
    self.state().heard.push_back(word.to_owned());
    self.0 .1.notify_all();
  }

  /// `future.onComplete`: the callback tells the word that `word` gives for the end.
  ///
  /// The state keeps the callback, so the callback holds the state only weakly.
  fn tell_end_of(&self, future: impl FutureDone, word: fn(End) -> Option<&'static str>) {
    let state = Arc::downgrade(&self.0);
    let end = TellEnd::new(future, move |end| {
      if let (Some(word), Some(state)) = (end.map_or(Some("woken too early"), word), state.upgrade()) {
        Self(state).tell(word);
      }
    });
    self.state().ends.push(end);
  }

  fn next_heard(&self, max: Duration) -> Option<String> {
    let (mut state, _) =
      self.0 .1.wait_timeout_while(self.state(), max, |state| state.heard.is_empty()).expect("state");
    state.heard.pop_front()
  }

  pub(crate) fn hears(&self, word: &str) {
    assert_eq!(self.next_heard(dilated(WAIT)).as_deref(), Some(word));
  }

  pub(crate) fn hears_both(&self, words: [&str; 2]) {
    let mut heard = [(); 2].map(|()| self.next_heard(dilated(WAIT)).expect("a word"));
    heard.sort_unstable();
    assert_eq!(heard, words);
  }

  pub(crate) fn hears_nothing(&self, during: Duration) {
    assert_eq!(self.next_heard(during), None);
  }

  /// Lets the wrapped stream emit `word`. The wrapped flow completes at "complete" and fails at "error".
  pub(crate) fn emits(&self, word: &'static str) {
    self.state().orders.push_back(word);
    let newest = self.state().newest.clone();
    if let Some(newest) = newest {
      newest.invoke(());
    }
  }

  /// The attributes that the wrapped stage was created with.
  pub(crate) fn attributes(&self) -> Attributes {
    let missing = |state: &mut State| state.attributes.is_none();
    let (state, _) = self.0 .1.wait_timeout_while(self.state(), dilated(WAIT), missing).expect("state");
    state.attributes.clone().expect("a wrapped stage")
  }

  fn stage<S>(&self, ports: (usize, usize), shape: fn(usize) -> S) -> WrappedStage<S> {
    WrappedStage { wrapped: self.clone(), ports, shape }
  }

  /// A source that never completes and emits only what is ordered.
  fn ordered(&self) -> Source<&'static str> {
    Source::from_graph(GraphFragment::from_stage(self.stage((0, 1), |stage| Outlet::new(stage, 0))))
  }

  /// `source.watchTermination((_, term) => term.foreach(_ => ref ! "out complete"))`.
  fn watched(&self, source: Source<&'static str>) -> Source<&'static str> {
    let wrapped = self.clone();
    source
      .via_mat(Flow::from_graph(GraphFlow::from_flow_stage(WatchTerminationFlow::new())), Keep::right)
      .map_materialized_value(move |term| {
        wrapped.tell_end_of(term, |end| end.is_ok().then_some("out complete"));
        NotUsed
      })
  }

  /// A source that emits only what is ordered, and tells its end (`RestartSpec.scala:201-206`).
  pub(crate) fn source(&self) -> Source<&'static str> {
    self.state().made += 1;
    self.watched(self.ordered())
  }

  /// A source of `elements` that fails with `Te("failed")` if `fails`, and completes otherwise.
  pub(crate) fn source_of(&self, elements: &[&'static str], fails: bool) -> Source<&'static str> {
    self.state().made += 1;
    if fails {
      Source::from_vec_then_fail(elements.to_vec(), StreamError::from_error(Te("failed")))
    } else {
      Source::from_vec(elements.to_vec())
    }
  }

  /// A sink that cancels after "cancel" and fails at "fail".
  pub(crate) fn sink(&self) -> Sink<&'static str, NotUsed> {
    self.state().made += 1;
    Sink::from_graph(GraphFragment::from_stage(self.stage((1, 0), |stage| Inlet::new(stage, 0))))
  }

  /// The flow of `setupFlow` (`RestartSpec.scala:697-721`): its input cancels at "cancel", and its output does not
  /// depend on it (`Flow.fromSinkAndSource`). The callbacks of both futures tell the ends.
  pub(crate) fn flow(&self) -> Flow<&'static str, &'static str, NotUsed> {
    self.state().made += 1;
    let (hears, ends) = (self.clone(), self.clone());
    let foreach = Sink::foreach(move |word: &'static str| hears.tell(word)).map_materialized_value(move |end| {
      ends.tell_end_of(end, |end| Some(if end.is_ok() { "in complete" } else { "in error" }));
      NotUsed
    });
    let words = Flow::from_function(|word: &'static str| word).take_while(|word| *word != "cancel", false);
    let orders = self.ordered().take_while(|word| *word != "complete", false);
    let orders = orders.via_stage(MapStage::try_new(|word| if word == "error" { Err(Te("error")) } else { Ok(word) }));
    Flow::from_sink_and_source_mat(words.to_mat(foreach, Keep::left), self.watched(orders), Keep::left)
  }

  fn carry_out(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if !cx.is_available_out(OUT) {
      return Ok(());
    }
    let order = self.state().orders.pop_front();
    order.map_or(Ok(()), |word| cx.push(OUT, word).map_err(StreamError::from_protocol))
  }
}

struct WrappedStage<S> {
  wrapped: Wrapped,
  ports: (usize, usize),
  shape: fn(usize) -> S,
}

struct Input(Wrapped);

impl InHandler for Input {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let word: &'static str = cx.grab(IN)?;
    match word {
      | "fail" => cx.fail_stage(StreamError::from_error(Te("failed"))),
      | "cancel" => {
        self.0.tell("cancel");
        cx.cancel(IN, None);
      },
      | word => {
        self.0.tell(word);
        cx.pull(IN).map_err(StreamError::from_protocol)?;
      },
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.tell("in complete");
    Ok(())
  }
}

struct Output(Wrapped);

impl OutHandler for Output {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.carry_out(cx)
  }
}

impl<S: 'static> GraphStage for WrappedStage<S> {
  type Mat = NotUsed;
  type Shape = S;

  fn inlet_count(&self) -> usize {
    self.ports.0
  }

  fn outlet_count(&self) -> usize {
    self.ports.1
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    if self.ports.0 > 0 {
      logic.set_in_handler(0, Box::new(Input(self.wrapped.clone())));
      logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    }
    if self.ports.1 > 0 {
      logic.set_out_handler(0, Box::new(Output(self.wrapped.clone())));
    }
    let wrapped = self.wrapped.clone();
    let orders = logic.async_callback(move |cx, ()| wrapped.carry_out(cx));
    let mut state = self.wrapped.state();
    state.newest = Some(orders);
    state.attributes = Some(cx.inherited().clone());
    drop(state);
    self.wrapped.0 .1.notify_all();
    Ok((logic, NotUsed))
  }
}

/// `TestSource`
pub(crate) fn test_source() -> (Arc<TestPublisher<&'static str>>, Source<&'static str>) {
  let probe = TestPublisher::probe();
  let publisher: Arc<dyn Publisher<&'static str>> = probe.clone();
  (probe, Source::from_publisher(publisher))
}

pub(crate) fn expect_cancellation(probe: &TestPublisher<&'static str>) {
  while !matches!(probe.expect_event(), PublisherEvent::CancelSubscription) {}
}

/// `requestNext(max)`. Upstream does not dilate this `max` (`StreamTestKit.scala:478-485`), but the
/// probe dilates the wait, so the element must also have come within `max` itself.
pub(crate) fn request_next_within(probe: &TestSubscriber<&'static str>, max: Duration, word: &str) {
  probe.request(1);
  let asked = Instant::now();
  probe.expect_next_with_timeout_pf(max, |element| (*element == word).then_some(()));
  let waited = asked.elapsed();
  assert!(waited <= max, "expected {word} within {max:?}, but it took {waited:?}");
}

pub(crate) fn request_next(probe: &TestSubscriber<&'static str>, word: &str) {
  request_next_within(probe, dilated(WAIT), word);
}

/// The attribute that the operator hands on to the stream it wraps (`WhateverAttribute`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Whatever(pub(crate) &'static str);

impl Attribute for Whatever {
  fn as_any(&self) -> &dyn Any {
    self
  }
}

/// The texts that a system logs at the levels `Info` and `Warning`.
pub(crate) struct RestartLogs(Arc<Mutex<Vec<(LogLevel, String)>>>);

impl RestartLogs {
  pub(crate) fn attach(streams: &mut StreamSystem) -> Self {
    let system = streams.actors();
    let logs: Arc<Mutex<Vec<(LogLevel, String)>>> = Arc::default();
    let sink = logs.clone();
    let listener = system.function_ref("restartLogs", move |_sender, message| {
      let info = message.downcast_ref::<Info>().and_then(LogEvent::message).map(|text| (LogLevel::Info, text));
      let warning = message.downcast_ref::<Warning>().and_then(LogEvent::message);
      let (level, text) = info.or_else(|| warning.map(|text| (LogLevel::Warning, text))).expect("a log");
      sink.lock().expect("logs").push((level, text.to_string()));
    });
    let events = system.event_stream();
    events.set_log_level(LogLevel::Info);
    for class in [EventClass::of::<Info>(), EventClass::of::<Warning>()] {
      events.subscribe(Some(listener.clone()), class);
    }
    Self(logs)
  }

  /// `EventFilter(start = start, occurrences = times).intercept`
  pub(crate) fn hold(&self, streams: &mut StreamSystem, level: LogLevel, start: &str, times: usize) {
    let deadline = Instant::now() + dilated(WAIT);
    loop {
      streams.actors().run_until_idle();
      let logs = self.0.lock().expect("logs").clone();
      let found = logs.iter().filter(|(at, text)| *at == level && text.starts_with(start)).count();
      if found == times {
        return;
      }
      assert!(found < times && Instant::now() < deadline, "{found} instead of {times} times `{start}` in {logs:?}");
      sleep(dilated(Duration::from_millis(2)));
    }
  }
}
