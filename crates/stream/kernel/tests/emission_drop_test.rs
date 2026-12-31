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

//! How an emission drops what it has not pushed yet (#3885).
//!
//! Not a port of a Pekko case, because Pekko has no destructors: it lets go of an `Emitting` handler and its
//! iterator without another call (`GraphStage.scala:1266-1270,1278-1382`). A second destructor that panics while
//! the first panic unwinds aborts the process, so each case runs in a process of its own.

extern crate fraktor_actor;

use std::{
  env,
  error::Error,
  fmt, iter,
  panic::panic_any,
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SOURCE: usize = 0;
const SINK: usize = 1;
const EVENTS: usize = 100;
const CHILD: &str = "FRAKTOR_TEST_EMISSION_DROP_CHILD";

type Outcome = Result<(), StreamError>;
type Suspend = fn(&mut StageContext<'_>, &dyn Fn() -> Bomb) -> Outcome;
type Counted = Box<dyn ExactSizeIterator<Item = String> + Send>;

/// Runs `case` of the test `name` in another process, which must not abort.
fn survives(name: &str, case: impl FnOnce()) {
  if env::var_os(CHILD).is_some() {
    return case();
  }
  let child = Command::new(env::current_exe().expect("the path of this test"))
    .args(["--exact", name, "--test-threads=1", "--nocapture"])
    .env(CHILD, "1")
    .output()
    .expect("run the child");
  let (stdout, stderr) = (String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
  assert!(child.status.success() && stdout.contains("1 passed"), "{}\n{stdout}\n{stderr}", child.status);
}

/// Counts itself and panics when it is dropped, also while another panic unwinds.
#[derive(Debug)]
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    panic!("bomb {}", self.0.fetch_add(1, Ordering::SeqCst));
  }
}

impl fmt::Display for Bomb {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("bomb")
  }
}

impl Error for Bomb {}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Outcome {
    Ok(())
  }

  fn on_downstream_finish(&mut self, _cx: &mut StageContext<'_>, _cause: Option<StreamError>) -> Outcome {
    Ok(())
  }
}

impl InHandler for Silent {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Outcome {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Outcome {
    Ok(())
  }
}

/// Notes the failures of its upstream, and panics after that if it `panics`.
struct Listener {
  heard: Arc<Mutex<Vec<String>>>,
  panics: bool,
}

impl InHandler for Listener {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Outcome {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Outcome {
    self.heard.lock().expect("the failures").push(error.to_string());
    assert!(!self.panics, "the handler");
    Ok(())
  }
}

/// `source ~> sink` without demand. Both stages outlive their ports.
struct Line {
  graph: GraphInterpreter,
  drops: Arc<AtomicUsize>,
}

impl Line {
  fn new() -> Self {
    Self::with_sink(Silent)
  }

  fn with_sink(handler: impl InHandler + 'static) -> Self {
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(Silent));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(handler));
    for stage in [&mut source, &mut sink] {
      stage.set_pre_start(|cx| {
        cx.set_keep_going(true);
        Ok(())
      });
    }
    let connection = Connection::new(Some((SOURCE, 0)), Some((SINK, 0)));
    let mut graph = GraphInterpreter::new(vec![source, sink], vec![connection]);
    graph.init();
    Self { graph, drops: Arc::default() }
  }

  fn bomb(&self) -> Bomb {
    Bomb(self.drops.clone())
  }

  fn bombs<const N: usize>(&self) -> [Bomb; N] {
    [(); N].map(|()| self.bomb())
  }

  /// Runs `act` in the source. A panic fails the source.
  fn source(&mut self, act: impl FnOnce(&mut StageContext<'_>) -> Outcome) {
    self.graph.invoke_stage_callback(SOURCE, act);
  }

  fn pull(&mut self) {
    self.graph.with_stage_context(SINK, |cx| cx.pull(IN).expect("an open port")).expect("the sink runs");
    self.graph.execute(EVENTS);
  }

  fn drops(&self) -> usize {
    self.drops.load(Ordering::SeqCst)
  }
}

fn emit(cx: &mut StageContext<'_>, elements: impl IntoIterator<Item = Bomb, IntoIter: Send + 'static>) -> Outcome {
  cx.emit_multiple(OUT, elements).map_err(StreamError::from_protocol)
}

fn holding(bomb: Bomb) -> impl FnOnce(&mut StageContext<'_>) -> Outcome + Send {
  move |_| {
    drop(bomb);
    Ok(())
  }
}

/// Five elements of a lazy iterator with a known length, which counts in `calls` how many it has created.
fn counted(calls: &Arc<AtomicUsize>) -> Counted {
  let calls = calls.clone();
  Box::new(vec!["element"; 5].into_iter().map(move |element| {
    calls.fetch_add(1, Ordering::SeqCst);
    element.to_string()
  }))
}

/// Ends at once and has elements behind that. Counts how often it is asked.
struct Unfused(Arc<AtomicUsize>);

impl Iterator for Unfused {
  type Item = u32;

  fn next(&mut self) -> Option<u32> {
    (self.0.fetch_add(1, Ordering::SeqCst) > 0).then_some(7)
  }
}

/// Ways to suspend one emission, each with the bombs in it. An iterator is dropped as a whole, so no more than one of
/// them waits in it.
const SUSPENSIONS: [(Suspend, usize); 3] = [
  (|cx, bomb| cx.emit_multiple_and_then(OUT, [bomb(), bomb()], holding(bomb())), 3),
  (|cx, bomb| cx.emit_multiple_and_then(OUT, vec![bomb(), bomb()], holding(bomb())), 3),
  (|cx, bomb| cx.emit_multiple_spliterator(OUT, vec![bomb()], holding(bomb())), 2),
];

fn every_element_goes(name: &str, end: fn(Line)) {
  survives(name, || {
    for (suspend, bombs) in SUSPENSIONS {
      let mut line = Line::new();
      let drops = line.drops.clone();
      line.source(|cx| suspend(cx, &|| Bomb(drops.clone())));
      assert_eq!(line.drops(), 0, "the emission waits");
      end(line);
      assert_eq!(drops.load(Ordering::SeqCst), bombs);
    }
  });
}

#[test]
fn every_element_of_one_emission_goes_with_a_finished_graph() {
  every_element_goes("every_element_of_one_emission_goes_with_a_finished_graph", |mut line| {
    line.graph.finish();
    assert_eq!(line.graph.stage(SOURCE).post_stop_count(), 1);
    assert!(line.graph.stage(SOURCE).post_stop_error_seen(), "the first panic fails the end of the stage");
  });
}

#[test]
fn every_element_of_one_emission_goes_with_a_dropped_graph() {
  every_element_goes("every_element_of_one_emission_goes_with_a_dropped_graph", drop);
}

#[test]
fn every_element_of_one_emission_goes_when_it_is_aborted() {
  every_element_goes("every_element_of_one_emission_goes_when_it_is_aborted", |mut line| {
    line.source(|cx| {
      cx.abort_emitting(OUT);
      Ok(())
    });
    assert!(line.graph.port_state(0).out_closed, "the first panic failed the stage");
  });
}

#[test]
fn every_element_of_one_emission_goes_when_the_outlet_fails() {
  every_element_goes("every_element_of_one_emission_goes_when_the_outlet_fails", |mut line| {
    line.source(|cx| {
      cx.fail(OUT, StreamError::from_message("failed"));
      Ok(())
    });
  });
}

/// The failure of the stage was reported, and the panics behind it do not reach the owner of the graph.
#[test]
fn every_element_of_one_emission_goes_when_the_stage_fails() {
  every_element_goes("every_element_of_one_emission_goes_when_the_stage_fails", |mut line| {
    line.source(|_| Err(StreamError::from_message("failed")));
    assert!(line.graph.port_state(0).out_closed);
    assert_eq!(line.graph.stage(SOURCE).post_stop_count(), 1, "the stage does not keep going");
  });
}

/// An emission on a closed outlet drops its elements at once.
#[test]
fn every_element_goes_when_the_outlet_is_closed() {
  survives("every_element_goes_when_the_outlet_is_closed", || {
    for (suspend, bombs) in SUSPENSIONS {
      let mut line = Line::new();
      let drops = line.drops.clone();
      line.source(|cx| {
        cx.complete(OUT);
        suspend(cx, &|| Bomb(drops.clone()))
      });
      assert_eq!(line.drops(), bombs);
    }
  });
}

/// The push that nobody takes drops the first element, and that panic unwinds past the others.
#[test]
fn every_element_goes_when_the_downstream_has_cancelled() {
  survives("every_element_goes_when_the_downstream_has_cancelled", || {
    for (suspend, bombs) in SUSPENSIONS {
      let mut line = Line::new();
      line.pull();
      line.graph.with_stage_context(SINK, |cx| cx.cancel(IN, None)).expect("the sink runs");
      let drops = line.drops.clone();
      line.source(|cx| {
        assert!(cx.is_available_out(OUT), "the source has not heard of the cancellation");
        suspend(cx, &|| Bomb(drops.clone()))
      });
      line.graph.finish();
      assert_eq!(line.drops(), bombs);
    }
  });
}

/// The panic of the iterator unwinds past the elements behind it.
#[test]
fn every_element_goes_when_the_iterator_panics() {
  survives("every_element_goes_when_the_iterator_panics", || {
    let mut line = Line::new();
    let [first, second, then] = line.bombs();
    let elements = vec![Some(first), None, Some(second)];
    let elements = elements.into_iter().map(|element| element.expect("no element"));
    line.source(|cx| cx.emit_multiple_and_then(OUT, elements, holding(then)));
    line.pull();
    assert!(line.graph.port_state(0).out_closed, "the panic failed the stage");
    assert_eq!(line.drops(), 2, "the first element is in the connection");
    line.graph.finish();
    assert_eq!(line.drops(), 3);
  });
}

/// The panic of `andThen` unwinds past the emissions that wait behind it.
#[test]
fn every_waiting_emission_goes_when_and_then_panics() {
  survives("every_waiting_emission_goes_when_and_then_panics", || {
    let mut line = Line::new();
    let elements: [Bomb; 2] = line.bombs();
    line.source(|cx| {
      cx.emit_and_then(OUT, 1_u32, |_| panic!("the user function"))?;
      emit(cx, elements)
    });
    line.pull();
    assert!(line.graph.port_state(0).out_closed, "the panic failed the stage");
    assert_eq!(line.drops(), 2);
  });
}

/// The emission that replaces others (`addFollowUp`, `GraphStage.scala:1314-1321`) goes behind their panic.
#[test]
fn every_element_goes_when_an_emission_replaces_others() {
  survives("every_element_goes_when_an_emission_replaces_others", || {
    let mut line = Line::new();
    let [second, third] = line.bombs();
    let added: [Bomb; 2] = line.bombs();
    line.source(|cx| {
      let emits_three = |cx: &mut StageContext<'_>| {
        cx.emit(OUT, 2_u32).map_err(StreamError::from_protocol)?;
        emit(cx, [second])?;
        emit(cx, [third])
      };
      cx.emit_and_then(OUT, 1_u32, emits_three)?;
      cx.emit(OUT, 3_u32).map_err(StreamError::from_protocol)
    });
    line.pull();
    assert_eq!(line.drops(), 0);
    line.source(|cx| emit(cx, added));
    line.graph.finish();
    assert_eq!(line.drops(), 4);
  });
}

/// The error of a stage goes behind what the stage has not emitted. Nobody else holds it, because the downstream has
/// cancelled.
#[test]
fn the_error_of_a_stage_goes_behind_its_elements() {
  survives("the_error_of_a_stage_goes_behind_its_elements", || {
    let mut line = Line::new();
    let (elements, error): ([Bomb; 2], _) = (line.bombs(), StreamError::from_error(line.bomb()));
    line.source(|cx| emit(cx, elements));
    line.graph.with_stage_context(SINK, |cx| cx.cancel(IN, None)).expect("the sink runs");
    line.source(|_| Err(error));
    assert_eq!(line.drops(), 3);
    assert_eq!(line.graph.stage(SOURCE).post_stop_count(), 1, "the stage does not keep going");
  });
}

/// The cause of a cancellation that comes behind the end of the upstream goes with the element that waits.
#[test]
fn the_cause_of_a_cancellation_goes_behind_the_element() {
  survives("the_cause_of_a_cancellation_goes_behind_the_element", || {
    let mut line = Line::new();
    line.pull();
    let (element, cause) = (line.bomb(), StreamError::from_error(line.bomb()));
    line.source(|cx| {
      cx.push(OUT, element).expect("demand");
      cx.complete(OUT);
      Ok(())
    });
    line.graph.invoke_stage_callback(SINK, |cx| {
      cx.cancel(IN, Some(cause));
      Ok(())
    });
    assert_eq!(line.drops(), 2);
    assert!(line.graph.port_state(0).in_closed);
    assert_eq!(line.graph.stage(SINK).post_stop_count(), 1, "the panic failed the stage");
  });
}

/// The handler hears of the failure of the upstream (`Reading.onUpstreamFailure`, `GraphStage.scala:1134-1137`), also
/// behind a reading whose elements panic.
#[test]
fn a_failure_reaches_the_handler_behind_a_reading() {
  survives("a_failure_reaches_the_handler_behind_a_reading", || {
    let heard = Arc::new(Mutex::new(vec![]));
    let mut line = Line::with_sink(Listener { heard: heard.clone(), panics: false });
    let (elements, error): ([Bomb; 2], _) = (line.bombs(), StreamError::from_error(line.bomb()));
    let read = |cx: &mut StageContext<'_>| cx.read_n(IN, 3, |_, _: Vec<Bomb>| Ok(()), |_, _| Ok(()));
    line.graph.with_stage_context(SINK, read).expect("the sink runs").expect("a reading");
    line.graph.execute(EVENTS);
    for element in elements {
      line.source(|cx| cx.push(OUT, element).map_err(StreamError::from_protocol));
      line.graph.execute(EVENTS);
    }
    line.source(|cx| {
      cx.fail(OUT, error);
      Ok(())
    });
    line.graph.execute(EVENTS);
    assert_eq!(*heard.lock().expect("the failures"), ["bomb"], "the handler heard of the failure once");
    assert_eq!(line.drops(), 3);
    assert_eq!(line.graph.stage(SINK).post_stop_count(), 1, "the panic failed the stage");
  });
}

/// Throws an error with a destructor that panics.
struct Throwing(Arc<AtomicUsize>);

impl Drop for Throwing {
  fn drop(&mut self) {
    panic_any(StreamError::from_error(Bomb(self.0.clone())));
  }
}

/// Fails the source of `source ~> reader ~> downstream` while the reader reads `element` and has a handler that
/// panics. Returns the failure that the downstream hears of.
fn failure_behind_a_reading<T: Send + 'static>(element: T) -> Vec<String> {
  let [reader_heard, heard] = [(); 2].map(|()| Arc::new(Mutex::new(vec![])));
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(Silent));
  let mut reader = StageLogic::new(vec![0], vec![1]);
  reader.set_in_handler(0, Box::new(Listener { heard: reader_heard.clone(), panics: true }));
  reader.set_out_handler(0, Box::new(Silent));
  reader.set_pre_start(|cx| cx.read_n(IN, 2, |_, _: Vec<T>| Ok(()), |_, _| Ok(())));
  let mut downstream = StageLogic::new(vec![1], vec![]);
  downstream.set_in_handler(0, Box::new(Listener { heard: heard.clone(), panics: false }));
  let connections = [0, 1].map(|stage| Connection::new(Some((stage, 0)), Some((stage + 1, 0))));
  let mut graph = GraphInterpreter::new(vec![source, reader, downstream], connections.into());
  graph.init();
  graph.execute(EVENTS);
  graph.with_stage_context(SOURCE, |cx| cx.push(OUT, element).expect("demand")).expect("the source runs");
  graph.execute(EVENTS);
  graph.with_stage_context(SOURCE, |cx| cx.fail(OUT, StreamError::from_message("failed"))).expect("the source runs");
  graph.execute(EVENTS);
  assert_eq!(*reader_heard.lock().expect("the failures"), ["failed"]);
  let heard = heard.lock().expect("the failures").clone();
  heard
}

/// The panic of the handler comes second, so it does not take the place of the panic of the element.
#[test]
fn the_first_failure_behind_a_reading_fails_the_stage() {
  survives("the_first_failure_behind_a_reading_fails_the_stage", || {
    assert_eq!(failure_behind_a_reading(Bomb(Arc::default())), ["bomb 0"]);
  });
}

/// The error that the element throws has a destructor that panics. It does not go while the handler unwinds.
#[test]
fn an_error_thrown_by_an_element_outlives_the_panic_of_the_handler() {
  survives("an_error_thrown_by_an_element_outlives_the_panic_of_the_handler", || {
    let drops = Arc::new(AtomicUsize::new(0));
    assert_eq!(failure_behind_a_reading(Throwing(drops.clone())), ["bomb"]);
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  });
}

/// An iterator that is not fused may go on behind its end. The end of the elements is the first `None`.
#[test]
fn an_iterator_is_not_asked_again_behind_its_end() {
  let emissions: [fn(&mut StageContext<'_>, Unfused) -> Outcome; 3] = [
    |cx, elements| cx.emit_multiple(OUT, elements).map_err(StreamError::from_protocol),
    |cx, elements| cx.emit_multiple_and_then(OUT, elements, |_| Ok(())),
    |cx, elements| cx.emit_multiple_spliterator(OUT, elements, |_| Ok(())),
  ];
  for emission in emissions {
    let calls = Arc::new(AtomicUsize::new(0));
    let mut line = Line::new();
    line.pull();
    line.source(|cx| {
      assert!(cx.is_available_out(OUT));
      emission(cx, Unfused(calls.clone()))
    });
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!line.graph.stage(SOURCE).emitting_state(0).pending_emit, "nothing waits");
  }
}

/// Pekko never advances the iterator of an emission that ends early (`GraphStage.scala:1192-1203,1266-1270`). The
/// functions of a lazy one see no element that nobody asked for.
#[test]
fn an_abandoned_iterator_is_not_asked_for_more_elements() {
  let suspensions: [fn(&mut StageContext<'_>, Counted) -> Outcome; 3] = [
    |cx, elements| cx.emit_multiple(OUT, elements).map_err(StreamError::from_protocol),
    |cx, elements| cx.emit_multiple_and_then(OUT, elements, |_| Ok(())),
    |cx, elements| cx.emit_multiple_spliterator(OUT, elements, |_| Ok(())),
  ];
  let ends: [fn(Line); 5] = [
    |mut line| line.graph.finish(),
    drop,
    |mut line| line.source(|_| Err(StreamError::from_message("failed"))),
    |mut line| {
      line.source(|cx| {
        cx.abort_emitting(OUT);
        Ok(())
      });
    },
    |mut line| {
      line.source(|cx| {
        cx.fail(OUT, StreamError::from_message("failed"));
        Ok(())
      });
    },
  ];
  for suspend in suspensions {
    for end in ends {
      for pulls in 0..3 {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut line = Line::new();
        line.source(|cx| suspend(cx, counted(&calls)));
        for _ in 0..pulls {
          line.pull();
        }
        let asked = calls.load(Ordering::SeqCst);
        assert!(asked <= pulls + 1, "at most one element waits for the next pull");
        end(line);
        assert_eq!(calls.load(Ordering::SeqCst), asked, "the end of the emission asked for elements");
      }
    }
  }
}

/// An emission on a closed outlet is over at once.
#[test]
fn a_closed_outlet_does_not_ask_the_iterator_for_the_rest() {
  let calls = Arc::new(AtomicUsize::new(0));
  let mut line = Line::new();
  line.source(|cx| {
    cx.complete(OUT);
    cx.emit_multiple(OUT, counted(&calls)).map_err(StreamError::from_protocol)
  });
  assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// An endless iterator does not keep the graph from finishing.
#[test]
fn an_endless_iterator_goes_with_a_finished_graph() {
  let mut line = Line::new();
  let elements = iter::repeat(String::from("element"));
  line.source(|cx| cx.emit_multiple(OUT, elements).map_err(StreamError::from_protocol));
  line.graph.finish();
  assert_eq!(line.graph.stage(SOURCE).post_stop_count(), 1);
}
