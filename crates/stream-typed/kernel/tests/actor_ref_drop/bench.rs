// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Builds real sources and sinks of `ActorSource` and `ActorSink`, and lets them go in every way.

use std::{
  collections::BTreeSet,
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{actor::ClassicActorSystemProvider, drop_one_by_one::DropOneByOne};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  interpreter::GraphInterpreter,
  operators::OverflowStrategy,
  shape::OutletId,
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphSourceProbe, InterpreterTestEvent};
use fraktor_stream_typed_kernel::{actor_sink::ActorSink, actor_source::ActorSource};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};
use serde::Deserialize;

use super::brittle::{Bombs, BrittleError, Capture, Value, DONE, DROP_PANIC, FAIL, FUNCTION_PANIC};
use crate::dsl_graph::connect;

const OWNER_PANIC: &str = "the owner of the blueprint panics (expected)";
const REFUSAL: &str = "Backpressure overflowStrategy not supported";
const ACK: &str = "ack";
const LIMIT: usize = 10_000;
const OUT: OutletId = OutletId::new(0);

/// The builder under test.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Builder {
  PlainSource,
  AckSource,
  PlainSink,
  AckSink,
}

impl Builder {
  /// What the builder takes from the user.
  pub(crate) const fn captures(self) -> &'static [Capture] {
    match self {
      | Self::PlainSource => &[Capture::CompletionMatcher, Capture::FailureMatcher],
      | Self::AckSource => &[Capture::AckMessage, Capture::CompletionMatcher, Capture::FailureMatcher],
      | Self::PlainSink => &[Capture::CompleteMessage, Capture::FailureFunction],
      | Self::AckSink => &[
        Capture::MessageAdapter,
        Capture::InitFunction,
        Capture::ExpectedAck,
        Capture::CompleteMessage,
        Capture::FailureFunction,
      ],
    }
  }
}

/// How the last owner lets the values of the user go.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Way {
  /// The builder refuses its arguments.
  Refused,
  /// Nobody runs the blueprint.
  Discarded,
  /// A panic of the owner unwinds through the blueprint.
  Unwound,
  /// The stream completes, and its stage was the last owner.
  Completed,
  /// A function of the user panics while the stage handles a value.
  FunctionFails,
}

/// What the one who waits for the blueprint or for the stream hears.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Told {
  Nothing,
  Refusal,
  OwnerPanic,
  FunctionPanic,
  DropPanic,
}

impl Told {
  fn of(text: &str) -> Self {
    [
      (REFUSAL, Self::Refusal),
      (OWNER_PANIC, Self::OwnerPanic),
      (FUNCTION_PANIC, Self::FunctionPanic),
      (DROP_PANIC, Self::DropPanic),
    ]
    .into_iter()
    .find_map(|(known, told)| text.contains(known).then_some(told))
    .unwrap_or_else(|| panic!("nobody expects `{text}`"))
  }
}

/// What has come of the values of the user. The fields have the names of the model.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
pub(crate) struct Shown {
  pub(crate) told: Told,
  pub(crate) dropped: BTreeSet<Capture>,
}

impl Shown {
  pub(crate) const UNTOLD: Self = Self { told: Told::Nothing, dropped: BTreeSet::new() };
}

type Log = Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>;

enum Blueprint {
  Source(Source<Value, ActorRef<Value>>),
  Sink(Sink<Value, NotUsed>),
}

/// The actor system of the streams.
pub(crate) struct Bench {
  kit: ActorTestKit,
  supervisor: StreamSupervisor,
}

impl Drop for Bench {
  fn drop(&mut self) {
    self.kit.shutdown_test_kit();
  }
}

impl Bench {
  pub(crate) fn new() -> Self {
    let kit = ActorTestKit::new("ActorRefDrop");
    let supervisor = StreamSupervisor::start(kit.system().classic_system()).expect("supervisor");
    Self { kit, supervisor }
  }

  /// Lets a blueprint of `builder` go on `way`. The drops of the values in `armed` panic.
  pub(crate) fn let_go(&self, builder: Builder, way: Way, armed: BTreeSet<Capture>) -> Shown {
    let target = self.kit.create_test_probe::<Value>();
    Case { supervisor: &self.supervisor, target, raised: Arc::default(), bombs: Bombs::new(armed) }.let_go(builder, way)
  }
}

/// One blueprint, and what its values and functions have done.
struct Case<'a> {
  supervisor: &'a StreamSupervisor,
  target: TestProbe<Value>,
  /// Whether a function of the user has panicked.
  raised: Arc<AtomicBool>,
  bombs: Bombs,
}

impl Case<'_> {
  fn let_go(&self, builder: Builder, way: Way) -> Shown {
    let outcome = catch_unwind(AssertUnwindSafe(|| match way {
      | Way::Refused => {
        drop(self.plain_source(OverflowStrategy::Backpressure));
        None
      },
      | Way::Discarded => {
        drop(self.build(builder));
        None
      },
      | Way::Unwound => {
        let _blueprint = self.build(builder);
        panic!("{OWNER_PANIC}")
      },
      | Way::Completed => self.run(self.build(builder), Value::new(DONE), None),
      | Way::FunctionFails => {
        let handled = self.bombs.of(Capture::Handled);
        let blueprint = self.build(builder);
        if builder == Builder::PlainSink {
          self.run(blueprint, Value::new(FAIL), Some(StreamError::from_error(BrittleError(handled))))
        } else {
          self.run(blueprint, Value::with(FAIL, handled), None)
        }
      },
    }));
    let told = match outcome {
      | Ok(None) => Told::Nothing,
      | Ok(Some(error)) => Told::of(&error.to_string()),
      | Err(payload) => Told::of(&StreamError::from_panic_payload(payload).to_string()),
    };
    Shown { told, dropped: self.bombs.take_dropped() }
  }

  fn build(&self, builder: Builder) -> Blueprint {
    match builder {
      | Builder::PlainSource => Blueprint::Source(self.plain_source(OverflowStrategy::Fail)),
      | Builder::AckSource => Blueprint::Source(self.ack_source()),
      | Builder::PlainSink => Blueprint::Sink(ActorSink::actor_ref(
        self.target.actor_ref().clone(),
        Value::with(DONE, self.bombs.of(Capture::CompleteMessage)),
        self.failure_function(),
      )),
      | Builder::AckSink => Blueprint::Sink(self.ack_sink()),
    }
  }

  fn plain_source(&self, overflow: OverflowStrategy) -> Source<Value, ActorRef<Value>> {
    let completion = self.bombs.of(Capture::CompletionMatcher);
    let completes = move |value: &Value| {
      completion.stay();
      value.word == DONE
    };
    ActorSource::actor_ref(completes, self.failure_matcher(), 4, overflow)
  }

  fn ack_source(&self) -> Source<Value, ActorRef<Value>> {
    let ack = Value::with(ACK, self.bombs.of(Capture::AckMessage));
    let completion = self.bombs.of(Capture::CompletionMatcher);
    let completes = move |value: &Value| {
      completion.stay();
      (value.word == DONE).then_some(CompletionStrategy::Immediately)
    };
    let target = self.target.actor_ref().clone();
    ActorSource::actor_ref_with_backpressure(target, ack, completes, self.failure_matcher())
  }

  fn ack_sink(&self) -> Sink<Value, NotUsed> {
    let (adapter, init) = (self.bombs.of(Capture::MessageAdapter), self.bombs.of(Capture::InitFunction));
    ActorSink::actor_ref_with_backpressure(
      self.target.actor_ref().clone(),
      move |_acks: ActorRef<Value>, element| {
        adapter.stay();
        element
      },
      move |acks| {
        init.stay();
        Value::init(acks)
      },
      Some(Value::with(ACK, self.bombs.of(Capture::ExpectedAck))),
      Value::with(DONE, self.bombs.of(Capture::CompleteMessage)),
      self.failure_function(),
    )
  }

  fn failure_matcher(&self) -> impl Fn(&Value) -> Option<StreamError> + Send + Sync + 'static {
    let bomb = self.bombs.of(Capture::FailureMatcher);
    move |value| {
      bomb.stay();
      assert!(value.word != FAIL, "{FUNCTION_PANIC}");
      None
    }
  }

  fn failure_function(&self) -> impl Fn(StreamError) -> Value + Send + Sync + 'static {
    let (bomb, raised) = (self.bombs.of(Capture::FailureFunction), Arc::clone(&self.raised));
    move |error| {
      bomb.stay();
      if error.to_string() == FAIL {
        raised.store(true, Ordering::SeqCst);
        panic!("{FUNCTION_PANIC}");
      }
      Value::new("failed")
    }
  }

  /// Runs a stream until `message`, or the `failure` of the upstream, ends it. Returns what it ends with.
  fn run(&self, blueprint: Blueprint, message: Value, failure: Option<StreamError>) -> Option<StreamError> {
    let log = Log::default();
    match blueprint {
      | Blueprint::Source(source) => {
        let sink = Sink::from_graph(GraphFragment::from_stage(GraphSinkProbe::<Value>::new("down", Arc::clone(&log))));
        let (graph, actor, _) = connect(self.supervisor, &source, &sink).expect("the graph materializes");
        // The stage is the last owner from here on.
        drop(source);
        self.end(graph, |_| actor.tell(message), || ());
      },
      | Blueprint::Sink(sink) => {
        let probe = GraphSourceProbe::<Value>::new("up", Arc::clone(&log));
        let source: Source<Value> = Source::from_graph(GraphFragment::from_stage(probe));
        let (graph, ..) = connect(self.supervisor, &source, &sink).expect("the graph materializes");
        drop(sink);
        let completes = failure.is_none() && message.word == DONE;
        let signal = |graph: &mut GraphInterpreter| {
          if let Some(error) = failure {
            graph.with_stage_context(0, |cx| cx.fail(OUT, error));
          } else if completes {
            graph.with_stage_context(0, |cx| cx.complete(OUT));
          } else {
            self.target.receive_message().acks.expect("the init message").tell(message);
          }
        };
        // Until the target has the last message, an actor on the way to it is an owner as well.
        self.end(graph, signal, || while completes && self.target.receive_message().word != DONE {});
      },
    }
    // A sink whose upstream has failed has nobody left to tell. Its stage ends with the panic alone.
    let raised = self.raised.load(Ordering::SeqCst).then(|| StreamError::from_message(FUNCTION_PANIC));
    let error = log.lock().expect("log").iter().find_map(|event| match event {
      | InterpreterTestEvent::OnError(_, error) | InterpreterTestEvent::Cancel(_, Some(error)) => Some(error.clone()),
      | _ => None,
    });
    error.or(raised)
  }

  /// Starts `graph`, lets `signal` end it, waits until `settled`, and drops it.
  fn end(&self, mut graph: GraphInterpreter, signal: impl FnOnce(&mut GraphInterpreter), settled: impl FnOnce()) {
    graph.init();
    self.pump(&mut graph);
    signal(&mut graph);
    let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(5));
    while !graph.is_completed() {
      assert!(Instant::now() < deadline, "the stream does not end");
      self.pump(&mut graph);
      thread::yield_now();
    }
    graph.finish();
    self.pump(&mut graph);
    settled();
    drop(graph);
  }

  fn pump(&self, graph: &mut GraphInterpreter) {
    while {
      self.supervisor.system().run_until_idle();
      graph.run_async_inputs(usize::MAX, LIMIT) > 0 || graph.execute(LIMIT) > 0
    } {}
  }
}
