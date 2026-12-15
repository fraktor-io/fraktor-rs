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

//! Reactive Streams behaviour of the `Source::via_stage` bridge that hosts `Source::log` (#256).

extern crate fraktor_actor;

#[allow(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  error, fmt,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogEvent, LogLevel, Warning},
  },
  event::EventClass,
};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, LogLevelsAttribute},
  boundary::{Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  stage::CancellationStrategy,
};
use support::{TestSystem, TestTime};

#[derive(Debug, Clone, PartialEq)]
enum Signal {
  Subscribe,
  Next(i32),
  Error(String),
  Complete,
}

/// Records every signal in order; requests `initial` on subscribe and keeps the subscription.
struct Recorder {
  signals: Arc<Mutex<Vec<Signal>>>,
  initial: i64,
  subscription: Arc<Mutex<Option<Arc<dyn Subscription>>>>,
}

impl Recorder {
  fn new(initial: i64) -> (Arc<Self>, Arc<Mutex<Vec<Signal>>>) {
    let signals = Arc::new(Mutex::new(Vec::new()));
    let recorder = Arc::new(Self { signals: signals.clone(), initial, subscription: Arc::new(Mutex::new(None)) });
    (recorder, signals)
  }
}

impl Subscriber<i32> for Recorder {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    self.signals.lock().expect("signals").push(Signal::Subscribe);
    *self.subscription.lock().expect("subscription") = Some(subscription.clone());
    subscription.request(self.initial);
  }

  fn on_next(&self, element: i32) {
    self.signals.lock().expect("signals").push(Signal::Next(element));
  }

  fn on_error(&self, error: StreamError) {
    self.signals.lock().expect("signals").push(Signal::Error(error.to_string()));
  }

  fn on_complete(&self) {
    self.signals.lock().expect("signals").push(Signal::Complete);
  }
}

/// Emits `1..=limit` synchronously as demand arrives, then completes; records how many it emitted
/// when the subscriber saw its first element.
struct CountingPublisher {
  limit: i32,
  emitted: Arc<AtomicUsize>,
  over_deliver: bool,
}

struct CountingSubscription {
  subscriber: Arc<dyn Subscriber<i32>>,
  state: Mutex<(i32, bool)>,
  limit: i32,
  emitted: Arc<AtomicUsize>,
  over_deliver: bool,
}

impl Subscription for CountingSubscription {
  fn request(&self, n: i64) {
    let burst = if self.over_deliver { n.saturating_add(1) } else { n };
    for _ in 0..burst {
      let next = {
        let mut state = self.state.lock().expect("state");
        if state.1 {
          return;
        }
        if state.0 >= self.limit {
          state.1 = true;
          None
        } else {
          state.0 += 1;
          Some(state.0)
        }
      };
      match next {
        | Some(value) => {
          self.emitted.fetch_add(1, Ordering::SeqCst);
          self.subscriber.on_next(value);
        },
        | None => {
          self.subscriber.on_complete();
          return;
        },
      }
    }
  }

  fn cancel(&self) {
    self.state.lock().expect("state").1 = true;
  }
}

impl Publisher<i32> for CountingPublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) {
    let subscription = Arc::new(CountingSubscription {
      subscriber: subscriber.clone(),
      state: Mutex::new((0, false)),
      limit: self.limit,
      emitted: self.emitted.clone(),
      over_deliver: self.over_deliver,
    });
    subscriber.on_subscribe(subscription);
  }
}

#[derive(Debug)]
struct TestException;

impl fmt::Display for TestException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Boom!")
  }
}

impl error::Error for TestException {}

fn setup(name: &str) -> (ActorSystem, StreamMaterializer) {
  let (system, supervisor) = TestSystem::start(name);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, materializer)
}

fn run(source: Source<i32>, materializer: &StreamMaterializer, initial: i64) -> Arc<Mutex<Vec<Signal>>> {
  let (recorder, signals) = Recorder::new(initial);
  let () = source.run_with(&Sink::from_subscriber(recorder), materializer);
  signals
}

#[test]
fn delivers_elements_while_a_synchronous_upstream_keeps_emitting() {
  let (_system, mat) = setup("SourceViaStageBridge-1");
  let emitted = Arc::new(AtomicUsize::new(0));
  let emitted_at_first_next = Arc::new(AtomicUsize::new(usize::MAX));
  let publisher = Arc::new(CountingPublisher { limit: 1_000, emitted: emitted.clone(), over_deliver: false });
  let probe = emitted.clone();
  let first = emitted_at_first_next.clone();
  struct FirstNext {
    emitted: Arc<AtomicUsize>,
    first: Arc<AtomicUsize>,
  }
  impl Subscriber<i32> for FirstNext {
    fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
      subscription.request(i64::MAX);
    }

    fn on_next(&self, _element: i32) {
      let _first = self.first.compare_exchange(
        usize::MAX,
        self.emitted.load(Ordering::SeqCst),
        Ordering::SeqCst,
        Ordering::SeqCst,
      );
    }

    fn on_error(&self, _error: StreamError) {}

    fn on_complete(&self) {}
  }
  let () = Source::from_publisher(publisher)
    .log("bridge")
    .run_with(&Sink::from_subscriber(Arc::new(FirstNext { emitted: probe, first })), &mat);
  let at_first = emitted_at_first_next.load(Ordering::SeqCst);
  assert!(at_first <= 2, "the first element reached downstream only after {at_first} upstream elements");
}

#[test]
fn subscribes_downstream_before_an_immediate_upstream_failure() {
  let (_system, mat) = setup("SourceViaStageBridge-2");
  let signals = run(Source::failed(StreamError::from_error(TestException)).log("bridge"), &mat, 1);
  assert_eq!(*signals.lock().expect("signals"), vec![Signal::Subscribe, Signal::Error("Boom!".into())]);
}

#[test]
fn fails_a_non_positive_request_by_rule_3_9() {
  let (_system, mat) = setup("SourceViaStageBridge-3");
  let signals = run(Source::from_vec(vec![1, 2, 3]).log("bridge"), &mat, 0);
  let signals = signals.lock().expect("signals").clone();
  assert_eq!(signals.len(), 2, "{signals:?}");
  assert_eq!(signals[0], Signal::Subscribe);
  assert!(matches!(&signals[1], Signal::Error(msg) if msg.contains("rule 3.9")), "{signals:?}");
}

#[test]
fn fails_instead_of_completing_when_upstream_pushes_without_demand() {
  let (_system, mat) = setup("SourceViaStageBridge-4");
  let publisher = Arc::new(CountingPublisher { limit: 10, emitted: Arc::new(AtomicUsize::new(0)), over_deliver: true });
  let signals = run(Source::from_publisher(publisher).log("bridge"), &mat, 1);
  let signals = signals.lock().expect("signals").clone();
  assert!(!signals.contains(&Signal::Complete), "{signals:?}");
  assert!(matches!(signals.last(), Some(Signal::Error(_))), "{signals:?}");
}

#[test]
fn rejects_a_deferred_cancellation_it_cannot_time_after_subscribing() {
  let (_system, mat) = setup("SourceViaStageBridge-5");
  let deferred = Attributes::cancellation_strategy(CancellationStrategy::after_delay(
    Duration::from_secs(1),
    CancellationStrategy::CompleteStage,
  ));
  let signals = run(Source::from_vec(vec![1, 2]).log("bridge").with_attributes(deferred), &mat, 1);
  let signals = signals.lock().expect("signals").clone();
  assert_eq!(signals.len(), 2, "{signals:?}");
  assert_eq!(signals[0], Signal::Subscribe);
  assert!(matches!(&signals[1], Signal::Error(msg) if msg.contains("AfterDelay")), "{signals:?}");
}

#[test]
fn attributes_applied_after_log_override_the_upstream_ones() {
  let (mut system, mat) = setup("SourceViaStageBridge-6");
  let stream = system.event_stream();
  stream.set_log_level(LogLevel::Debug);
  let records = Arc::new(Mutex::new(Vec::<String>::new()));
  let sink = records.clone();
  let reference = system.function_ref("warningProbe", move |_sender, message| {
    if let Some(ev) = message.downcast_ref::<Warning>() {
      sink.lock().expect("records").push(ev.message().unwrap_or_default().to_string());
    }
  });
  stream.subscribe(Some(reference), EventClass::of::<Warning>());
  let off = LogLevelsAttribute::OFF;
  let () = Source::single(7)
    .with_attributes(Attributes::log_levels(off, off, off))
    .log("bridge")
    .with_attributes(Attributes::log_levels(LogLevel::Warning, LogLevel::Warning, LogLevel::Warning))
    .run_with(&Sink::from_subscriber(Recorder::new(i64::MAX).0), &mat);
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while records.lock().expect("records").len() < 2 && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  assert_eq!(*records.lock().expect("records"), vec!["[bridge] Element: 7", "[bridge] Upstream finished."]);
}

mod generic {
  #[derive(Debug)]
  pub(super) struct Inner;
}

#[derive(Debug)]
struct Wrapped<T>(T);

impl<T> fmt::Display for Wrapped<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("wrapped")
  }
}

impl<T: fmt::Debug> error::Error for Wrapped<T> {}

#[test]
fn simple_type_name_of_a_generic_error_drops_its_type_arguments() {
  let error = StreamError::from_error(Wrapped(generic::Inner));
  assert_eq!(error.simple_type_name(), "Wrapped");
}
