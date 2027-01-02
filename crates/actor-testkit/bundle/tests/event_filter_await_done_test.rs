// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! An intercept waits for the count of its own filters and for nothing else (#4240).
//!
//! Pekko v2.0.0: `EventFilter.awaitDone` and `intercept` (`TestEventListener.scala:107-138`) and `filterEvents`
//! (`package.scala:25-45`).

use std::cell::Cell;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor_kernel::kernel::actor::logging::{empty_mdc, EventSink, LogEvent, LogLevel, Mdc, Warning};
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventStream;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const SOURCE: &str = "await-done";

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

fn warning(text: &str) -> Warning {
  Warning::new(SOURCE.to_owned(), 0, text)
}

fn expecting(text: &str, occurrences: usize) -> EventFilter {
  EventFilter::warning().with_message(text).with_occurrences(occurrences)
}

/// An event of another source whose level is known only when the test says so.
struct Unrelated {
  asked: Sender<()>,
  answers: Cell<Option<Receiver<()>>>,
  mdc: Mdc,
}

impl LogEvent for Unrelated {
  fn level(&self) -> LogLevel {
    if let Some(answers) = self.answers.take() {
      self.asked.send(()).expect("the body waits for the event");
      answers.recv().expect("the test answers");
    }
    LogLevel::Info
  }

  fn log_source(&self) -> &str {
    "unrelated"
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    Some("unrelated")
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn cause_name(&self) -> Option<&str> {
    None
  }
}

/// Has another thread offer an unrelated event to `sink`. Returns once the filters are asked.
fn offer_unrelated(sink: Arc<dyn EventSink>) -> (Sender<()>, JoinHandle<()>) {
  let ((asked, is_asked), (answer, answers)) = (mpsc::channel(), mpsc::channel());
  let offer =
    thread::spawn(move || sink.publish(&Unrelated { asked, answers: Cell::new(Some(answers)), mdc: empty_mdc() }));
  is_asked.recv().expect("the unrelated event is asked for its level");
  (answer, offer)
}

/// Publishes `texts` from another thread, each after a pause that begins at the end of the body.
fn publish_later(stream: EventStream, texts: &'static [&'static str]) -> JoinHandle<()> {
  thread::spawn(move || {
    for text in texts {
      thread::sleep(dilated(Duration::from_millis(100)));
      stream.publish(warning(text));
    }
  })
}

/// Runs `intercept` while an unrelated offer is open, and returns how long it took.
fn time_beside_an_unrelated_offer(intercept: impl FnOnce(&mut FraktorSpec, &dyn Fn())) -> Duration {
  let mut spec = FraktorSpec::new("UnrelatedOffer");
  let (sink, open) = (spec.system().event_sink().expect("the sink of the spec"), Cell::new(None));
  let started = Instant::now();
  intercept(&mut spec, &|| open.set(Some(offer_unrelated(Arc::clone(&sink)))));
  let took = started.elapsed();
  let (answer, offer) = open.take().expect("the body opens the offer");
  answer.send(()).expect("the offer is still open");
  offer.join().expect("the unrelated event is offered");
  spec.terminate();
  took
}

fn leeway() -> Duration {
  let spec = FraktorSpec::new("Leeway");
  spec.test_kit_settings().dilated(spec.test_kit_settings().test_event_filter_leeway())
}

#[test]
fn a_filter_that_is_done_does_not_wait_for_an_unrelated_offer() {
  for occurrences in [1, usize::MAX] {
    let filter = expecting("expected", occurrences);
    let took = time_beside_an_unrelated_offer(|spec, open| {
      let stream = spec.system().event_stream();
      filter.intercept(spec.system_mut(), || {
        open();
        stream.publish(warning("expected"));
      });
    });
    assert!(took < leeway(), "EventFilter::intercept with {filter:?} took {took:?}");

    let took = time_beside_an_unrelated_offer(|spec, open| {
      spec.intercept(&filter, |spec| {
        open();
        spec.system().event_stream().publish(warning("expected"));
      });
    });
    assert!(took < leeway(), "FraktorSpec::intercept with {filter:?} took {took:?}");
  }
}

/// `todo` is below zero, so `awaitDone` is over at once (`TestEventListener.scala:108`).
#[test]
fn a_filter_with_too_many_matches_fails_without_a_wait() {
  let took = time_beside_an_unrelated_offer(|spec, open| {
    let stream = spec.system().event_stream();
    let failure = catch_unwind(AssertUnwindSafe(|| {
      expecting("expected", 0).intercept(spec.system_mut(), || {
        open();
        stream.publish(warning("expected"));
      });
    }))
    .expect_err("one match is too many");
    assert!(failure.downcast_ref::<String>().is_some_and(|text| text.contains("but found 1")));
  });
  assert!(took < leeway(), "the intercept took {took:?}");
}

#[test]
fn a_match_that_begins_after_the_body_counts() {
  let mut spec = FraktorSpec::new("FutureMatch");
  let stream = spec.system().event_stream();
  let publisher = expecting("expected", 1)
    .intercept(spec.system_mut(), || publish_later(stream.clone(), &["something else", "expected"]));
  publisher.join().expect("the warnings are published");
  let publisher = spec.intercept(&expecting("expected", 1), |_| publish_later(stream, &["something else", "expected"]));
  publisher.join().expect("the warnings are published");
  spec.terminate();
}

/// The end of an unrelated offer does not end the wait for a match that is still to come.
#[test]
fn a_match_counts_that_begins_behind_the_end_of_an_unrelated_offer() {
  let mut spec = FraktorSpec::new("MatchBehindOffer");
  let (stream, sink) = (spec.system().event_stream(), spec.system().event_sink().expect("the sink of the spec"));
  let publisher = expecting("expected", 1).intercept(spec.system_mut(), || {
    let (answer, offer) = offer_unrelated(sink);
    thread::spawn(move || {
      thread::sleep(dilated(Duration::from_millis(50)));
      answer.send(()).expect("the offer is still open");
      offer.join().expect("the unrelated event is offered");
      publish_later(stream, &["expected"]).join().expect("the warning is published");
    })
  });
  publisher.join().expect("the warning is published");
  spec.terminate();
}

/// The system runs on during the wait, as the threads of Pekko's dispatchers do.
#[test]
fn a_match_of_an_actor_that_runs_after_the_body_counts() {
  let mut spec = FraktorSpec::new("FutureActorMatch");
  let (actor, sender) = (spec.system_mut().actor_of(Props::empty()), spec.system().dead_letters());
  let filter = EventFilter::warning().start("unhandled message").with_occurrences(1);
  let teller = filter.intercept(spec.system_mut(), || {
    thread::spawn(move || {
      thread::sleep(dilated(Duration::from_millis(100)));
      actor.tell("nobody handles it", sender);
    })
  });
  teller.join().expect("the message is sent");
  spec.terminate();
}

/// `filterEvents` asks each filter once (`package.scala:35-36`), so a match that comes when its filter is done,
/// while a later filter still waits, is not one too many.
#[test]
fn a_filter_that_is_done_is_not_asked_again() {
  let mut spec = FraktorSpec::new("DoneOnce");
  let stream = spec.system().event_stream();
  let publisher = spec.filter_events(&[expecting("first", 1), expecting("second", 1)], |_| {
    stream.publish(warning("first"));
    publish_later(stream.clone(), &["first", "second"])
  });
  publisher.join().expect("the warnings are published");
  spec.terminate();
}
