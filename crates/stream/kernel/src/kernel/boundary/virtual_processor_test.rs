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

use alloc::{
  format,
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::mem;
use std::sync::Mutex;

use super::*;
use crate::kernel::sync::Weak;

type Log = Arc<Mutex<Vec<String>>>;
type Offered = Arc<Mutex<Option<Arc<dyn Subscription>>>>;
type Reaction<A> = Box<dyn Fn(&A) -> Result<(), StreamError> + Send + Sync>;

const NO_DEMAND: &str = "spec violation: onNext was signaled from upstream without demand";

/// Writes down each signal and then reacts to it.
struct Consumer {
  log: Log,
  offered: Offered,
  on_subscribe: Reaction<Arc<dyn Subscription>>,
  on_next: Reaction<i32>,
  on_end: Reaction<()>,
}

impl Consumer {
  fn new(log: &Log) -> Self {
    Self {
      log: log.clone(),
      offered: Offered::default(),
      on_subscribe: Box::new(|_| Ok(())),
      on_next: Box::new(|_| Ok(())),
      on_end: Box::new(|()| Ok(())),
    }
  }

  fn in_handshake(
    mut self,
    act: impl Fn(&Arc<dyn Subscription>) -> Result<(), StreamError> + Send + Sync + 'static,
  ) -> Self {
    self.on_subscribe = Box::new(act);
    self
  }

  fn on_element(mut self, act: impl Fn(&i32) -> Result<(), StreamError> + Send + Sync + 'static) -> Self {
    self.on_next = Box::new(act);
    self
  }

  fn at_end(mut self, act: impl Fn(&()) -> Result<(), StreamError> + Send + Sync + 'static) -> Self {
    self.on_end = Box::new(act);
    self
  }
}

fn note(log: &Log, line: impl Into<String>) {
  log.lock().unwrap().push(line.into());
}

fn taken(log: &Log) -> Vec<String> {
  mem::take(&mut log.lock().unwrap())
}

impl Subscriber<i32> for Consumer {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    note(&self.log, "onSubscribe");
    *self.offered.lock().unwrap() = Some(subscription.clone());
    let result = (self.on_subscribe)(&subscription);
    note(&self.log, "subscribed");
    result
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    note(&self.log, format!("onNext {element}"));
    (self.on_next)(&element)
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    note(&self.log, format!("onError {error}"));
    (self.on_end)(&())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    note(&self.log, "onComplete");
    (self.on_end)(&())
  }
}

struct Upstream(Log);

impl Subscription for Upstream {
  fn request(&self, n: i64) -> Result<(), StreamError> {
    note(&self.0, format!("request {n}"));
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    note(&self.0, "cancel");
    Ok(())
  }
}

fn upstream(log: &Log) -> Arc<dyn Subscription> {
  Arc::new(Upstream(log.clone()))
}

/// An upstream that cannot be cancelled.
struct Stuck(Log);

impl Subscription for Stuck {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    note(&self.0, "cancel");
    Err(failure("stuck"))
  }
}

/// Connects the two sides in the given order, and gives the result of the handshake.
fn meet(
  processor: &VirtualProcessor<i32>,
  consumer: Consumer,
  real: Arc<dyn Subscription>,
  publisher_first: bool,
) -> Result<(), StreamError> {
  if publisher_first {
    processor.on_subscribe(real).unwrap();
    processor.subscribe(Arc::new(consumer))
  } else {
    processor.subscribe(Arc::new(consumer)).unwrap();
    processor.on_subscribe(real)
  }
}

fn failure(text: &str) -> StreamError {
  StreamError::from_message(text)
}

/// A processor whose two sides are connected, with an empty log.
fn connected(consumer: Consumer) -> (VirtualProcessor<i32>, Arc<dyn Subscription>) {
  let (log, offered) = (consumer.log.clone(), consumer.offered.clone());
  let processor = VirtualProcessor::new();
  processor.subscribe(Arc::new(consumer)).unwrap();
  processor.on_subscribe(upstream(&log)).unwrap();
  taken(&log);
  let subscription = offered.lock().unwrap().clone().unwrap();
  (processor, subscription)
}

#[test]
fn connects_the_two_sides_in_either_order() {
  for publisher_first in [false, true] {
    let log = Log::default();
    let processor = VirtualProcessor::new();
    let consumer = Consumer::new(&log).in_handshake(|subscription| {
      subscription.request(2)?;
      subscription.request(3)
    });
    if publisher_first {
      processor.on_subscribe(upstream(&log)).unwrap();
      processor.subscribe(Arc::new(consumer)).unwrap();
    } else {
      processor.subscribe(Arc::new(consumer)).unwrap();
      processor.on_subscribe(upstream(&log)).unwrap();
    }
    assert_eq!(taken(&log), ["onSubscribe", "subscribed", "request 5"], "publisher first: {publisher_first}");
    processor.on_next(7).unwrap();
    processor.on_complete().unwrap();
    processor.on_complete().unwrap();
    processor.on_error(failure("late")).unwrap();
    processor.on_next(8).unwrap();
    assert_eq!(taken(&log), ["onNext 7", "onComplete"], "publisher first: {publisher_first}");
  }
}

#[test]
fn keeps_the_end_of_a_publisher_for_the_subscriber() {
  for subscribed in [false, true] {
    for (error, told) in [(None, "onComplete"), (Some(failure("boom")), "onError boom")] {
      let log = Log::default();
      let processor = VirtualProcessor::new();
      if subscribed {
        processor.on_subscribe(upstream(&log)).unwrap();
      }
      error.map_or_else(|| processor.on_complete(), |error| processor.on_error(error)).unwrap();
      processor.on_error(failure("late")).unwrap();
      processor.subscribe(Arc::new(Consumer::new(&log))).unwrap();
      assert_eq!(taken(&log), ["onSubscribe", "subscribed", told], "subscribed: {subscribed}");
    }
  }
}

#[test]
fn tells_a_waiting_subscriber_of_an_end_without_a_subscription() {
  for (error, told) in [(None, "onComplete"), (Some(failure("boom")), "onError boom")] {
    let log = Log::default();
    let processor = VirtualProcessor::new();
    processor.subscribe(Arc::new(Consumer::new(&log))).unwrap();
    error.map_or_else(|| processor.on_complete(), |error| processor.on_error(error)).unwrap();
    processor.on_subscribe(upstream(&log)).unwrap();
    assert_eq!(taken(&log), ["onSubscribe", "subscribed", told, "cancel"]);
  }
}

#[test]
fn delivers_an_end_in_the_handshake_after_the_handshake() {
  let log = Log::default();
  let processor = VirtualProcessor::new();
  let publisher = processor.clone();
  let consumer = Consumer::new(&log).in_handshake(move |subscription| {
    subscription.request(1)?;
    publisher.on_complete()?;
    publisher.on_error(failure("late"))
  });
  processor.subscribe(Arc::new(consumer)).unwrap();
  processor.on_subscribe(upstream(&log)).unwrap();
  assert_eq!(taken(&log), ["onSubscribe", "subscribed", "onComplete"]);
}

#[test]
fn cancels_when_the_subscriber_leaves_in_the_handshake() {
  let log = Log::default();
  let processor = VirtualProcessor::new();
  let consumer = Consumer::new(&log).in_handshake(|subscription| subscription.cancel());
  processor.subscribe(Arc::new(consumer)).unwrap();
  processor.on_subscribe(upstream(&log)).unwrap();
  // StreamLayout.scala:239 cancels once more.
  assert_eq!(taken(&log), ["onSubscribe", "cancel", "subscribed", "cancel"]);
  processor.on_next(1).unwrap();
  processor.on_complete().unwrap();
  assert!(taken(&log).is_empty());
}

#[test]
fn fails_the_subscriber_whose_handshake_fails() {
  let log = Log::default();
  let processor = VirtualProcessor::new();
  let consumer = Consumer::new(&log).in_handshake(|_| Err(failure("no thanks")));
  processor.subscribe(Arc::new(consumer)).unwrap();
  processor.on_subscribe(upstream(&log)).unwrap();
  assert_eq!(taken(&log), ["onSubscribe", "subscribed", "cancel", "onError no thanks"]);
}

/// `tryOnError` refuses to signal the failure of a signal (`ReactiveStreamsCompliance.scala:98-101`), so the
/// `catch` of `StreamLayout.scala:248-253` cancels the publisher and leaves the subscriber alone.
#[test]
fn signals_no_second_end_when_the_end_in_the_handshake_fails() {
  type Refusal = fn(&()) -> Result<(), StreamError>;
  let refusals: [Refusal; 2] = [|()| Err(failure("no end")), |()| panic!("no end")];
  for publisher_first in [false, true] {
    for refusal in refusals {
      for (error, told) in [(None, "onComplete"), (Some(failure("boom")), "onError boom")] {
        let log = Log::default();
        let processor = VirtualProcessor::new();
        let publisher = processor.clone();
        let consumer = Consumer::new(&log)
          .in_handshake(move |_| {
            error.clone().map_or_else(|| publisher.on_complete(), |error| publisher.on_error(error))
          })
          .at_end(refusal);
        let error = meet(&processor, consumer, upstream(&log), publisher_first).unwrap_err();
        assert!(error.to_string().contains("no end"), "{error}");
        processor.on_complete().unwrap();
        processor.on_error(failure("late")).unwrap();
        assert_eq!(taken(&log), ["onSubscribe", "subscribed", told, "cancel"], "publisher first: {publisher_first}");
      }
    }
  }
}

/// `tryCancel` throws when the publisher cannot be cancelled (`ReactiveStreamsCompliance.scala:140-150`), so
/// `StreamLayout.scala:252` does not run. The caller gets that failure, and the subscriber gets no `onError`.
#[test]
fn tells_only_the_caller_when_the_cancellation_after_a_failed_handshake_fails() {
  for publisher_first in [false, true] {
    let log = Log::default();
    let processor = VirtualProcessor::new();
    let consumer = Consumer::new(&log).in_handshake(|_| Err(failure("no thanks")));
    let error = meet(&processor, consumer, Arc::new(Stuck(log.clone())), publisher_first).unwrap_err();
    assert_eq!(error.to_string(), "stuck");
    processor.on_error(failure("late")).unwrap();
    assert_eq!(taken(&log), ["onSubscribe", "subscribed", "cancel"], "publisher first: {publisher_first}");
  }
}

#[test]
fn tells_only_the_caller_when_the_cancellation_of_a_subscriber_that_left_fails() {
  for publisher_first in [false, true] {
    let log = Log::default();
    let consumer = Consumer::new(&log).in_handshake(|subscription| {
      assert_eq!(subscription.cancel().unwrap_err().to_string(), "stuck");
      Ok(())
    });
    let error = meet(&VirtualProcessor::new(), consumer, Arc::new(Stuck(log.clone())), publisher_first).unwrap_err();
    assert_eq!(error.to_string(), "stuck");
    // StreamLayout.scala:239 cancels, and so does the `catch` of 248-253.
    assert_eq!(taken(&log), ["onSubscribe", "cancel", "subscribed", "cancel", "cancel"]);
  }
}

#[test]
fn rejects_another_subscriber_and_keeps_the_first() {
  let log = Log::default();
  let processor = VirtualProcessor::new();
  processor.subscribe(Arc::new(Consumer::new(&log))).unwrap();
  let refused = Log::default();
  processor.subscribe(Arc::new(Consumer::new(&refused))).unwrap();
  let refusal = format!("onError {}", AdditionalSubscriberError::new("VirtualProcessor"));
  assert_eq!(taken(&refused), ["onSubscribe", "subscribed", refusal.as_str()]);
  let failing = Consumer::new(&refused).in_handshake(|_| Err(failure("no thanks")));
  assert_eq!(processor.subscribe(Arc::new(failing)).unwrap_err().to_string(), "no thanks");
  assert_eq!(taken(&refused), ["onSubscribe", "subscribed"]);
  processor.on_subscribe(upstream(&log)).unwrap();
  processor.on_next(1).unwrap();
  assert_eq!(taken(&log), ["onSubscribe", "subscribed", "onNext 1"]);
}

#[test]
fn cancels_another_publisher_and_keeps_the_first() {
  let (log, other) = (Log::default(), Log::default());
  let (processor, subscription) = connected(Consumer::new(&log));
  processor.on_subscribe(upstream(&other)).unwrap();
  assert_eq!(taken(&other), ["cancel"]);
  subscription.request(4).unwrap();
  processor.on_next(1).unwrap();
  assert_eq!(taken(&log), ["request 4", "onNext 1"]);
}

#[test]
fn refuses_an_element_that_nobody_asked_for() {
  let log = Log::default();
  let processor = VirtualProcessor::new();
  processor.on_subscribe(upstream(&log)).unwrap();
  assert_eq!(processor.on_next(1).unwrap_err().to_string(), NO_DEMAND);
  processor.on_next(2).unwrap();
  processor.subscribe(Arc::new(Consumer::new(&log))).unwrap();
  let told = format!("onError {NO_DEMAND}");
  assert_eq!(taken(&log), ["onSubscribe", "subscribed", told.as_str()]);

  let processor = VirtualProcessor::new();
  processor.subscribe(Arc::new(Consumer::new(&log))).unwrap();
  assert_eq!(processor.on_next(1).unwrap_err().to_string(), NO_DEMAND);
  assert_eq!(taken(&log), ["onSubscribe", "subscribed", told.as_str()]);
}

#[test]
fn tells_the_publisher_that_the_subscriber_failed() {
  let log = Log::default();
  let (processor, _subscription) = connected(Consumer::new(&log).on_element(|_| Err(failure("full"))));
  let error = processor.on_next(1).unwrap_err();
  assert_eq!(error.to_string(), "Subscriber threw exception, this is in violation of rule 2:13");
  assert_eq!(error.downcast_ref::<SubscriberThrewError>().unwrap().cause().to_string(), "full");
  processor.on_next(2).unwrap();
  assert_eq!(taken(&log), ["onNext 1"]);
}

#[test]
fn fails_the_subscriber_that_asks_for_nothing() {
  let error = format!("onError {}", SpecViolationError::non_positive_request());
  for n in [0, -1, i64::MIN] {
    let log = Log::default();
    let (processor, subscription) = connected(Consumer::new(&log));
    subscription.request(n).unwrap();
    subscription.request(n).unwrap();
    processor.on_next(1).unwrap();
    assert_eq!(taken(&log), ["cancel", error.as_str(), "cancel"], "request {n}");
  }
}

#[test]
fn demand_in_the_handshake_wraps_around() {
  // StreamLayout.scala:436 adds two Longs, and 407 asks for nothing when the sum is not positive.
  let log = Log::default();
  let processor = VirtualProcessor::new();
  let consumer = Consumer::new(&log).in_handshake(|subscription| {
    subscription.request(i64::MAX)?;
    subscription.request(1)
  });
  processor.subscribe(Arc::new(consumer)).unwrap();
  processor.on_subscribe(upstream(&log)).unwrap();
  assert_eq!(taken(&log), ["onSubscribe", "subscribed"]);
}

/// A subscriber keeps its subscription, so each way to end has to let go of the subscriber.
#[test]
fn forgets_the_subscriber_at_each_end() {
  type End = fn(&VirtualProcessor<i32>, &dyn Subscription);
  let ends: [(&str, End); 4] = [
    ("complete", |processor, _| processor.on_complete().unwrap()),
    ("fail", |processor, _| processor.on_error(failure("boom")).unwrap()),
    ("cancel", |_, subscription| subscription.cancel().unwrap()),
    ("no demand", |_, subscription| subscription.request(0).unwrap()),
  ];
  for (name, end) in ends {
    let processor = VirtualProcessor::new();
    let consumer: Arc<dyn Subscriber<i32>> = Arc::new(Consumer::new(&Log::default()));
    let (weak, offered): (Weak<dyn Subscriber<i32>>, Offered) = (Arc::downgrade(&consumer), Offered::default());
    let kept = offered.clone();
    let tracked = Consumer::new(&Log::default()).in_handshake(move |subscription| {
      *kept.lock().unwrap() = Some(subscription.clone());
      let _keeps = &consumer;
      Ok(())
    });
    processor.subscribe(Arc::new(tracked)).unwrap();
    processor.on_subscribe(upstream(&Log::default())).unwrap();
    assert!(weak.upgrade().is_some(), "{name}");
    let subscription = offered.lock().unwrap().clone().unwrap();
    end(&processor, &*subscription);
    assert!(weak.upgrade().is_none(), "{name}");
  }
}

/// The processor lives on in the hands of the user, so each end has to let go of the publisher as well.
#[test]
fn releases_the_publisher_at_each_end() {
  type End = fn(&VirtualProcessor<i32>, &Offered);
  let ends: [(&str, End); 4] = [
    ("complete", |processor, _| processor.on_complete().unwrap()),
    ("fail", |processor, _| processor.on_error(failure("boom")).unwrap()),
    ("cancel", |_, offered| offered.lock().unwrap().take().unwrap().cancel().unwrap()),
    ("no demand", |_, offered| offered.lock().unwrap().take().unwrap().request(0).unwrap()),
  ];
  for publisher_first in [false, true] {
    for (name, end) in ends {
      let processor = VirtualProcessor::new();
      let consumer = Consumer::new(&Log::default());
      let offered = consumer.offered.clone();
      let real = upstream(&Log::default());
      let weak = Arc::downgrade(&real);
      meet(&processor, consumer, real, publisher_first).unwrap();
      assert!(weak.upgrade().is_some(), "{name}, publisher first: {publisher_first}");
      end(&processor, &offered);
      // The subscription that the subscriber holds leads to the publisher as well.
      offered.lock().unwrap().take();
      assert!(weak.upgrade().is_none(), "{name}, publisher first: {publisher_first}");
      processor.on_complete().unwrap();
    }
  }
}

#[test]
fn releases_a_publisher_that_ends_before_the_subscriber_comes() {
  type End = fn(&VirtualProcessor<i32>);
  let ends: [(&str, End); 3] = [
    ("complete", |processor| processor.on_complete().unwrap()),
    ("fail", |processor| processor.on_error(failure("boom")).unwrap()),
    ("no demand", |processor| assert_eq!(processor.on_next(1).unwrap_err().to_string(), NO_DEMAND)),
  ];
  for (name, end) in ends {
    let processor = VirtualProcessor::new();
    let real = upstream(&Log::default());
    let weak = Arc::downgrade(&real);
    processor.on_subscribe(real).unwrap();
    assert!(weak.upgrade().is_some(), "{name}");
    end(&processor);
    assert!(weak.upgrade().is_none(), "{name}");
    processor.on_complete().unwrap();
  }
}

/// Calls the processor when it is dropped, which would lock forever inside the lock.
struct CallsBack(VirtualProcessor<i32>, Log);

impl Drop for CallsBack {
  fn drop(&mut self) {
    self.0.on_next(9).unwrap();
    note(&self.1, "dropped");
  }
}

#[test]
fn drops_the_two_sides_outside_the_lock() {
  let log = Log::default();
  let processor = VirtualProcessor::new();
  let guard = CallsBack(processor.clone(), log.clone());
  let consumer = Consumer::new(&log).on_element(move |_| {
    let _keeps = &guard;
    Ok(())
  });
  processor.subscribe(Arc::new(consumer)).unwrap();
  processor.on_complete().unwrap();
  assert_eq!(taken(&log), vec!["onSubscribe", "subscribed", "onComplete", "dropped"]);
}

/// Its destructor writes a line and panics (#3935).
struct Brittle(Log);

impl Drop for Brittle {
  fn drop(&mut self) {
    note(&self.0, "released");
    panic!("the destructor of a user value")
  }
}

#[test]
fn cancels_the_publisher_after_a_subscriber_whose_destructor_panics() {
  let log = Log::default();
  let brittle = Brittle(log.clone());
  let consumer = Consumer::new(&log).at_end(move |()| {
    note(&brittle.0, "ends");
    Ok(())
  });
  let (_processor, subscription) = connected(consumer);
  taken(&log);
  assert!(subscription.cancel().is_ok());
  assert_eq!(taken(&log), ["released", "cancel"]);
}

impl Subscription for Brittle {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn keeps_its_own_end_after_a_subscription_whose_destructor_panics() {
  let (early, ended) = (Log::default(), Log::default());
  let processor = VirtualProcessor::<i32>::new();
  processor.on_subscribe(Arc::new(Brittle(early.clone()))).unwrap();
  assert_eq!(processor.on_next(1).unwrap_err().to_string(), NO_DEMAND);
  assert_eq!(taken(&early), ["released"]);

  let processor = VirtualProcessor::<i32>::new();
  processor.on_subscribe(Arc::new(Brittle(ended.clone()))).unwrap();
  processor.on_complete().unwrap();
  assert_eq!(taken(&ended), ["released"]);
}
