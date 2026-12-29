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

//! Port of `stream-tests/.../impl/FanoutPublisherBehaviorSpec.scala` (#1888).

extern crate fraktor_actor;

use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes, SubscriptionTimeoutMode},
  boundary::{FanoutPublisherBridge, Publisher, Subscriber, Subscription},
  error::{AbruptTerminationError, SpecViolationError, StreamError, SubscriptionTimeoutError},
  materializer::StreamMaterializer,
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSubscriber};

#[test]
fn surface_upstream_failure_to_late_subscribers_without_subscriptions() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  bridge.fail_upstream(StreamError::from_message("boom"));

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  match late.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.to_string().contains("boom")),
    | _ => panic!("expected OnError"),
  }
}

#[test]
fn propagate_upstream_failure_to_active_and_late_subscribers() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let active = TestSubscriber::probe();
  bridge.subscribe(active.clone()).expect("subscribe");
  active.expect_subscription();

  bridge.fail_upstream(StreamError::from_message("active-and-late-boom"));
  assert!(matches!(active.expect_event(), SubscriberEvent::OnError(_)));

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  assert!(matches!(late.expect_event(), SubscriberEvent::OnError(_)));
}

#[test]
fn propagate_upstream_failure_to_all_active_subscribers() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let s1 = TestSubscriber::probe();
  let s2 = TestSubscriber::probe();
  bridge.subscribe(s1.clone()).expect("subscribe");
  bridge.subscribe(s2.clone()).expect("subscribe");
  s1.expect_subscription();
  s2.expect_subscription();

  bridge.fail_upstream(StreamError::from_message("all-active-boom"));
  assert!(matches!(s1.expect_event(), SubscriberEvent::OnError(_)));
  assert!(matches!(s2.expect_event(), SubscriberEvent::OnError(_)));
}

#[test]
fn complete_late_subscribers_after_completed_upstream_without_subscriptions() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  bridge.complete_upstream();

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  late.expect_complete();
}

#[test]
fn complete_active_and_late_subscribers_after_completed_upstream() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let active = TestSubscriber::probe();
  bridge.subscribe(active.clone()).expect("subscribe");
  active.expect_subscription();

  bridge.complete_upstream();
  active.expect_complete();

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  late.expect_complete();
}

#[test]
fn complete_multiple_active_subscribers_after_completed_upstream() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let s1 = TestSubscriber::probe();
  let s2 = TestSubscriber::probe();
  bridge.subscribe(s1.clone()).expect("subscribe");
  bridge.subscribe(s2.clone()).expect("subscribe");
  s1.expect_subscription();
  s2.expect_subscription();

  bridge.complete_upstream();
  s1.expect_complete();
  s2.expect_complete();
}

#[test]
fn keep_remaining_subscribers_running_when_one_cancels_before_upstream_completes() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let s1 = TestSubscriber::probe();
  let s2 = TestSubscriber::probe();
  bridge.subscribe(s1.clone()).expect("subscribe");
  bridge.subscribe(s2.clone()).expect("subscribe");
  s1.expect_subscription();
  s2.expect_subscription();

  assert!(bridge.push_upstream(1));
  assert!(bridge.push_upstream(2));
  s1.request(1);
  s1.expect_next(1);
  s1.cancel();
  assert!(!bridge.is_stage_completed());

  s2.request(2);
  s2.expect_next(1);
  s2.expect_next(2);
  bridge.complete_upstream();
  s2.expect_complete();
  assert!(bridge.is_stage_completed());
}

#[test]
fn deliver_the_same_elements_to_concurrent_active_subscribers() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let s1 = TestSubscriber::probe();
  let s2 = TestSubscriber::probe();
  bridge.subscribe(s1.clone()).expect("subscribe");
  bridge.subscribe(s2.clone()).expect("subscribe");
  s1.expect_subscription();
  s2.expect_subscription();

  for n in 1..=5 {
    assert!(bridge.push_upstream(n));
  }
  s1.request(5);
  s2.request(5);
  for n in 1..=5 {
    s1.expect_next(n);
    s2.expect_next(n);
  }
  bridge.complete_upstream();
  s1.expect_complete();
  s2.expect_complete();
}

#[test]
fn bound_subscriber_lag_while_readers_join_and_oldest_readers_cancel() {
  let bridge = FanoutPublisherBridge::<i32>::new(2, 4, SubscriptionTimeoutMode::Cancel).unwrap();
  let slow = TestSubscriber::probe();
  let fast = TestSubscriber::probe();
  bridge.subscribe(slow.clone()).expect("subscribe");
  bridge.subscribe(fast.clone()).expect("subscribe");
  slow.expect_subscription();
  fast.expect_subscription();

  for n in 0..4 {
    assert!(bridge.push_upstream(n));
  }
  assert!(!bridge.push_upstream(4), "slow reader must bound upstream push at max_size");

  fast.request(4);
  for n in 0..4 {
    fast.expect_next(n);
  }
  // Oldest reader cancels; ring buffer advances and accepts new elements.
  slow.cancel();
  let newcomer = TestSubscriber::probe();
  bridge.subscribe(newcomer.clone()).expect("subscribe");
  newcomer.expect_subscription();

  assert!(bridge.push_upstream(4));
  fast.request(1);
  fast.expect_next(4);
  newcomer.request(1);
  newcomer.expect_next(4);
}

#[test]
fn shut_down_late_subscribers_normally_after_buffered_active_subscribers_drain_completed_upstream() {
  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let slow = TestSubscriber::probe();
  bridge.subscribe(slow.clone()).expect("subscribe");
  slow.expect_subscription();
  let active = TestSubscriber::probe();
  bridge.subscribe(active.clone()).expect("subscribe");
  active.expect_subscription();

  assert!(bridge.push_upstream(10));
  assert!(bridge.push_upstream(20));
  bridge.complete_upstream();
  assert!(!bridge.is_stage_completed(), "stage must stay open until active subscriber drains");

  slow.request(1);
  slow.expect_next(10);
  active.request(2);
  active.expect_next(10);
  active.expect_next(20);
  active.expect_complete();
  assert!(!bridge.is_stage_completed());

  slow.request(1);
  slow.expect_next(20);
  slow.expect_complete();
  assert!(bridge.is_stage_completed());

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  late.expect_complete();
}

#[test]
fn shut_down_normally_when_last_subscriber_cancels_or_fails_downstream() {
  struct FailingDownstreamSubscriber {
    sub: Mutex<Option<Arc<dyn Subscription>>>,
  }

  impl Subscriber<i32> for FailingDownstreamSubscriber {
    fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
      *self.sub.lock().unwrap() = Some(subscription.clone());
      subscription.request(1)
    }

    fn on_next(&self, _element: i32) -> Result<(), StreamError> {
      if let Some(sub) = self.sub.lock().unwrap().take() {
        sub.cancel()?;
      }
      Ok(())
    }

    fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
      Ok(())
    }
    fn on_complete(&self) -> Result<(), StreamError> {
      Ok(())
    }
  }

  let bridge = FanoutPublisherBridge::<i32>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let upstream_cancelled = Arc::new(AtomicBool::new(false));
  let flag = upstream_cancelled.clone();
  bridge.set_upstream_cancel_hook(move || {
    flag.store(true, Ordering::SeqCst);
  });

  let failing_sub: Arc<dyn Subscriber<i32>> = Arc::new(FailingDownstreamSubscriber { sub: Mutex::new(None) });
  bridge.subscribe(failing_sub).expect("subscribe");
  assert!(bridge.push_upstream(1));
  assert!(upstream_cancelled.load(Ordering::SeqCst), "downstream failure must cancel upstream");
  assert!(bridge.is_stage_completed());

  // Terminal immutability: a later fail_upstream must not overwrite completed state.
  bridge.fail_upstream(StreamError::from_message("late-error-after-cancel"));
  assert!(!bridge.is_stage_failed());

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  late.expect_complete();

  assert_invalid_request_zero_and_reentrant_clone_drop_outside_lock();
}

#[test]
fn subscription_timeout_counts_from_the_latest_time_the_materializer_was_given() {
  let attrs = StreamAttributes::defaults()
    .with_subscription_timeout_mode(SubscriptionTimeoutMode::Cancel)
    .with_subscription_timeout_millis(100);
  let mat = StreamMaterializer::new(attrs);
  mat.advance_subscription_timeouts(500);
  mat.advance_subscription_timeouts(10);
  let derived = mat.with_attributes(Attributes::none());
  let bridge = derived.create_fanout_publisher::<i32>(&Attributes::none()).unwrap();

  mat.advance_subscription_timeouts(599);
  assert!(!bridge.is_stage_failed(), "the publisher was created at 500, so it waits until 600");
  mat.advance_subscription_timeouts(600);
  assert!(bridge.is_stage_failed());
}

#[test]
fn fail_with_subscription_timeout_exception_on_subscriber_timeout() {
  let attrs = StreamAttributes::defaults()
    .with_subscription_timeout_mode(SubscriptionTimeoutMode::Cancel)
    .with_subscription_timeout_millis(100);
  let mat = StreamMaterializer::new(attrs);
  let bridge = mat.create_fanout_publisher::<i32>(&Attributes::none()).unwrap();
  assert_eq!(bridge.timeout_millis(), 100);
  assert!(bridge.push_upstream(1));
  assert_eq!(bridge.buffered_len(), 1);

  mat.advance_subscription_timeouts(99);
  assert!(!bridge.is_stage_failed());
  mat.advance_subscription_timeouts(100);
  assert!(bridge.is_stage_failed());
  assert_eq!(bridge.buffered_len(), 0, "failed bridge with no subscribers must reclaim buffered elements");

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  match late.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<SubscriptionTimeoutError>().is_some()),
    | _ => panic!("expected SubscriptionTimeoutError"),
  }
}

#[test]
fn continue_accepting_subscribers_after_warn_termination_timeout() {
  let bridge = FanoutPublisherBridge::<i32>::with_timeout(4, 16, SubscriptionTimeoutMode::Warn, 50).unwrap();
  bridge.check_timeout(50);
  bridge.check_timeout(51);
  assert_eq!(bridge.warn_count(), 1, "Warn timeout must fire only once");
  assert!(!bridge.is_stage_failed());

  let s = TestSubscriber::probe();
  bridge.subscribe(s.clone()).expect("subscribe");
  s.expect_subscription();
  assert!(bridge.push_upstream(7));
  s.request(1);
  s.expect_next(7);
}

#[test]
fn fail_active_and_late_subscribers_on_abrupt_materializer_shutdown() {
  let mat = StreamMaterializer::defaults();
  let bridge = mat.create_fanout_publisher::<i32>(&Attributes::none()).unwrap();
  let active = TestSubscriber::probe();
  bridge.subscribe(active.clone()).expect("subscribe");
  active.expect_subscription();

  mat.shutdown();
  match active.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<AbruptTerminationError>().is_some()),
    | _ => panic!("expected AbruptTerminationError"),
  }

  let late = TestSubscriber::probe();
  bridge.subscribe(late.clone()).expect("subscribe");
  late.expect_subscription();
  match late.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<AbruptTerminationError>().is_some()),
    | _ => panic!("expected AbruptTerminationError"),
  }
}

fn assert_invalid_request_zero_and_reentrant_clone_drop_outside_lock() {
  struct ReentrantPayload {
    bridge: Arc<FanoutPublisherBridge<ReentrantPayload>>,
    clones: Arc<AtomicUsize>,
    original_drops: Arc<AtomicUsize>,
    is_original: bool,
  }

  impl Clone for ReentrantPayload {
    fn clone(&self) -> Self {
      let _ = self.bridge.buffered_len();
      self.clones.fetch_add(1, Ordering::Relaxed);
      Self {
        bridge: self.bridge.clone(),
        clones: self.clones.clone(),
        original_drops: self.original_drops.clone(),
        is_original: false,
      }
    }
  }

  impl Drop for ReentrantPayload {
    fn drop(&mut self) {
      let _ = self.bridge.buffered_len();
      if self.is_original {
        self.original_drops.fetch_add(1, Ordering::Relaxed);
      }
    }
  }

  let bridge = FanoutPublisherBridge::<ReentrantPayload>::new(4, 16, SubscriptionTimeoutMode::Cancel).unwrap();
  let clones = Arc::new(AtomicUsize::new(0));
  let original_drops = Arc::new(AtomicUsize::new(0));
  let s1 = TestSubscriber::probe();
  let s2 = TestSubscriber::probe();
  bridge.subscribe(s1.clone()).expect("subscribe");
  bridge.subscribe(s2.clone()).expect("subscribe");
  s1.expect_subscription();
  s2.expect_subscription();

  assert!(bridge.push_upstream(ReentrantPayload {
    bridge: bridge.clone(),
    clones: clones.clone(),
    original_drops: original_drops.clone(),
    is_original: true,
  }));
  s1.request(1);
  assert!(matches!(s1.expect_event(), SubscriberEvent::OnNext(_)));
  assert_eq!(original_drops.load(Ordering::Relaxed), 0, "original stays in ring while s2 still holds cursor");
  s2.request(0);
  match s2.expect_event() {
    | SubscriberEvent::OnError(err) => assert!(err.downcast_ref::<SpecViolationError>().is_some()),
    | _ => panic!("expected SpecViolationError"),
  }
  assert!(clones.load(Ordering::Relaxed) >= 1);
  assert_eq!(original_drops.load(Ordering::Relaxed), 1, "original value must be reclaimed and dropped outside lock");

  let small = FanoutPublisherBridge::<i32>::new(2, 2, SubscriptionTimeoutMode::Cancel).unwrap();
  let holder = TestSubscriber::probe();
  small.subscribe(holder.clone()).expect("subscribe");
  holder.expect_subscription();
  assert!(small.try_push_upstream(10).is_ok());
  assert!(small.try_push_upstream(20).is_ok());
  assert_eq!(small.try_push_upstream(30), Err(30));
}
