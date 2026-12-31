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

//! What only `boundary::FanoutPublisherBridge` does, the bridge of `StreamMaterializer::create_fanout_publisher`.
//! `fanout_publisher_behavior_spec` and `fanout_publisher_sink_test` check the stage of `Sink::as_publisher(true)`.

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc,
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, StreamAttributes, SubscriptionTimeoutMode},
  boundary::{FanoutPublisherBridge, Publisher},
  error::SpecViolationError,
  materializer::StreamMaterializer,
};
use fraktor_stream_testkit::testkit::{SubscriberEvent, TestSubscriber};

/// A time that goes back does not move the subscription clock, and derived materializers share it (#2535).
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
fn an_element_is_cloned_and_dropped_outside_the_lock_of_the_bridge() {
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
}

#[test]
fn a_full_bridge_gives_the_element_back() {
  let small = FanoutPublisherBridge::<i32>::new(2, 2, SubscriptionTimeoutMode::Cancel).unwrap();
  let holder = TestSubscriber::probe();
  small.subscribe(holder.clone()).expect("subscribe");
  holder.expect_subscription();
  assert!(small.try_push_upstream(10).is_ok());
  assert!(small.try_push_upstream(20).is_ok());
  assert_eq!(small.try_push_upstream(30), Err(30));
}
