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

//! Tests of [`ChannelBoundary`] that run an actor system on it.

use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::Arc;
use std::sync::Barrier;
use std::thread;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::executor::ShardBoundary;
use fraktor_actor_kernel::kernel::message::{Envelope, Message};

fn system_on(boundary: &Arc<ChannelBoundary>) -> ActorSystem {
  ActorSystem::new("ChannelBoundarySpec", Arc::clone(boundary) as Arc<_>)
}

fn post_hello(boundary: &ChannelBoundary, recipient: &ActorRef, payload: &'static str) {
  boundary.post(Envelope::new(recipient.clone(), Message::new(payload), recipient.clone()));
}

#[test]
fn polling_finds_a_message_that_tell_posted() {
  let boundary = Arc::new(ChannelBoundary::new());
  let system = system_on(&boundary);
  let recipient = system.guardian();

  post_hello(&boundary, &recipient, "hello");

  assert!(boundary.poll().is_some());
}

#[test]
fn polling_within_finds_a_message_that_tell_posted() {
  let boundary = Arc::new(ChannelBoundary::new());
  let system = system_on(&boundary);
  let recipient = system.guardian();

  post_hello(&boundary, &recipient, "hello");

  assert!(boundary.poll_within(TestTimeFactor::from_env().dilated(Duration::from_millis(10))).is_some());
}

#[test]
fn posting_after_close_is_discarded() {
  let boundary = Arc::new(ChannelBoundary::new());
  let system = system_on(&boundary);
  let recipient = system.guardian();

  boundary.close();
  post_hello(&boundary, &recipient, "hello");

  assert!(boundary.poll().is_none());
}

#[test]
fn a_post_racing_close_leaves_nothing_after_the_drain() {
  const POSTERS: usize = 4;
  const POSTS_PER_POSTER: usize = 200;
  const ROUNDS: usize = 200;

  for _ in 0..ROUNDS {
    let boundary = Arc::new(ChannelBoundary::new());
    let system = system_on(&boundary);
    let recipient = system.guardian();
    let barrier = Arc::new(Barrier::new(POSTERS + 1));

    let mut posters = Vec::with_capacity(POSTERS);
    for _ in 0..POSTERS {
      let recipient = recipient.clone();
      let boundary = Arc::clone(&boundary);
      let barrier = Arc::clone(&barrier);
      posters.push(thread::spawn(move || {
        barrier.wait();
        for _ in 0..POSTS_PER_POSTER {
          post_hello(&boundary, &recipient, "racing");
        }
      }));
    }

    barrier.wait();
    boundary.close();
    while boundary.poll().is_some() {}

    for poster in posters {
      poster.join().unwrap();
    }

    assert!(boundary.poll().is_none());
  }
}

#[test]
fn has_pending_reports_a_posted_envelope_until_it_is_taken() {
  let boundary = Arc::new(ChannelBoundary::new());
  let system = system_on(&boundary);
  let recipient = system.guardian();

  assert!(!boundary.has_pending());
  post_hello(&boundary, &recipient, "hello");
  assert!(boundary.has_pending());

  assert!(boundary.poll().is_some());
  assert!(!boundary.has_pending());
}

#[test]
fn has_pending_ignores_a_post_that_close_rejected() {
  let boundary = Arc::new(ChannelBoundary::new());
  let system = system_on(&boundary);
  let recipient = system.guardian();

  boundary.close();
  post_hello(&boundary, &recipient, "hello");

  assert!(!boundary.has_pending());
}
