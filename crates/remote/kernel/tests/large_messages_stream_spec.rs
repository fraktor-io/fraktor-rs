// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/LargeMessagesStreamSpec.scala`
//! (Pekko v2.0.0, #443, #2801).

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
}

mod large_messages_stream {
  mod replay;
}

use fraktor_remote_kernel::kernel::large_message::{LargeMessageError, LargeMessageRouter};

#[derive(Debug, Clone, PartialEq, Eq)]
struct TestEnvelope {
  recipient: String,
  payload: Vec<u8>,
}

impl TestEnvelope {
  fn new(recipient: &str, payload: Vec<u8>) -> Self {
    Self { recipient: recipient.to_owned(), payload }
  }
}

fn make_router() -> LargeMessageRouter<TestEnvelope> {
  let dests = ["/user/large1", "/user/large2", "/user/large3", "/user/largeWildcard*"].map(String::from).to_vec();
  LargeMessageRouter::new(dests, 2, 256 * 1024, 2 * 1024 * 1024).expect("valid router")
}

#[test]
fn not_affect_regular_communication() {
  let mut router = make_router();
  let env = TestEnvelope::new("/user/regular", b"hello".to_vec());
  let d = router.enqueue("/user/regular", 10, env.payload.len(), env.clone()).expect("regular");
  assert_eq!(d.stream_id(), LargeMessageRouter::<TestEnvelope>::ORDINARY_STREAM_ID);
  assert!(d.queue_index() >= LargeMessageRouter::<TestEnvelope>::ORDINARY_QUEUE_INDEX);
  assert_eq!(router.cached_send_queue_index("/user/regular"), Some(d.queue_index()));
  assert_eq!(
    router.poll_ordinary(d.queue_index() - LargeMessageRouter::<TestEnvelope>::ORDINARY_QUEUE_INDEX),
    Some(env)
  );
}

#[test]
fn pass_small_regular_messages_over_the_large_message_stream() {
  let mut router = make_router();
  let env = TestEnvelope::new("/user/large1", b"small".to_vec());
  let d = router.enqueue("/user/large1", 11, env.payload.len(), env.clone()).expect("large1");
  assert_eq!(
    (d.stream_id(), d.queue_index()),
    (LargeMessageRouter::<TestEnvelope>::LARGE_STREAM_ID, LargeMessageRouter::<TestEnvelope>::LARGE_QUEUE_INDEX)
  );
  assert_eq!(
    router.cached_send_queue_index("/user/large1"),
    Some(LargeMessageRouter::<TestEnvelope>::LARGE_QUEUE_INDEX)
  );
  assert_eq!(router.poll_large(), Some(env));
}

#[test]
fn accept_wildcard_suffixes_in_actor_path() {
  let mut router = make_router();
  let env = TestEnvelope::new("/user/largeWildcard123", b"wild".to_vec());
  let d = router.enqueue("/user/largeWildcard123", 12, env.payload.len(), env.clone()).expect("wildcard");
  assert_eq!(
    (d.stream_id(), d.queue_index()),
    (LargeMessageRouter::<TestEnvelope>::LARGE_STREAM_ID, LargeMessageRouter::<TestEnvelope>::LARGE_QUEUE_INDEX)
  );
  assert_eq!(
    router.cached_send_queue_index("/user/largeWildcard123"),
    Some(LargeMessageRouter::<TestEnvelope>::LARGE_QUEUE_INDEX)
  );
  assert_eq!(router.poll_large(), Some(env));
}

#[test]
fn allow_for_normal_communication_while_simultaneously_sending_large_messages() {
  let mut router = make_router();
  let large_bytes = 2_000_000;
  let large_env = TestEnvelope::new("/user/large2", vec![0xAB; 16]);
  let large_d =
    router.enqueue("/user/large2", 20, large_bytes, large_env.clone()).expect("large payload fits stream 3");
  assert_eq!(
    (large_d.stream_id(), large_d.max_frame_size()),
    (LargeMessageRouter::<TestEnvelope>::LARGE_STREAM_ID, 2 * 1024 * 1024)
  );
  assert_eq!(
    router.enqueue("/user/regular2", 21, large_bytes, TestEnvelope::new("/user/regular2", vec![])),
    Err(Box::new(LargeMessageError::FrameExceedsBudget {
      stream_id: LargeMessageRouter::<TestEnvelope>::ORDINARY_STREAM_ID,
      payload_len: large_bytes,
      max_frame_size: 256 * 1024,
    }))
  );

  let mut lane = 0;
  for i in 0u8..3 {
    let reg_env = TestEnvelope::new("/user/regular2", vec![i]);
    let reg_d = router.enqueue("/user/regular2", 21, reg_env.payload.len(), reg_env).expect("ordinary ping");
    assert_eq!(reg_d.stream_id(), LargeMessageRouter::<TestEnvelope>::ORDINARY_STREAM_ID);
    lane = reg_d.queue_index() - LargeMessageRouter::<TestEnvelope>::ORDINARY_QUEUE_INDEX;
  }
  for i in 0u8..3 {
    assert_eq!(router.poll_ordinary(lane), Some(TestEnvelope::new("/user/regular2", vec![i])));
  }
  assert_eq!((router.pending_ordinary(), router.pending_large()), (0, 1));
  assert_eq!(router.poll_large(), Some(large_env));
  assert_eq!(
    router.cached_send_queue_index("/user/large2"),
    Some(LargeMessageRouter::<TestEnvelope>::LARGE_QUEUE_INDEX)
  );
  assert!(
    router.cached_send_queue_index("/user/regular2").expect("cached")
      >= LargeMessageRouter::<TestEnvelope>::ORDINARY_QUEUE_INDEX
  );
}
