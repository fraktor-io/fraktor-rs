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
//! (Pekko v2.0.0, #443).

use fraktor_remote_kernel::kernel::large_message::{LargeMessageError, LargeMessageRouter};

fn make_router() -> LargeMessageRouter {
  let dests = ["/user/large1", "/user/large2", "/user/large3", "/user/largeWildcard*"].map(String::from).to_vec();
  LargeMessageRouter::new(dests, 2, 256 * 1024, 2 * 1024 * 1024).expect("valid router")
}

#[test]
fn not_affect_regular_communication() {
  let mut router = make_router();
  let d = router.enqueue("/user/regular", 10, 0).expect("regular");
  assert_eq!(d.stream_id(), LargeMessageRouter::ORDINARY_STREAM_ID);
  assert!(d.queue_index() >= LargeMessageRouter::ORDINARY_QUEUE_INDEX);
  assert_eq!(router.cached_send_queue_index("/user/regular"), Some(d.queue_index()));
  assert_eq!(
    router.poll_ordinary(d.queue_index() - LargeMessageRouter::ORDINARY_QUEUE_INDEX),
    Some(("/user/regular".into(), 0))
  );
}

#[test]
fn pass_small_regular_messages_over_the_large_message_stream() {
  let mut router = make_router();
  let d = router.enqueue("/user/large1", 11, 0).expect("large1");
  assert_eq!(
    (d.stream_id(), d.queue_index()),
    (LargeMessageRouter::LARGE_STREAM_ID, LargeMessageRouter::LARGE_QUEUE_INDEX)
  );
  assert_eq!(router.cached_send_queue_index("/user/large1"), Some(LargeMessageRouter::LARGE_QUEUE_INDEX));
  assert_eq!(router.poll_large(), Some(("/user/large1".into(), 0)));
}

#[test]
fn accept_wildcard_suffixes_in_actor_path() {
  let mut router = make_router();
  let d = router.enqueue("/user/largeWildcard123", 12, 0).expect("wildcard");
  assert_eq!(
    (d.stream_id(), d.queue_index()),
    (LargeMessageRouter::LARGE_STREAM_ID, LargeMessageRouter::LARGE_QUEUE_INDEX)
  );
  assert_eq!(router.cached_send_queue_index("/user/largeWildcard123"), Some(LargeMessageRouter::LARGE_QUEUE_INDEX));
  assert_eq!(router.poll_large(), Some(("/user/largeWildcard123".into(), 0)));
}

#[test]
fn allow_for_normal_communication_while_simultaneously_sending_large_messages() {
  let mut router = make_router();
  let large_bytes = 2_000_000;
  let large_d = router.enqueue("/user/large2", 20, large_bytes).expect("large payload fits stream 3");
  assert_eq!((large_d.stream_id(), large_d.max_frame_size()), (LargeMessageRouter::LARGE_STREAM_ID, 2 * 1024 * 1024));
  assert_eq!(
    router.enqueue("/user/regular2", 21, large_bytes),
    Err(Box::new(LargeMessageError::FrameExceedsBudget {
      stream_id: LargeMessageRouter::ORDINARY_STREAM_ID,
      payload_len: large_bytes,
      max_frame_size: 256 * 1024,
    }))
  );

  let mut lane = 0;
  for _ in 0..3 {
    let reg_d = router.enqueue("/user/regular2", 21, 0).expect("ordinary ping");
    assert_eq!(reg_d.stream_id(), LargeMessageRouter::ORDINARY_STREAM_ID);
    lane = reg_d.queue_index() - LargeMessageRouter::ORDINARY_QUEUE_INDEX;
  }
  for _ in 0..3 {
    assert_eq!(router.poll_ordinary(lane), Some(("/user/regular2".into(), 0)));
  }
  assert_eq!((router.pending_ordinary(), router.pending_large()), (0, 1));
  assert_eq!(router.poll_large(), Some(("/user/large2".into(), large_bytes)));
  assert_eq!(router.cached_send_queue_index("/user/large2"), Some(LargeMessageRouter::LARGE_QUEUE_INDEX));
  assert!(
    router.cached_send_queue_index("/user/regular2").expect("cached") >= LargeMessageRouter::ORDINARY_QUEUE_INDEX
  );
}
