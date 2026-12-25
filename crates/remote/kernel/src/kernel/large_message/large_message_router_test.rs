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

use alloc::{boxed::Box, string::String, vec};

use fraktor_actor_kernel::kernel::collections::wildcard_index::WildcardIndexError;
use fraktor_remote_kernel_domain::association_state::{OutboundMessageKind, OutboundSendDecision};

use super::LargeMessageRouter;
use crate::kernel::large_message::LargeMessageError;

const FRAME: usize = LargeMessageRouter::<()>::DEFAULT_MAX_FRAME_SIZE;
const LARGE_FRAME: usize = LargeMessageRouter::<()>::DEFAULT_MAX_LARGE_FRAME_SIZE;

fn stream_of(router: &mut LargeMessageRouter<()>, path: &str) -> u8 {
  let OutboundSendDecision::Route { stream_id, .. } =
    router.evaluate_route(OutboundMessageKind::UserMessage, false, path, 0)
  else {
    panic!("{path} was dropped");
  };
  assert_eq!(router.select_route(path, 0).stream_id(), stream_id, "{path}");
  stream_id
}

fn invalid(pattern: &str) -> Box<LargeMessageError> {
  let element = String::from(pattern.rsplit('/').next().expect("last segment"));
  Box::new(LargeMessageError::InvalidDestination(WildcardIndexError::DoubleWildcardAsSuffix { element }))
}

#[test]
fn destinations_match_segment_by_segment() {
  let cases = [
    ("/user/*/worker", "/user/team/worker", true),
    ("/user/*/worker", "/user/team/other", false),
    ("/user/*/worker", "/user/team/x/worker", false),
    ("/user/large*", "/user/large1", true),
    ("/user/large*", "/user/large1/child", false),
    ("/user/tree/**", "/user/tree/a/b", true),
    ("/user/tree/**", "/user/other/a", false),
    ("/user/exact", "/user/exact", true),
    ("/user/exact", "/user/exact1", false),
  ];
  for (pattern, path, matches) in cases {
    let mut priority =
      LargeMessageRouter::with_defaults().with_priority_destinations(vec![pattern.into()]).expect("valid destination");
    let mut large = LargeMessageRouter::new(vec![pattern.into()], 1, FRAME, LARGE_FRAME).expect("valid destination");

    assert_eq!(stream_of(&mut priority, path), if matches { 1 } else { 2 }, "priority {pattern} {path}");
    assert_eq!(stream_of(&mut large, path), if matches { 3 } else { 2 }, "large {pattern} {path}");
  }
}

#[test]
fn double_wildcard_as_a_suffix_is_rejected() {
  let pattern = "/user/foo**";
  let priority = LargeMessageRouter::<()>::with_defaults().with_priority_destinations(vec![pattern.into()]);
  let large = LargeMessageRouter::<()>::new(vec![pattern.into()], 1, FRAME, LARGE_FRAME);

  assert_eq!(priority.err(), Some(invalid(pattern)));
  assert_eq!(large.err(), Some(invalid(pattern)));
}
