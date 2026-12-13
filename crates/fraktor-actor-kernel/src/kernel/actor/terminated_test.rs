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

//! Unit tests for [`Terminated`](super::Terminated).

use alloc::sync::Arc;

use crate::kernel::actor::actor_path::ActorPath;
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::tests::ChannelBoundary;

use super::Terminated;

fn actor_ref(id: u64) -> ActorRef {
  let path = ActorPath::from_string("pekko://test/user/target").expect("a valid path");
  ActorRef::new(id, 0, Arc::new(path), Arc::new(ChannelBoundary::new()))
}

#[test]
fn notices_of_the_same_target_are_equal_whatever_the_flags() {
  let target = actor_ref(1);
  assert_eq!(Terminated::new(target.clone(), false, false), Terminated::new(target, true, true));
}

#[test]
fn notices_of_different_targets_are_not_equal() {
  assert_ne!(Terminated::new(actor_ref(1), false, false), Terminated::new(actor_ref(2), false, false));
}
