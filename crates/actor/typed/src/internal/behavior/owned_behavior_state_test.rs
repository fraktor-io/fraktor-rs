// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;

use super::OwnedBehaviorState;
use crate::context::WrongActorContextError;

#[test]
fn only_the_original_path_and_incarnation_can_reborrow_mutable_state() {
  let mut state = OwnedBehaviorState::new(0);
  let owner = ActorPath::from_string("fraktor://system/user/first").unwrap();
  let other = ActorPath::from_string("fraktor://system/user/second").unwrap();
  *state.for_actor(owner.clone(), 7).unwrap() = 42;
  assert_eq!(state.for_actor(other, 7), Err(WrongActorContextError));
  assert_eq!(state.for_actor(owner.clone(), 8), Err(WrongActorContextError));
  assert_eq!(*state.for_actor(owner, 7).unwrap(), 42);
}
