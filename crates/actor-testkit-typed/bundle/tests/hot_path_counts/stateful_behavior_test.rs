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

//! Allocation cost of mutating an actor in place.

use fraktor_actor_typed_kernel::{adapter::classic::ClassicActorContextOps, behavior::Behaviors, props::Props};

use super::harness::Path;

#[test]
fn a_stateful_receive_mut_message_incurs_zero_heap_allocations_on_same() {
  let path = Path::of("stateful", |rig| {
    let behavior = Behaviors::setup(|_| {
      Behaviors::receive_mut(0_u64, |count, _, value: u64| {
        *count += value;
        assert!(*count > 0);
        Behaviors::same()
      })
    });
    let child = rig.inside(|context| context.spawn_anonymous(behavior, &Props::empty()));
    move || child.tell(1)
  });
  assert_eq!(path.delivery().allocations, 0);
}
