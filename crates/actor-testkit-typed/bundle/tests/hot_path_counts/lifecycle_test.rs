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

//! What the creation and the end of a classic actor cost.

use super::harness::{
  counted, report, sink, steady, Counts, POOL_SECTIONS_OF_A_HAND_OVER, POOL_SECTIONS_OF_THE_FIRST_HAND_OVER,
};

/// The sections of the pool that make a mailbox an inhabitant of its dispatcher:
/// one of `DispatcherPool::slots` and one of `LazyDispatcherExecutor::state`.
const POOL_SECTIONS_OF_AN_ATTACH: usize = 2;
/// The section of `LazyDispatcherExecutor::state` in which a mailbox leaves.
const POOL_SECTIONS_OF_A_DETACH: usize = 1;

/// Counts what the creation of `count` children, or their end, costs with
/// everything that follows from it.
fn children(count: usize, stops: bool) -> Counts {
  counted("children", |rig| {
    steady(|| {
      let mut children = Vec::new();
      let spawned = rig.count(|rig| {
        children = rig.inside(move |context| (0..count).map(|_| context.actor_of_anonymous(sink())).collect());
      });
      let stopped = rig.count(|rig| {
        rig.inside(move |context| children.iter().for_each(|child| context.stop(child)));
      });
      if stops {
        stopped
      } else {
        spawned
      }
    })
  })
}

/// The children of `benchmarks/actor-compare` are created this way. The third
/// child has neither the first entry of a table nor the first run of a parent
/// to pay for. Three allocations belong to the first hand-over of its mailbox:
/// the `ExecutorLink`, its way into the system, and the place that keeps it (#101).
/// The queue is the mailbox's own, and nobody takes a lock for it (#2416).
#[test]
fn the_life_of_a_child_keeps_to_its_counts() {
  let [spawn, stop] = [false, true].map(|stops| children(3, stops) - children(2, stops));
  report("spawn of a child", &spawn);
  report("stop of a child", &stop);
  let pool = POOL_SECTIONS_OF_AN_ATTACH + POOL_SECTIONS_OF_THE_FIRST_HAND_OVER;
  assert_eq!(spawn, Counts { allocations: 18, sections: 4 + pool, submitted: 1 });
  let pool = POOL_SECTIONS_OF_A_DETACH + POOL_SECTIONS_OF_A_HAND_OVER;
  assert_eq!(stop, Counts { allocations: 2, sections: 8 + pool, submitted: 1 });
}

/// `/user` creates and stops such an actor in runs of its own.
#[test]
fn the_life_of_a_top_level_actor_keeps_to_its_counts() {
  let [spawn, stop] = [false, true].map(|stops| {
    counted("top_level", |rig| {
      steady(|| {
        let mut actor = None;
        let spawned = rig.count(|rig| {
          actor = Some(rig.system.actor_of(sink()));
          rig.run_all();
        });
        let actor = actor.expect("an actor");
        let stopped = rig.count(|rig| {
          rig.system.stop(&actor);
          rig.run_all();
        });
        if stops {
          stopped
        } else {
          spawned
        }
      })
    })
  });
  report("spawn of a top-level actor", &spawn);
  report("stop of a top-level actor", &stop);
  let pool = POOL_SECTIONS_OF_AN_ATTACH + POOL_SECTIONS_OF_THE_FIRST_HAND_OVER + POOL_SECTIONS_OF_A_HAND_OVER;
  assert_eq!(spawn, Counts { allocations: 29, sections: 14 + pool, submitted: 2 });
  let pool = POOL_SECTIONS_OF_A_DETACH + 3 * POOL_SECTIONS_OF_A_HAND_OVER;
  assert_eq!(stop, Counts { allocations: 4, sections: 11 + pool, submitted: 3 });
}
