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

use super::harness::{counted, report, sink, steady, Counts};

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
/// to pay for.
#[test]
fn the_life_of_a_child_keeps_to_its_counts() {
  let [spawn, stop] = [false, true].map(|stops| children(3, stops) - children(2, stops));
  report("spawn of a child", &spawn);
  report("stop of a child", &stop);
  assert_eq!(spawn, Counts { allocations: 18, sections: 6, submitted: 1 });
  assert_eq!(stop, Counts { allocations: 2, sections: 9, submitted: 1 });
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
  assert_eq!(spawn, Counts { allocations: 28, sections: 18, submitted: 2 });
  assert_eq!(stop, Counts { allocations: 4, sections: 16, submitted: 3 });
}
