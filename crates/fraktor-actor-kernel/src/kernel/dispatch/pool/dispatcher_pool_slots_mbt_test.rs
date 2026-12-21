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

//! #1565: replays `crates/fraktor-actor/specs/dispatcher_pool_slots.qnt`
//! traces (written by scripts/quint_run_fixtures.py) on a real
//! [`DispatcherPool`](super::super::DispatcherPool): each action of the run is
//! done on the pool, and the slots and the tickets they keep are compared with
//! the trace state after every step.

use alloc::{format, string::String, vec::Vec};

use serde::Deserialize;

use super::{pool, Counting};
use crate::kernel::{dispatch::pool::DispatcherPool, sync::Arc};

#[derive(Deserialize, PartialEq, Debug)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
  live1: bool,
  live2: bool,
  kept1: i64,
  kept2: i64,
  next_slot: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  removed_slots_leave_the_table_test: Vec<State>,
}

fn states(fixture: &str) -> Vec<State> {
  itf::from_str::<Traces>(fixture).expect("decode the dispatcher pool slot traces").removed_slots_leave_the_table_test
}

/// What the pool shows of a pinned slot: whether it has an executor, and how
/// many tickets it keeps.
fn observe(pool: &DispatcherPool, slot: Option<usize>) -> (bool, i64) {
  let Some(slot) = slot else {
    return (false, 0);
  };
  let (has_executor, kept) =
    pool.slots.with(|slots| (slots.executors.contains_key(&slot), slots.parked.get(&slot).copied().unwrap_or(0)));
  (has_executor, i64::try_from(kept).expect("a small count"))
}

/// Does each action of `states` on a pool, and returns the first state the
/// pool does not match, or `None`.
fn difference(states: &[State]) -> Option<String> {
  let pool = pool();
  let mut pinned: [Option<usize>; 2] = [None, None];
  for state in states {
    match state.action.as_str() {
      | "init" => {},
      | "addPinned" => {
        let slot = pool.add(Arc::new(Counting::default()));
        let free = pinned.iter_mut().find(|slot| slot.is_none()).expect("two pinned actors at most");
        *free = Some(slot);
      },
      | "parkFirst" => pool.park(pinned[0].expect("the first actor was made")),
      | "parkSecond" => pool.park(pinned[1].expect("the second actor was made")),
      | "removeFirst" => pool.remove(pinned[0].expect("the first actor was made")),
      | "removeSecond" => pool.remove(pinned[1].expect("the second actor was made")),
      // The pool takes the tickets and the executor out in one step under
      // one lock, so the model's second step of `remove` is already done.
      | "dropFirstExecutor" | "dropSecondExecutor" => {},
      | other => panic!("the replay has no action {other}"),
    }
    let (live1, kept1) = observe(&pool, pinned[0]);
    let (live2, kept2) = observe(&pool, pinned[1]);
    let next_slot = i64::try_from(pool.next_slot.load(portable_atomic::Ordering::Acquire)).expect("a small slot");
    let seen = State { action: state.action.clone(), live1, live2, kept1, kept2, next_slot };
    if &seen != state {
      return Some(format!("after {}: the trace has {state:?}, the pool {seen:?}", state.action));
    }
  }
  None
}

#[test]
fn dispatcher_pool_slots_replay() {
  let states = states(include_str!("../../../../../fraktor-actor/tests/dispatcher_pool_slots_traces.json"));
  if let Some(difference) = difference(&states) {
    panic!("{difference}");
  }
}

// Negative control: the mutant, written by scripts/quint_run_fixtures.py,
// keeps the tickets of a removed slot, as before #1565, and what the real pool
// does is not its run.
#[test]
fn dispatcher_pool_slots_replay_rejects_the_keeps_removed_slots_mutant() {
  let states =
    states(include_str!("../../../../../fraktor-actor/tests/dispatcher_pool_slots_keeps_removed_slots_traces.json"));
  let difference = difference(&states);
  assert!(difference.as_deref().is_some_and(|text| text.starts_with("after removeFirst")), "{difference:?}");
}
