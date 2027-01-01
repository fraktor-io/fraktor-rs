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

//! Values of the user that wait in a mailbox, before the start of an actor, for an execution
//! context, in a supervision decision or in the cell of an actor, and that panic as their owner lets
//! go of them (#4089). A second panic while the first one unwinds aborts the process. So every case
//! runs in a child process of this binary, whose end is part of the check.
//!
//! Not a port of a Pekko case: Pekko leaves these values to the garbage collector, which fails nobody.

pub(super) mod owners_test;

use alloc::{boxed::Box, sync::Arc};
use std::panic::{catch_unwind, panic_any, AssertUnwindSafe};

use self::owners_test::{owner, Owner, Place};
use crate::kernel::collections::user_value_drop_test::{in_a_child_process_of, Bomb, Bombs, OwnPanic};

/// How often something is put into an owner. The second panic is the one that aborts.
const PUTS: usize = 2;

fn filled(place: Place, bombs: &Bombs) -> Box<dyn Owner<Bomb>> {
  let mut owner = owner(place, Arc::new(|| panic_any(OwnPanic)));
  for _ in 0..PUTS {
    owner.put((0..place.values_per_put()).map(|_| bombs.bomb(1)).collect());
  }
  owner
}

/// The owner at `place` goes, by itself and behind a panic of its own.
fn lets_go(place: Place, bombs: &Bombs) {
  bombs.go_with(PUTS * place.values_per_put(), || {
    let mut owner = filled(place, bombs);
    owner.settle();
    owner
  });
}

/// Whoever gets the first value of the owner at `place` keeps it and panics.
fn breaks_off(place: Place, bombs: &Bombs) {
  let owner = filled(place, bombs);
  bombs.go_off(PUTS - 1, || {
    let outcome = catch_unwind(AssertUnwindSafe(|| owner.hand_on()));
    assert!(outcome.is_err_and(|payload| payload.is::<OwnPanic>()), "the panic of the receiver goes on");
  });
}

macro_rules! cases {
  ($($name:ident: $act:ident $place:ident,)*) => {
    $(
      #[test]
      fn $name() {
        in_a_child_process_of(module_path!(), stringify!($name), |bombs| $act(Place::$place, bombs));
      }
    )*
  };
}

cases! {
  messages_on_the_list_of_the_senders_go_one_by_one: lets_go Incoming,
  a_batch_ahead_of_the_others_goes_one_by_one: lets_go Front,
  messages_in_the_buffer_of_the_consumer_go_one_by_one: lets_go Buffer,
  messages_that_came_after_the_last_drain_go_one_by_one: lets_go Late,
  messages_that_came_during_the_start_go_one_by_one: lets_go Start,
  tasks_that_wait_for_their_caller_go_one_by_one: lets_go Tasks,
  the_sends_of_a_supervision_decision_go_one_by_one: lets_go Sends,
  the_stash_of_a_cell_goes_one_by_one: lets_go Stash,
  the_failures_of_children_in_a_cell_go_one_by_one: lets_go Failures,
  the_system_messages_that_a_cell_set_aside_go_one_by_one: lets_go SystemStash,
  the_messages_that_an_actor_is_done_with_go_one_by_one: lets_go Discarded,
  the_deferred_replies_of_a_cell_go_one_by_one: lets_go Replies,
  dead_letters_that_fail_drop_the_other_late_messages_one_by_one: breaks_off Late,
  a_start_that_fails_drops_the_other_messages_one_by_one: breaks_off Start,
  a_supervision_send_that_fails_drops_the_others_one_by_one: breaks_off Sends,
}
