// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `EventSourcedStashOverflowSpec.scala:33-106` over the stepping journal. It reproduces Akka issue #29401.

mod event_sourced_behavior {
  mod stepping_journal;
  mod stepping_kit;

  pub(crate) use stepping_kit::{step, stepping_journal, stepping_test_kit};
}

use std::{num::NonZeroU64, time::Duration};

use event_sourced_behavior::{step, stepping_journal, stepping_test_kit};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_kernel::journal::JournalSettings;
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior};

/// Enough to fail on the stack size.
const STASH_CAPACITY: usize = 20_000;

#[derive(Clone, Debug, PartialEq)]
struct Done;

#[derive(Clone)]
struct DoNothing(ActorRef<Done>);

/// `EventSourcedStashOverflowSpec.scala:35-54`, with the stash settings of lines 56-66.
fn event_sourced_string_list(persistence_id: &str) -> Behavior<DoNothing> {
  let capacity = NonZeroU64::new(STASH_CAPACITY as u64).expect("a positive capacity");
  EventSourcedBehavior::new(
    persistence_id,
    Vec::new(),
    |_: &Vec<String>, DoNothing(reply_to): &DoNothing| {
      let reply_to = reply_to.clone();
      Effect::persist_all(Vec::new()).then_run(move |_| reply_to.tell(Done))
    },
    |mut state: Vec<String>, event: &String| {
      state.insert(0, event.clone());
      state
    },
  )
  .with_stash_capacity(capacity)
  .with_stash_overflow_failure(false)
  .into_behavior()
}

/// `EventSourcedStashOverflowSpec.scala:78-102`.
#[test]
fn not_cause_stack_overflow() {
  let kit = stepping_test_kit("EventSourcedStashOverflowSpec", JournalSettings::new());
  let es = kit.spawn(event_sourced_string_list("id-1"));
  let probe = kit.create_test_probe();
  let journal = stepping_journal(&kit);
  let dropped = kit.create_dropped_message_probe();

  for _ in 0..=STASH_CAPACITY * 2 {
    es.tell(DoNothing(probe.actor_ref().clone()));
  }
  // The stash is full while the actor waits for the journal. This checks only one of the many
  // dropped messages.
  dropped.receive_message();
  // The recovery completes after this one step.
  step(&kit, &journal);

  // The exact number is racy, but at least the first full stash completes.
  probe.receive_messages_within(STASH_CAPACITY, Duration::from_secs(30));
}
