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

//! Port of Pekko v2.0.0 `DurableStateRevisionSpec`
//! (`persistence-typed-tests/src/test/scala/org/apache/pekko/persistence/typed/state/scaladsl/`).

use std::sync::Arc;

use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_persistence_testkit::memory::InMemoryDurableStateStore;
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::{DurableStateSignal, StateEffectorSignal, StateSourcedEffectorConfig},
};

use crate::{
  effector::{lost_messages, run_until_idle},
  state_sourced_effector::{AsText, Fixture, InStore, Total},
};

const NORMAL: u64 = 1;
const STASHING: u64 = 2;

type Commands = DurableStateBehavior<&'static str, Total>;

/// `DurableStateRevisionSpec.durableState`.
fn durable_state(fixture: &Fixture, store: &InMemoryDurableStateStore, id: &str) -> Commands {
  let (log, signals) = (fixture.log.clone(), fixture.log.clone());
  let config = StateSourcedEffectorConfig::new(id, || Total::new(0), AsText).in_store("test.state", store);
  DurableStateBehavior::from_config(config, move |state, command, effector| -> Effect<Total> {
    let revision = Commands::last_sequence_number(effector);
    match *command {
      | "unstash" if state.0 == STASHING => {
        log.note(format!("{revision} unstash"));
        Effect::persist(Total::new(NORMAL)).then_unstash_all()
      },
      | _ if state.0 == STASHING => Effect::stash().into(),
      | "cmd" => {
        log.note(format!("{revision} on command"));
        let (log, effector) = (log.clone(), effector.clone());
        let note = move |_: &Total| log.note(format!("{} then run", Commands::last_sequence_number(&effector)));
        Effect::persist(Total::new(NORMAL)).then_run(note).into()
      },
      | "stash" => {
        log.note(format!("{revision} stash"));
        Effect::persist(Total::new(STASHING)).into()
      },
      | _ => Effect::persist(Total::new(NORMAL)).into(),
    }
  })
  .receive_signal(move |_, signal, revision| {
    let is_completed = matches!(signal, StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted));
    if is_completed {
      signals.note(format!("{revision} on recovery complete"));
    }
    Ok(is_completed)
  })
}

fn spawn(fixture: &Fixture, behavior: Commands) -> ActorRef<&'static str> {
  let actor = fixture.kit.spawn(behavior.into_behavior());
  run_until_idle(&fixture.kit);
  actor
}

fn send(fixture: &Fixture, actor: &ActorRef<&'static str>, commands: &[&'static str]) -> String {
  for command in commands {
    actor.tell(command);
  }
  run_until_idle(&fixture.kit);
  fixture.log.take().join(", ")
}

#[test]
fn be_accessible_in_the_handlers() {
  let (fixture, store) = (Fixture::new(), InMemoryDurableStateStore::new());
  let actor = spawn(&fixture, durable_state(&fixture, &store, "pid-1"));
  assert_eq!(send(&fixture, &actor, &["cmd"]), "0 on recovery complete, 0 on command, 1 then run");
  assert_eq!(send(&fixture, &actor, &["cmd"]), "1 on command, 2 then run");
  fixture.kit.stop(&actor);

  let again = spawn(&fixture, durable_state(&fixture, &store, "pid-1"));
  assert_eq!(send(&fixture, &again, &["cmd"]), "2 on recovery complete, 2 on command, 3 then run");
}

#[test]
fn be_available_while_unstashing() {
  let fixture = Fixture::new();
  let actor = spawn(&fixture, durable_state(&fixture, &Arc::default(), "pid-2"));
  assert_eq!(
    send(&fixture, &actor, &["stash", "cmd", "cmd", "cmd", "unstash"]),
    "0 on recovery complete, 0 stash, 1 unstash, 2 on command, 3 then run, 3 on command, 4 then run, 4 on command, \
     5 then run"
  );
}

#[test]
fn not_fail_when_snapshotting() {
  let fixture = Fixture::new();
  let actor = spawn(&fixture, durable_state(&fixture, &Arc::default(), "pid-3"));
  assert_eq!(
    send(&fixture, &actor, &["cmd", "snapshot", "cmd"]),
    "0 on recovery complete, 0 on command, 1 then run, 2 on command, 3 then run"
  );
}

#[test]
fn discard_when_custom_stash_has_reached_limit_with_default_dropped_setting() {
  const LIMIT: u64 = 100;
  let fixture = Fixture::new();
  let lost = lost_messages::<&'static str>(&fixture.kit);
  let behavior = durable_state(&fixture, &Arc::default(), "pid-4");
  let actor = spawn(&fixture, behavior.with_stash_capacity(LIMIT.try_into().expect("not zero")));
  assert_eq!(send(&fixture, &actor, &["stash"]), "0 on recovery complete, 0 stash");
  for _ in 0..=LIMIT {
    assert_eq!(send(&fixture, &actor, &["cmd"]), "");
  }
  assert_eq!(*lost.lock().expect("lost"), ["dropped"]);
  let handled: Vec<_> = (2..LIMIT + 2).map(|n| format!("{n} on command, {} then run", n + 1)).collect();
  assert_eq!(send(&fixture, &actor, &["unstash"]), format!("1 unstash, {}", handled.join(", ")));
  assert_eq!(send(&fixture, &actor, &["cmd"]), "102 on command, 103 then run");
}

#[derive(Clone)]
enum UserStashCommand {
  Read(u64),
  Unstash,
}

#[test]
fn unstash_a_large_read_only_batch_in_order_and_process_subsequent_commands() {
  const SIZE: u64 = 5000;
  let fixture = Fixture::new();
  let log = fixture.log.clone();
  let handler = move |read_enabled: &bool, command: &UserStashCommand| -> Effect<bool> {
    match command {
      | UserStashCommand::Read(_) if !read_enabled => Effect::stash().into(),
      | UserStashCommand::Read(index) => {
        let (log, reply) = (log.clone(), index.to_string());
        Effect::none().then_run(move |_| log.note(reply)).into()
      },
      | UserStashCommand::Unstash => Effect::persist(true).then_unstash_all(),
    }
  };
  let actor = fixture.kit.spawn(
    DurableStateBehavior::new("read-only-user-stash", false, handler)
      .in_store("test.state", &InMemoryDurableStateStore::new())
      .with_stash_capacity(SIZE.try_into().expect("not zero"))
      .into_behavior(),
  );
  run_until_idle(&fixture.kit);
  (1..=SIZE).for_each(|index| actor.tell(UserStashCommand::Read(index)));
  run_until_idle(&fixture.kit);
  assert!(fixture.log.take().is_empty());
  actor.tell(UserStashCommand::Unstash);
  run_until_idle(&fixture.kit);
  assert!(fixture.log.take().into_iter().eq((1..=SIZE).map(|index| index.to_string())));
  actor.tell(UserStashCommand::Read(SIZE + 1));
  run_until_idle(&fixture.kit);
  assert_eq!(fixture.log.take(), [(SIZE + 1).to_string()]);
}
