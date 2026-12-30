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

//! When a persistent actor reads its recovery bounds (`Eventsourced.scala:263-277,303-306`).

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};

use super::*;

/// Has bounds that its hooks change.
struct BoundedActor {
  to_sequence_nr: u64,
  log: Arc<Mutex<Vec<String>>>,
}

impl BoundedActor {
  fn note(&self, line: impl Into<String>) {
    self.log.lock().expect("log").push(line.into());
  }
}

impl PersistentActorBehavior for BoundedActor {
  fn persistence_id(&self) -> &str {
    "bounded"
  }

  fn recovery(&self) -> Recovery {
    self.note(format!("recovery to {}", self.to_sequence_nr));
    Recovery::Custom {
      from_snapshot: SnapshotSelectionCriteria::LATEST,
      to_sequence_nr: self.to_sequence_nr,
      replay_max: u64::MAX,
    }
  }

  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.note("pre_start");
    self.to_sequence_nr = 3;
    Ok(())
  }

  fn post_restart(&mut self, _: &mut ActorContext<'_>, _: &FailureCause) -> Result<(), ActorError> {
    self.note("post_restart");
    self.to_sequence_nr = 1;
    Ok(())
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::Event(_)) {
      self.note(format!("event {}", ctx.last_sequence_nr()));
    }
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    Err(IllegalStateError::new("restart".into()).into())
  }
}

/// `aroundPreStart` and `aroundPostRestart` evaluate `recovery` before they call `preStart` and `postRestart`,
/// so the bounds that the hooks set have no effect on the recovery that has been requested.
#[test]
fn recovery_bounds_are_read_once_before_the_hooks_of_a_start_and_a_restart() {
  let mut system = build_system(MemJournal::default());
  let writer = system.actor_of(EventsourcedActor::props(|| SpecActor {
    pid: "bounded".into(),
    log: Arc::default(),
    dest: None,
    overflow: InternalStashOverflowStrategy::ThrowOverflowException,
    internal_cap: None,
  }));
  for event in ["a", "b", "c"] {
    writer.tell(SpecMsg::Persist(event.into()), writer.no_sender());
  }
  system.run_until_idle();

  let log: Arc<Mutex<Vec<String>>> = Arc::default();
  let shared = Arc::clone(&log);
  let actor =
    system.actor_of(EventsourcedActor::props(move || BoundedActor { to_sequence_nr: 2, log: Arc::clone(&shared) }));
  system.run_until_idle();
  let started: Vec<_> = log.lock().expect("log").drain(..).collect();
  assert_eq!(started, ["recovery to 2", "pre_start", "event 1", "event 2"]);

  actor.tell("fail".to_owned(), actor.no_sender());
  system.run_until_idle();
  let restarted: Vec<_> = log.lock().expect("log").drain(..).collect();
  assert_eq!(restarted, ["recovery to 2", "post_restart", "event 1", "event 2"]);
}
