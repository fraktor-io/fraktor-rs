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

//! What a replay does with the state of an aggregate: it moves the state from one event to the next, and
//! copies it only when a signal handler could still ask for the one before (#3166).

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_actor_typed::{
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
};
use fraktor_persistence_kernel::{journal::JournalSettings, snapshot::SnapshotStoreSettings};
use fraktor_persistence_typed::{
  signal::{EffectorSignal, EventSourcedSignal},
  EventSourcedEffector, EventSourcedEffectorConfig,
};

use crate::{
  aggregate_fixture::{run_until_idle, Event, IdAdapter},
  four_phase_pekko_spec::{build_kit, seed_events, MemJournal, MemSnapshotStore},
};

/// A state that counts its copies.
struct Counted {
  ids: Vec<u64>,
  copies: Arc<AtomicUsize>,
}

impl Clone for Counted {
  fn clone(&self) -> Self {
    self.copies.fetch_add(1, Ordering::SeqCst);
    Self { ids: self.ids.clone(), copies: Arc::clone(&self.copies) }
  }
}

type Seen = Arc<Mutex<Vec<(&'static str, Vec<u64>)>>>;

/// The configuration of an aggregate whose event handler panics at the event `broken`, after it has
/// changed its state.
fn counted(copies: &Arc<AtomicUsize>, broken: Option<u64>) -> EventSourcedEffectorConfig<Counted, Event> {
  let copies = Arc::clone(copies);
  EventSourcedEffectorConfig::new(
    "counted",
    move || Counted { ids: Vec::new(), copies: Arc::clone(&copies) },
    move |mut state: Counted, event: &Event| {
      state.ids.push(event.0);
      assert_ne!(Some(event.0), broken, "broken event");
      state
    },
    IdAdapter,
  )
}

fn recovering(config: EventSourcedEffectorConfig<Counted, Event>, seen: &Seen) -> Behavior<()> {
  let seen = Arc::clone(seen);
  EventSourcedEffector::behavior(config, move |_, state: &Counted, _| {
    seen.lock().expect("seen").push(("recovered", state.ids.clone()));
    Ok(Behaviors::receive_message(|()| Behaviors::same()))
  })
}

/// Recovers from `events` and returns whether the aggregate has stopped.
fn recover(events: &[u64], behavior: Behavior<()>) -> bool {
  let (journal, snaps) = (MemJournal::default(), MemSnapshotStore::default());
  let kit = build_kit("Counted", &journal, &snaps, JournalSettings::new(), SnapshotStoreSettings::new(), 1, false);
  seed_events(&kit, "counted", events);
  let actor = kit.spawn(behavior);
  run_until_idle(&kit);
  kit.system().classic().is_actor_terminated(&actor.to_classic().expect("classic"))
}

#[test]
fn should_replay_events_without_a_copy_of_the_state() {
  for count in [0, 1, 50] {
    let events: Vec<u64> = (1..=count).collect();
    let (copies, seen) = (Arc::new(AtomicUsize::new(0)), Seen::default());
    let stopped = recover(&events, recovering(counted(&copies, None), &seen));
    assert!(!stopped);
    assert_eq!(*seen.lock().expect("seen"), [("recovered", events)]);
    assert_eq!(copies.load(Ordering::SeqCst), 0, "copies while {count} events are replayed");
  }
}

/// Without a signal handler nobody can ask for the state that the broken event has taken along.
#[test]
fn should_stop_after_a_broken_event_without_a_signal_handler() {
  let (copies, seen) = (Arc::new(AtomicUsize::new(0)), Seen::default());
  let stopped = recover(&[1, 2, 3], recovering(counted(&copies, Some(2)), &seen));
  assert!(stopped);
  assert!(seen.lock().expect("seen").is_empty());
  assert_eq!(copies.load(Ordering::SeqCst), 0);
}

/// Pekko hands the state before the broken event to the handler of `RecoveryFailed`
/// (`ReplayingEvents.scala:271`), so here one has to be kept.
#[test]
fn should_show_a_signal_handler_the_state_before_a_broken_event() {
  let (copies, seen) = (Arc::new(AtomicUsize::new(0)), Seen::default());
  let noted = Arc::clone(&seen);
  let config = counted(&copies, Some(3)).with_signal_handler(move |state, signal| {
    let name = match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => "failed",
      | _ => "other",
    };
    noted.lock().expect("seen").push((name, state.ids.clone()));
    Ok(true)
  });
  let stopped = recover(&[1, 2, 3], recovering(config, &seen));
  assert!(stopped);
  assert_eq!(*seen.lock().expect("seen"), [("failed", vec![1, 2]), ("other", vec![1, 2])]);
}
