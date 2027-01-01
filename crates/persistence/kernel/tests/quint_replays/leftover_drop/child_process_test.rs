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

//! What ends with values of the user in it: a persistent actor, a replay, a journal, a call and a system.
//!
//! A second panic while the first one unwinds aborts the process. So every case runs in a child
//! process of this binary, whose end is part of the check.
//!
//! Pekko leaves such values to the garbage collector. No failure keeps the end of an actor from its
//! parent there (`actor/dungeon/FaultHandling.scala:247-276`).

use super::{
  child_process::in_a_child_process,
  member::Role,
  notes::Meeting::Aborts,
  place::{Place, Place::*},
  stage::Stage,
};

/// How a persistent actor lets its values go.
#[derive(Clone, Copy, Debug)]
enum Ending {
  Stop,
  Restart,
  FailedWrite,
}

fn ends(name: &str, place: Place, ending: Ending) {
  in_a_child_process(module_path!(), name, || {
    let mut stage = Stage::new(Aborts);
    stage.hold(place);
    assert_eq!(stage.notes.dropped(place), 0, "the values wait");
    match ending {
      | Ending::Stop => stage.stop(Role::Keeper),
      | Ending::Restart => stage.restart(),
      | Ending::FailedWrite => stage.fail_write(),
    }
    assert_eq!(stage.notes.dropped(place), 2, "each value goes once");
    assert_eq!(stage.notes.errors(), 0, "no drop is a failure of the actor");
    assert_eq!(stage.notes.post_stops(), 1, "the last hook runs");
    let notices = usize::from(!matches!(ending, Ending::Restart));
    assert_eq!((stage.notes.parent_told(), stage.notes.watcher_told()), (notices, notices), "the end is told");
    assert_eq!(stage.notes.recoveries(), 2 - notices, "a restart recovers again");
    assert_eq!(stage.notes.failure_hooks(), usize::from(matches!(ending, Ending::FailedWrite)));
    assert_eq!(stage.notes.handled(), 0, "no handler runs");
    assert!(stage.others_run(), "the other actors go on");
  });
}

macro_rules! ending_tests {
  ($($name:ident: $place:ident, $ending:ident;)*) => {
    $(
      #[test]
      fn $name() {
        ends(stringify!($name), $place, Ending::$ending);
      }
    )*
  };
}

ending_tests! {
  handlers_on_a_stop: Handlers, Stop;
  handlers_on_a_restart: Handlers, Restart;
  handlers_on_a_failed_write: Handlers, FailedWrite;
  events_on_a_stop: Events, Stop;
  events_on_a_restart: Events, Restart;
  events_on_a_failed_write: Events, FailedWrite;
  atomic_events_on_a_stop: AtomicEvents, Stop;
  atomic_events_on_a_restart: AtomicEvents, Restart;
  atomic_events_on_a_failed_write: AtomicEvents, FailedWrite;
  deferred_messages_on_a_stop: Deferred, Stop;
  deferred_messages_on_a_restart: Deferred, Restart;
  deferred_messages_on_a_failed_write: Deferred, FailedWrite;
  messages_of_the_failure_hook: LateMessages, FailedWrite;
  commands_on_a_stop: Commands, Stop;
  commands_on_a_failed_write: Commands, FailedWrite;
  deliveries_on_a_stop: Deliveries, Stop;
  deliveries_on_a_restart: Deliveries, Restart;
}

#[test]
fn deliveries_on_a_failed_write() {
  in_a_child_process(module_path!(), "deliveries_on_a_failed_write", || {
    let mut stage = Stage::new(Aborts);
    stage.hold(Deliveries);
    stage.hold(LateMessages);
    stage.fail_write();
    assert_eq!((stage.notes.dropped(Deliveries), stage.notes.dropped(LateMessages)), (2, 2));
    assert_eq!((stage.notes.parent_told(), stage.notes.watcher_told()), (1, 1));
  });
}

fn released(name: &str, place: Place) {
  in_a_child_process(module_path!(), name, || {
    let mut stage = Stage::new(Aborts);
    stage.hold(place);
    assert_eq!(stage.notes.dropped(place), 0, "the values wait");
    stage.release(place);
    assert_eq!(stage.notes.dropped(place), 2, "each value goes once");
    assert_eq!(stage.notes.errors(), 0, "no drop is a failure of the journal");
    assert_eq!(stage.notes.served().into_iter().collect::<Vec<_>>(), [place], "the journal still answers");
    assert!(stage.others_run(), "the other actors go on");
  });
}

#[test]
fn events_of_the_replay_filter() {
  released("events_of_the_replay_filter", Filtered);
}

#[test]
fn events_of_the_in_memory_journal() {
  released("events_of_the_in_memory_journal", Stored);
}

#[test]
fn responses_that_wait_for_an_earlier_write() {
  released("responses_that_wait_for_an_earlier_write", Delayed);
}

fn answered(name: &str, place: Place) {
  in_a_child_process(module_path!(), name, || {
    let mut stage = Stage::new(Aborts);
    stage.attempt(place);
    assert_eq!(stage.notes.dropped(place), place.values(), "each value goes once");
    assert_eq!(stage.notes.errors(), 0, "no drop is a failure");
    assert_eq!(stage.notes.served().into_iter().collect::<Vec<_>>(), [place], "the call gives its answer");
    assert!(stage.others_run(), "the other actors go on");
  });
}

macro_rules! call_tests {
  ($($name:ident: $place:ident;)*) => {
    $(
      #[test]
      fn $name() {
        answered(stringify!($name), $place);
      }
    )*
  };
}

call_tests! {
  a_persist_before_the_end_of_the_recovery: RefusedPersist;
  a_persist_all_before_the_end_of_the_recovery: RefusedPersistAll;
  a_defer_before_the_end_of_the_recovery: RefusedDefer;
  the_handlers_of_rejected_events: RejectedWrite;
  events_before_a_failure_of_the_write_adapter: FailedWriteAdapter;
  events_that_no_serializer_knows: FailedSerializer;
  events_before_a_failure_of_the_read_adapter: FailedReadAdapter;
  events_that_fail_the_replay_filter: FailedFilter;
  events_that_the_replay_filter_repairs: RepairedFilter;
  deferred_messages_of_a_write_request: DeferredRequest;
  events_of_a_refused_atomic_write: MixedAtomicWrite;
  deliveries_that_a_tick_sends_again: Redeliveries;
  deliveries_that_a_tick_warns_of: TickWarnings;
  deliveries_of_a_warning: WarningMessage;
  deliveries_of_a_snapshot: Snapshot;
  deliveries_that_a_snapshot_replaces: ReplacedDeliveries;
  deliveries_of_a_snapshot_with_one_id: RepeatedDeliveryId;
  a_confirmed_delivery: ConfirmedDelivery;
  a_delivery_whose_id_comes_again: ReusedDeliveryId;
  events_of_an_in_memory_journal_that_ends: EndedStore;
}

/// Nobody stops the actors of a dropped system one by one, so their journals go with their values.
fn dropped_with_the_system(name: &str, place: Place) {
  in_a_child_process(module_path!(), name, || {
    let mut stage = Stage::new(Aborts);
    stage.hold(place);
    stage.drop_system();
    assert_eq!(stage.notes.dropped(place), 2, "each value goes once");
  });
}

#[test]
fn filtered_events_of_a_dropped_system() {
  dropped_with_the_system("filtered_events_of_a_dropped_system", Filtered);
}

#[test]
fn stored_events_of_a_dropped_system() {
  dropped_with_the_system("stored_events_of_a_dropped_system", Stored);
}

#[test]
fn delayed_responses_of_a_dropped_system() {
  dropped_with_the_system("delayed_responses_of_a_dropped_system", Delayed);
}
