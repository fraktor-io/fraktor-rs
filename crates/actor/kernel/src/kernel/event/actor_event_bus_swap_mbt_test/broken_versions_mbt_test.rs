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

//! Negative controls of the replay the other way round: the traces of the model
//! itself, on versions of the bus that break one rule each.

use core::cell::OnceCell;

use super::super::super::DebugEvents;
use super::*;
use crate::kernel::tests::{assert_all_rejected, rejected_as_named, replay_mbt};

/// The lock of the bus before #2454: whoever finds it held panics.
struct RefusingLock(GatedLock);

// SAFETY: as for `GatedLock`. A call that finds the lock held runs nothing.
unsafe impl RawLock for RefusingLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    assert!(self.0.try_lock(section), "already borrowed: re-entrant or concurrent use");
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(section)
  }
}

type Lines<'a> = DebugEvents<'a, &'a dyn Fn(LoggingDebug)>;

/// A callback that carries an end out as `leaves` says, and not as
/// [`termination_callback`] does.
fn callback_that(
  mappings: &Arc<SharedMappings>,
  event_stream: &EventStream,
  leaves: impl Fn(&SharedMappings, &Lines<'_>, &ActorRef) + Send + 'static,
) -> Callback {
  let (mappings, event_stream) = (Arc::clone(mappings), event_stream.clone());
  Box::new(move |target| {
    let publish = |event| event_stream.publish(event);
    leaves(&mappings, &DebugEvents { publish: &publish, name: BUS_NAME, enabled: true }, target);
  })
}

/// `change`, except that it answers its first outcome again while `part` of the
/// state stays the same. After a lost race that state comes in, and undoes what
/// the other thread did to the rest.
fn again_while_the_same<T: PartialEq, R: Clone>(
  part: impl Fn(&Mappings) -> T,
  change: impl Fn(&Mappings) -> Option<(Mappings, R)>,
) -> impl Fn(&Mappings) -> Option<(Mappings, R)> {
  let first = OnceCell::new();
  move |seen| {
    let next = change(seen)?;
    let (old, kept) = first.get_or_init(|| (part(seen), next.clone()));
    Some(if *old == part(seen) { kept.clone() } else { next })
  }
}

/// The callback, except that it compares the watches only.
fn callback_that_compares_the_watches(
  mappings: &Arc<SharedMappings>,
  event_stream: &EventStream,
  actors: &[ActorRef],
) -> Callback {
  let actors = actors.to_vec();
  callback_that(mappings, event_stream, move |mappings, lines, target| {
    let mut seen = mappings.get();
    let unwatch = again_while_the_same(|seen| table_of(seen, &actors).watched, |seen| seen.unwatch(target));
    if mappings.change(&mut seen, unwatch).is_some() {
      lines.terminated(target);
      for sequence in mappings.dissociate(&mut seen, target) {
        lines.unregistered(target, sequence);
      }
    }
  })
}

/// The callback, except that it ends the watch after the removals.
fn callback_that_takes_the_pairs_first(mappings: &Arc<SharedMappings>, event_stream: &EventStream) -> Callback {
  callback_that(mappings, event_stream, |mappings, lines, target| {
    let mut seen = mappings.get();
    if !seen.watches(target) {
      return;
    }
    let removals = mappings.dissociate(&mut seen, target);
    if mappings.change(&mut seen, |seen| seen.unwatch(target)).is_some() {
      lines.terminated(target);
      removals.into_iter().for_each(|sequence| lines.unregistered(target, sequence));
    }
  })
}

/// The callback, except that it goes through the classifiers that it saw before
/// it ended the watch.
fn callback_with_an_old_list(
  mappings: &Arc<SharedMappings>,
  event_stream: &EventStream,
  actors: &[ActorRef],
) -> Callback {
  let actors = actors.to_vec();
  callback_that(mappings, event_stream, move |mappings, lines, target| {
    let mut seen = mappings.get();
    let old = Arc::clone(&seen);
    if mappings.change(&mut seen, |seen| seen.unwatch(target)).is_none() {
      return;
    }
    lines.terminated(target);
    mappings.change(&mut seen, |seen| seen.dissociate_classifier(target));
    let listed = actors.iter().filter(|classifier| old.subscribers_of(classifier).contains(target));
    let leave = |classifier| mappings.change(&mut seen, |seen| seen.dissociate_pair(classifier, target));
    let removals: Vec<_> = listed.filter_map(leave).collect();
    removals.into_iter().for_each(|sequence| lines.unregistered(target, sequence));
  })
}

/// The callback, except that a watch ends after the line of each removal, as
/// `Unregister` ends one in Pekko.
fn callback_that_ends_new_watches(mappings: &Arc<SharedMappings>, event_stream: &EventStream) -> Callback {
  callback_that(mappings, event_stream, |mappings, lines, target| {
    let mut seen = mappings.get();
    if mappings.change(&mut seen, |seen| seen.unwatch(target)).is_none() {
      return;
    }
    lines.terminated(target);
    for sequence in mappings.dissociate(&mut seen, target) {
      lines.unregistered(target, sequence);
      if sequence.processes_notifications() {
        mappings.change(&mut seen, |seen| seen.unwatch(target));
      }
    }
  })
}

/// [`ActorEventBus::subscribe`], except that it does not ask whether the
/// subscriber has ended.
fn subscribe_without_asking(bus: &mut ActorEventBus<i64>, subscriber: &ActorRef, to: &ActorRef) -> bool {
  let registers = bus.mappings.change(&mut bus.seen, |seen| seen.associate(to, subscriber));
  if registers == Some(true) {
    bus.debug_events().registered(subscriber);
    bus.mappings.change(&mut bus.seen, |seen| seen.watch(subscriber));
  }
  registers.is_some()
}

/// [`ActorEventBus::subscribe`], except that `associate` makes the first change.
fn subscribe_with(
  bus: &mut ActorEventBus<i64>,
  subscriber: &ActorRef,
  associate: impl Fn(&Mappings) -> Option<(Mappings, bool)>,
) -> bool {
  let registers = bus.mappings.change(&mut bus.seen, associate);
  if registers == Some(true) {
    bus.debug_events().registered(subscriber);
    let watches = bus.mappings.change(&mut bus.seen, |seen| seen.watch(subscriber)).is_some();
    if watches && bus.system.is_actor_terminated(subscriber) && bus.unwatch(subscriber) {
      bus.debug_events().terminated(subscriber);
      bus.unsubscribe_all(subscriber);
    }
  }
  registers.is_some()
}

/// The subscriber is watched before its registration is logged.
fn subscribe_and_watch_at_once(bus: &mut ActorEventBus<i64>, subscriber: &ActorRef, to: &ActorRef) -> bool {
  subscribe_with(bus, subscriber, |seen| {
    let (next, registers) = seen.associate(to, subscriber)?;
    let watched = next.watch(subscriber).map(|(watched, ())| watched);
    Some((watched.unwrap_or(next), registers))
  })
}

/// The bus compares the pairs only.
fn subscribe_that_compares_the_pairs(bus: &mut ActorEventBus<i64>, subscriber: &ActorRef, to: &ActorRef) -> bool {
  let actors = [1, 2, 3].map(|number| (bus.classify)(&number));
  let associate = again_while_the_same(|seen| table_of(seen, &actors).pairs, |seen| seen.associate(to, subscriber));
  subscribe_with(bus, subscriber, associate)
}

/// [`ActorEventBus::publish`], except that it does not look whether the state
/// it saw last has been replaced.
fn publish_without_looking(bus: &mut ActorEventBus<i64>, event: &i64) {
  for recipient in bus.seen.subscribers_of(&(bus.classify)(event)) {
    recipient.tell(Message::new(*event), recipient.no_sender());
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn actor_event_bus_swap_mbt_rejects_each_broken_version() {
  type Differs = fn(&SwapState, &SwapState) -> bool;
  let broken: [(&str, Version, usize, Option<&str>, Differs); 9] = [
    (
      "refuses-at-a-held-lock",
      Version { lock: |lock| Box::new(RefusingLock(lock)), ..REAL },
      SAMPLES,
      Some("findsItHeld"),
      |model, rust| any_thread(|name| at(model, name) == WAITS && at(rust, name) == IDLE),
    ),
    (
      "compares-the-watches-only",
      Version { callback: callback_that_compares_the_watches, ..REAL },
      SAMPLES,
      Some("leaves"),
      |model, rust| model.table.pairs != rust.table.pairs,
    ),
    (
      "compares-the-pairs-only",
      Version { subscribe: subscribe_that_compares_the_pairs, ..REAL },
      SAMPLES,
      Some("leaves"),
      |model, rust| model.table.watched != rust.table.watched,
    ),
    // The watch is still there when a pair goes. Without a pair to take out
    // first, one of the two callbacks is done where the other is not: the bus
    // added a pair after that, or ended the watch.
    (
      "takes-the-pairs-first",
      Version {
        callback: |mappings, event_stream, _| callback_that_takes_the_pairs_first(mappings, event_stream),
        ..REAL
      },
      SAMPLES,
      None,
      |model, rust| {
        model.table.watched != rust.table.watched || (at(model, CALLBACK) == IDLE) != (at(rust, CALLBACK) == IDLE)
      },
    ),
    // About 3 of 100 traces have a subscription between the first look of the
    // callback and its list.
    (
      "lists-its-classifiers-too-early",
      Version { callback: callback_with_an_old_list, ..REAL },
      3 * SAMPLES,
      None,
      |model, rust| at(model, CALLBACK) == LOCK && at(rust, CALLBACK) != LOCK,
    ),
    (
      "ends-new-watches",
      Version { callback: |mappings, event_stream, _| callback_that_ends_new_watches(mappings, event_stream), ..REAL },
      SAMPLES,
      Some("goesOn"),
      |model, rust| at(model, CALLBACK) != LOCK && at(rust, CALLBACK) == LOCK,
    ),
    (
      "does-not-ask",
      Version { subscribe: subscribe_without_asking, ..REAL },
      SAMPLES,
      Some("leaves"),
      |model, rust| at(model, BUS) == LOCK && at(rust, BUS) == IDLE,
    ),
    (
      "watches-at-once",
      Version { subscribe: subscribe_and_watch_at_once, ..REAL },
      SAMPLES,
      Some("leaves"),
      |model, rust| model.table.watched != rust.table.watched,
    ),
    (
      "publishes-without-looking",
      Version { publish: publish_without_looking, ..REAL },
      SAMPLES,
      Some("calls"),
      |model, rust| at(model, BUS) == LOCK && rust.outcome.finished == "publish",
    ),
  ];
  assert_all_rejected(broken.into_iter().map(|(name, version, samples, at, differs)| {
    rejected_as_named(name, SwapDriver::new(version, Reached::default()), at, differs, |observed| {
      replay_mbt(name, SPEC, None, SEED, samples, STEPS, observed)
    })
  }));
}
