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

//! Whether a watcher hears of a stop after the dead letters of the actor, as `actorStops` in
//! `mailbox_contract.qnt` says, while another thread is publishing a dead letter of its own.
//!
//! In Pekko a dead letter is published on the thread that raises it (`actor/ActorRef.scala:705-715`,
//! `event/EventBus.scala:174-187`), so the letters of a stop are out before the watchers are told
//! (`actor/dungeon/FaultHandling.scala:259-267`).

use std::{
  sync::{mpsc, Arc, Mutex},
  thread,
};

use fraktor_actor_kernel::kernel::{
  actor::{dead_letter::DeadLetter, dispatch_settings::DispatchSettings},
  event::EventClass,
};

use crate::{
  activity::Activity,
  cast::{Command, Event, House, Pool, Work, Worker},
};

#[derive(Debug, PartialEq)]
enum Shown {
  Letter,
  Stop,
}

/// Stops an actor with one waiting message while a subscriber holds back a dead letter that another
/// thread publishes. Returns what is shown before the subscriber goes on, and after it.
fn stop_while_another_letter_is_published(mut house: House) -> (Vec<Shown>, Vec<Shown>) {
  let work = |name: &str| Work { name: name.to_owned(), nth: 0 };
  let (entered, has_entered) = mpsc::channel();
  let (release, released) = mpsc::channel::<()>();
  let released = Mutex::new(released);
  let subscriber = house.system.function_ref("slow", move |_, message| {
    let work = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<Work>());
    if work.is_some_and(|work| work.name == "other") {
      entered.send(()).ok();
      released.lock().expect("no subscriber has panicked").recv().ok();
    }
  });
  house.system.event_stream().subscribe(Some(subscriber), EventClass::of::<DeadLetter>());
  let actor = house.system.actor_of(Worker::props(&house.reports));
  house.watch(&actor).expect("the watcher answers");

  let nowhere = house.system.dead_letters();
  let other = work("other");
  let publisher = thread::spawn(move || nowhere.tell(other, nowhere.no_sender()));
  has_entered.recv().expect("the other thread publishes");

  actor.tell(work("first"), actor.no_sender());
  let Ok(Some(Event::Began { control, .. })) = house.pick_event(|event| matches!(event, Event::Began { .. })) else {
    panic!("the handler does not begin")
  };
  actor.tell(work("waits"), actor.no_sender());
  control.send(Command::StopItself).expect("the handler waits for a command");
  house.done().expect("the actor asks for its stop");
  control.send(Command::Return).expect("the handler waits for a command");

  let shown = |event: Event| match event {
    | Event::Letter { work, .. } if work.name == "waits" => Some(Shown::Letter),
    | Event::Stopped { .. } => Some(Shown::Stop),
    | _ => None,
  };
  let mut before = Vec::new();
  while before.last() != Some(&Shown::Stop) {
    before.extend(shown(house.next_event().expect("the actor stops")));
  }
  drop(release);
  publisher.join().expect("the other thread publishes");
  let mut after = Vec::new();
  while before.len() + after.len() < 2 {
    after.extend(shown(house.next_event().expect("the message is not lost")));
  }
  (before, after)
}

#[test]
fn a_watcher_hears_of_the_stop_after_the_letters_when_each_thread_publishes_its_own() {
  for pool in [Pool::ForkJoin, Pool::ThreadPool] {
    let activity = Arc::<Activity>::default();
    let house = House::open(pool.dispatchers(&activity), DispatchSettings::new(), activity);
    assert_eq!(stop_while_another_letter_is_published(house), (vec![Shown::Letter, Shown::Stop], vec![]));
  }
}

/// Shows a known defect, not wanted behaviour. A system publishes its dead letters through one queue
/// for all threads unless the user installs another trampoline, so a letter waits for the thread that
/// is publishing already, and the watcher hears of the stop first (#2663). The fix makes this test
/// fail; then delete it, and `House::open` no longer has to install a trampoline.
#[test]
fn known_defect_2663_a_watcher_hears_of_the_stop_before_the_letters_by_default() {
  for pool in [Pool::ForkJoin, Pool::ThreadPool] {
    let activity = Arc::<Activity>::default();
    let house = House::with_default_publication(pool.dispatchers(&activity), DispatchSettings::new(), activity);
    assert_eq!(stop_while_another_letter_is_published(house), (vec![Shown::Stop], vec![Shown::Letter]));
  }
}
