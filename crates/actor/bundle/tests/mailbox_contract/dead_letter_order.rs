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
  panic::{self, AssertUnwindSafe},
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
      match entered.send(()) {
        | Ok(()) | Err(_) => {},
      }
      match released.lock().expect("no subscriber has panicked").recv() {
        | Ok(()) | Err(_) => {},
      }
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
fn a_watcher_hears_of_the_stop_after_the_letters_by_default() {
  for pool in [Pool::ForkJoin, Pool::ThreadPool] {
    let activity = Arc::<Activity>::default();
    let house = House::open(pool.dispatchers(&activity), DispatchSettings::new(), activity);
    assert_eq!(stop_while_another_letter_is_published(house), (vec![Shown::Letter, Shown::Stop], vec![]));
  }
}

#[test]
fn panicking_subscriber_on_one_thread_does_not_drop_other_threads_dead_letters() {
  let activity = Arc::<Activity>::default();
  let mut house = House::open(Pool::ThreadPool.dispatchers(&activity), DispatchSettings::new(), activity);
  let work = |name: &str| Work { name: name.to_owned(), nth: 0 };
  let (entered, has_entered) = mpsc::channel();
  let (release, released) = mpsc::channel::<()>();
  let released = Mutex::new(released);
  let subscriber = house.system.function_ref("panics-on-boom", move |_, message| {
    let work = message.downcast_ref::<DeadLetter>().and_then(|letter| letter.message().downcast_ref::<Work>());
    if work.is_some_and(|work| work.name == "boom") {
      match entered.send(()) {
        | Ok(()) | Err(_) => {},
      }
      match released.lock().expect("no subscriber has panicked").recv() {
        | Ok(()) | Err(_) => {},
      }
      panic!("intentional subscriber panic");
    }
  });
  house.system.event_stream().subscribe(Some(subscriber), EventClass::of::<DeadLetter>());

  let nowhere_a = house.system.dead_letters();
  let boom = work("boom");
  let panicking_thread = thread::spawn(move || {
    let result = panic::catch_unwind(AssertUnwindSafe(move || {
      nowhere_a.tell(boom, nowhere_a.no_sender());
    }));
    assert!(result.is_err(), "subscriber must panic");
  });
  has_entered.recv().expect("panicking subscriber entered");

  let nowhere_b = house.system.dead_letters();
  let other = work("other-thread");
  let other_thread = thread::spawn(move || nowhere_b.tell(other, nowhere_b.no_sender()));
  other_thread.join().expect("other thread published synchronously");

  drop(release);
  panicking_thread.join().expect("panicking thread finished");

  let mut saw_other = false;
  while let Ok(event) = house.next_event() {
    if let Event::Letter { work, .. } = event {
      if work.name == "other-thread" {
        saw_other = true;
        break;
      }
    }
  }
  assert!(saw_other, "dead letter from another thread must not be dropped when a subscriber panics");
}
