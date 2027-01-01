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

//! A system whose persistent actors and journals end while values wait in them whose `Drop` panics
//! (#3947). The test drives it on its own thread.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{classic::EventsourcedActor, extension::Persistence};

use super::{
  direct_call::{answers, Unconfirmed},
  held_journal::HeldJournal,
  member::{Member, Order, Role},
  notes::{Meeting, Notes},
  place::Place,
  plugins::{plugins, FailJournal, ENDED_JOURNAL, HELD_JOURNAL},
};
use crate::manual_system::{HandClock, ManualBoundary};

enum Ask {
  Start(Role),
  Stop(Role),
  Ping,
}

/// Starts, watches and stops the persistent actors, and answers a ping.
struct Parent {
  notes: Notes,
  silent: ActorRef,
  members: Members,
}

type Members = Arc<Mutex<Vec<(Role, ActorRef)>>>;

fn member_of(members: &Members, role: Role) -> ActorRef {
  let members = members.lock().expect("the members");
  members.iter().rev().find(|(known, _)| *known == role).expect("the member has started").1.clone()
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      self.notes.tell_parent();
      return Ok(());
    }
    match message.downcast_ref::<Ask>().expect("an ask of the test") {
      | Ask::Start(role) => {
        let (role, notes, silent) = (*role, self.notes.clone(), self.silent.clone());
        let props = EventsourcedActor::props(move || Member::new(role, notes.clone(), silent.clone()));
        let member = context.actor_of_anonymous(props);
        if role == Role::Keeper {
          context.watch(&member)?;
        }
        self.members.lock().expect("the members").push((role, member));
      },
      | Ask::Stop(role) => context.stop(&member_of(&self.members, *role)),
      | Ask::Ping => self.notes.pong(),
    }
    Ok(())
  }
}

/// Watches whatever it is told of.
struct Watcher(Notes);

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      self.0.tell_watcher();
    } else if let Some(watched) = message.downcast_ref::<ActorRef>() {
      context.watch(watched)?;
    }
    Ok(())
  }
}

struct Silent;

impl Actor for Silent {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

pub(super) struct Stage {
  /// Nobody has it after [`Stage::drop_system`].
  system: Option<ActorSystem>,
  journal: HeldJournal,
  parent: ActorRef,
  members: Members,
  /// Deliveries that a call has kept.
  kept: Vec<Unconfirmed>,
  pub(super) notes: Notes,
}

impl Stage {
  /// Starts a keeper that has recovered, and a watcher of it. `meeting` says what a second panic does.
  pub(super) fn new(meeting: Meeting) -> Self {
    let notes = Notes::new(meeting);
    let journal = HeldJournal::new(&notes);
    let setup = ActorSystemSetup::empty()
      .with_setup(plugins(&journal, &notes))
      .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
      .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
    let mut system = ActorSystem::with_setup("LeftoverDrop", Arc::new(ManualBoundary::new()), setup);
    system.set_event_sink(Arc::new(notes.clone()));
    let silent = system.actor_of(Props::new(|| Silent));
    let members = Members::default();
    let (its_notes, its_members) = (notes.clone(), Arc::clone(&members));
    let parent = system.actor_of(Props::new(move || Parent {
      notes: its_notes.clone(),
      silent: silent.clone(),
      members: Arc::clone(&its_members),
    }));
    let its_notes = notes.clone();
    let watcher = system.actor_of(Props::new(move || Watcher(its_notes.clone())));
    let mut stage = Self { system: Some(system), journal, parent, members, kept: Vec::new(), notes };
    stage.start(Role::Keeper);
    watcher.tell(stage.member(Role::Keeper), watcher.no_sender());
    stage.run();
    assert_eq!(stage.notes.recoveries(), 1, "the keeper has recovered");
    stage.notes.arm(true);
    stage
  }

  fn system(&self) -> &ActorSystem {
    self.system.as_ref().expect("the system runs")
  }

  fn run(&mut self) {
    self.system.as_mut().expect("the system runs").run_until_idle();
  }

  fn member(&self, role: Role) -> ActorRef {
    member_of(&self.members, role)
  }

  fn ask(&mut self, ask: Ask) {
    self.parent.tell(ask, self.parent.no_sender());
    self.run();
  }

  pub(super) fn start(&mut self, role: Role) {
    self.ask(Ask::Start(role));
  }

  pub(super) fn stop(&mut self, role: Role) {
    self.ask(Ask::Stop(role));
  }

  pub(super) fn send(&mut self, role: Role, order: impl Send + Sync + 'static) {
    let member = self.member(role);
    member.tell(order, member.no_sender());
    self.run();
  }

  /// Leaves two values in `place`. What waits for a write waits for an open one.
  pub(super) fn hold(&mut self, place: Place) {
    match place {
      | Place::Handlers | Place::Deliveries => self.send(Role::Keeper, Order::Hold(place)),
      | Place::Events | Place::AtomicEvents | Place::Deferred => {
        self.open_a_write();
        self.send(Role::Keeper, Order::Hold(place));
      },
      | Place::LateMessages => {
        self.open_a_write();
        self.notes.want_late_messages();
      },
      | Place::Commands => {
        self.send(Role::Keeper, Order::WriteAndStash);
        for held in [(); 2].map(|()| self.notes.value(place)) {
          self.send(Role::Keeper, held);
        }
      },
      | Place::Filtered => self.start(Role::Reader),
      | Place::Stored => {
        self.start(Role::Archivist);
        self.send(Role::Archivist, Order::Hold(place));
      },
      | Place::Delayed => {
        self.open_a_write();
        self.start(Role::Late);
        self.send(Role::Late, Order::Hold(place));
      },
      | _ => panic!("nothing waits in {place:?}"),
    }
  }

  fn open_a_write(&mut self) {
    if !self.journal.is_writing() {
      self.send(Role::Keeper, Order::Write);
    }
  }

  /// Fails the next command of the keeper, so that its supervisor restarts it.
  pub(super) fn restart(&mut self) {
    self.send(Role::Keeper, Order::Fail);
  }

  pub(super) fn answer_write(&mut self, results: Result<Vec<Result<(), ActorError>>, ActorError>) {
    self.journal.answer(results);
    self.run();
  }

  pub(super) fn fail_write(&mut self) {
    self.answer_write(Err(ActorError::message("the write fails")));
  }

  /// Lets the values of a journal go, and asks the journal for something else.
  pub(super) fn release(&mut self, place: Place) {
    match place {
      | Place::Filtered => self.stop(Role::Reader),
      | Place::Stored => return self.send(Role::Archivist, Order::Delete),
      | Place::Delayed => self.tell_journal(HELD_JOURNAL, FailJournal),
      | _ => panic!("no journal holds {place:?}"),
    }
    self.write_something_else(place);
  }

  /// Shows that a journal still answers after the values of `place` have gone.
  fn write_something_else(&mut self, place: Place) {
    self.start(Role::Fresh(place));
    self.send(Role::Fresh(place), Order::Write);
  }

  /// Makes a call that lets its values go at once, and notes its answer.
  pub(super) fn attempt(&mut self, place: Place) {
    match place {
      | Place::RefusedPersist
      | Place::RefusedPersistAll
      | Place::RefusedDefer
      | Place::FailedReadAdapter
      | Place::FailedFilter
      | Place::RepairedFilter => self.start(Role::Caller(place)),
      | Place::RejectedWrite | Place::FailedWriteAdapter | Place::FailedSerializer => {
        self.start(Role::Caller(place));
        self.send(Role::Caller(place), Order::Write);
      },
      | Place::EndedStore => {
        self.start(Role::Caller(place));
        self.send(Role::Caller(place), Order::Write);
        self.tell_journal(ENDED_JOURNAL, PoisonPill);
        self.write_something_else(place);
      },
      | _ if answers(place, &self.notes, &self.parent, &mut self.kept) => self.notes.serve(place),
      | _ => {},
    }
  }

  fn tell_journal(&mut self, plugin_id: &str, message: impl Send + Sync + 'static) {
    let journal = Persistence::get(&self.system().downgrade())
      .expect("the extension runs")
      .journal_for(plugin_id)
      .expect("the journal");
    journal.tell(message, journal.no_sender());
    self.run();
  }

  /// Whether another actor of the system still answers. A second panic would have ended all of them.
  pub(super) fn others_run(&mut self) -> bool {
    let pongs = self.notes.pongs();
    self.ask(Ask::Ping);
    self.notes.pongs() == pongs + 1 && self.notes.met() == 0
  }

  /// Drops the system, whose actors run no hook then.
  pub(super) fn drop_system(&mut self) {
    drop(self.system.take());
  }
}

/// The values that nobody asked about do not disturb the end of a test.
impl Drop for Stage {
  fn drop(&mut self) {
    self.notes.arm(false);
  }
}
