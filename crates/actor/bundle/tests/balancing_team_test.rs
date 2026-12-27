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

//! What becomes of the messages of a balancing dispatcher when its actors
//! stop, fail, stash, or start late, and when their system ends (#70).
//!
//! The tests drive the system by hand, so nothing depends on a clock.

use std::any::Any;
use std::io;
use std::mem;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::{DispatchSettings, MailboxRequirement};
use fraktor_actor_kernel::kernel::actor::logging::{Error as ErrorEvent, LogEvent};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherConfig, DispatcherKind, Dispatchers};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};

const TEAM: &str = "team-dispatcher";
/// The messages that one run of a system driven by hand takes at most.
const THROUGHPUT: u32 = 5;

type Log = Arc<Mutex<Vec<(&'static str, String)>>>;

struct Fail;
struct Stash;
struct Watch(ActorRef);

/// Notes every number and notice under its name.
struct Worker {
  name: &'static str,
  log: Log,
}

impl Worker {
  fn note(&self, what: impl ToString) {
    self.log.lock().unwrap().push((self.name, what.to_string()));
  }
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(number) = message.downcast_ref::<u32>() {
      self.note(number);
    } else if let Some(Watch(target)) = message.downcast_ref::<Watch>() {
      context.watch(target)?;
    } else if message.is::<Terminated>() {
      self.note("terminated");
    } else if message.is::<Stash>() {
      context.stash()?;
      self.note("stashed");
    } else if message.is::<Fail>() {
      return Err(ActorError::from(io::Error::other("asked to fail")));
    }
    Ok(())
  }
}

struct Team {
  system: ActorSystem,
  log: Log,
}

impl Team {
  fn new(name: &str) -> Self {
    Self::with_settings(name, DispatchSettings::new())
  }

  fn with_settings(name: &str, settings: DispatchSettings) -> Self {
    let config = DispatcherConfig { id: TEAM.to_string(), kind: DispatcherKind::Balancing };
    let setup = ActorSystemSetup::empty().with_setup(Dispatchers::new(vec![config])).with_setup(settings);
    let system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    Self { system, log: Log::default() }
  }

  fn attach(&mut self, name: &'static str) -> ActorRef {
    let log = Arc::clone(&self.log);
    let props = Props::new(move || Worker { name, log: Arc::clone(&log) }).with_dispatcher(TEAM);
    self.system.actor_of(props)
  }

  fn start(&mut self, name: &'static str) -> ActorRef {
    let member = self.attach(name);
    self.system.run_until_idle();
    member
  }

  fn drain(&mut self) -> Vec<(&'static str, String)> {
    self.system.run_until_idle();
    mem::take(&mut self.log.lock().unwrap())
  }

  fn numbers(&mut self) -> Vec<String> {
    self.drain().into_iter().map(|(_, what)| what).collect()
  }
}

fn tell(actor: &ActorRef, message: impl Any + Send + Sync) {
  actor.tell(message, actor.no_sender());
}

#[test]
fn a_message_for_a_stopped_actor_goes_to_another_one() {
  let mut team = Team::new("StoppedMember");
  let [first, _second] = [team.start("first"), team.start("second")];
  tell(&first, 1_u32);
  tell(&first, PoisonPill);
  tell(&first, 2_u32);
  assert_eq!(team.numbers(), ["1", "2"], "what waits when an actor stops stays with the team");

  tell(&first, 3_u32);
  assert_eq!(team.numbers(), ["3"], "a later message as well");
}

#[test]
fn what_everybody_left_waits_for_the_next_actor() {
  let mut team = Team::new("LaterMember");
  let first = team.start("first");
  team.system.stop(&first);
  team.system.run_until_idle();
  tell(&first, 1_u32);
  assert_eq!(team.drain(), [], "nobody is left");

  team.attach("late");
  assert_eq!(team.drain(), [("late", "1".to_string())]);
}

#[test]
fn a_restart_keeps_the_shared_queue_and_the_place_in_the_team() {
  let mut team = Team::new("RestartedMember");
  let only = team.start("only");
  tell(&only, 1_u32);
  tell(&only, Fail);
  tell(&only, 2_u32);
  assert_eq!(team.numbers(), ["1", "2"]);

  tell(&only, 3_u32);
  assert_eq!(team.numbers(), ["3"]);
}

/// `Stash.postStop` gives the stash back to the queue, which outlives the
/// actor (`Stash.scala:99-101`, `BalancingDispatcher.scala:75-90`).
#[test]
fn the_stash_of_a_stopped_actor_goes_to_another_one() {
  let mut team = Team::new("StashingMember");
  let first = team.start("first");
  tell(&first, Stash);
  assert_eq!(team.drain(), [("first", "stashed".to_string())]);
  team.start("second");

  team.system.stop(&first);

  assert_eq!(team.drain(), [("second", "stashed".to_string())]);
}

#[test]
fn messages_sent_before_the_start_keep_their_order() {
  let mut team = Team::new("AttachedMember");
  let only = team.attach("only");
  for number in 1..=3_u32 {
    tell(&only, number);
  }
  team.system.run_until_idle();
  tell(&only, 4_u32);

  assert_eq!(team.numbers(), ["1", "2", "3", "4"]);
}

/// Stops an actor that `watcher` watches while `numbers` numbers wait, and
/// returns whether another member took the notice.
fn loses_the_notice(team: &mut Team, watcher: &ActorRef, numbers: u32) -> bool {
  let target = team.system.actor_of(Props::new(|| Worker { name: "target", log: Log::default() }));
  tell(watcher, Watch(target.clone()));
  team.system.run_until_idle();
  team.system.stop(&target);
  for number in 0..numbers {
    tell(watcher, number);
  }
  let seen = team.numbers();
  assert_eq!(seen.iter().filter(|what| *what != "terminated").count(), numbers as usize);
  !seen.contains(&"terminated".to_string())
}

/// How many numbers wait decides which member is next when the notice comes
/// in, so the tests try every length up to a few runs of each member.
const LENGTHS: Range<u32> = 0..6 * THROUGHPUT;

/// A notice that another actor takes is dropped there, as it watches nobody
/// (`DeathWatch.receivedTerminated`), and the system still ends.
#[test]
fn a_notice_that_another_actor_takes_does_not_hold_the_end_back() {
  let mut lost = 0;
  for numbers in LENGTHS {
    let mut team = Team::new("NoticeOfAnother");
    let [watcher, _other] = [team.start("watcher"), team.start("other")];
    lost += usize::from(loses_the_notice(&mut team, &watcher, numbers));
    team.system.terminate();
    team.system.run_until_idle();
    assert!(team.system.is_terminated(), "after {numbers} numbers");
  }
  assert!(lost > 0, "the other actor never took the notice");
}

/// Tells itself to go on until it is stopped or has done `left` turns.
struct Busy {
  left: Arc<AtomicUsize>,
}

impl Actor for Busy {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if self.left.fetch_sub(1, Ordering::Relaxed) > 1 {
      let this = context.self_ref();
      this.tell((), this.no_sender());
    }
    Ok(())
  }
}

/// Actors below `/system` outlive those below `/user`, so nothing but the end
/// itself gives up a notice that one of them lost to another. The end must not
/// wait for it while the system has other work.
#[test]
fn a_notice_that_another_system_actor_takes_does_not_hold_the_end_back() {
  let mut lost = 0;
  for numbers in LENGTHS {
    let mut team = Team::new("SystemNoticeOfAnother");
    let mut system_actor = |name: &'static str| {
      let log = Arc::clone(&team.log);
      let props = Props::new(move || Worker { name, log: Arc::clone(&log) }).with_dispatcher(TEAM);
      team.system.system_actor_of(props, name).unwrap()
    };
    let [watcher, _other] = [system_actor("watcher"), system_actor("other")];
    team.system.run_until_idle();
    lost += usize::from(loses_the_notice(&mut team, &watcher, numbers));

    let left = Arc::new(AtomicUsize::new(10_000));
    let turns = Arc::clone(&left);
    let busy = Props::new(move || Busy { left: Arc::clone(&turns) });
    let busy = team.system.system_actor_of(busy, "busy").unwrap();
    tell(&busy, ());
    team.system.terminate();
    team.system.run_until_idle();

    assert!(team.system.is_terminated(), "after {numbers} numbers");
    assert!(left.load(Ordering::Relaxed) > 0, "the end came only once nothing was left to do, after {numbers} numbers");
  }
  assert!(lost > 0, "the other actor never took the notice");
}

/// A message whose payload tells whether it was released, and which holds the
/// actor it waits for, so that the shared queue would hold itself.
struct Kept {
  _alive: Arc<()>,
  _actor: ActorRef,
}

fn leave_a_message(team: &mut Team) -> Weak<()> {
  let member = team.start("only");
  team.system.stop(&member);
  team.system.run_until_idle();
  let alive = Arc::new(());
  let released = Arc::downgrade(&alive);
  member.tell(Kept { _alive: alive, _actor: member.clone() }, member.clone());
  team.system.run_until_idle();
  assert!(released.upgrade().is_some(), "the message waits on the shared queue");
  released
}

#[test]
fn the_end_of_the_system_releases_what_the_team_left() {
  let mut team = Team::new("EndedSystem");
  let released = leave_a_message(&mut team);

  team.system.terminate();
  team.system.run_until_idle();

  assert!(released.upgrade().is_none());
}

#[test]
fn a_dropped_system_releases_what_the_team_left() {
  let mut team = Team::new("DroppedSystem");
  let released = leave_a_message(&mut team);

  drop(team);

  assert!(released.upgrade().is_none());
}

/// A [`Worker`] that needs a queue which takes control messages first.
struct ControlWorker(Worker);

impl Actor for ControlWorker {
  fn mailbox_requirement() -> Option<MailboxRequirement> {
    Some(MailboxRequirement::ControlAware)
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.receive(context, message)
  }
}

impl Team {
  fn control_worker(&self) -> Props {
    let log = Arc::clone(&self.log);
    Props::new(move || ControlWorker(Worker { name: "control", log: Arc::clone(&log) }))
  }

  fn collect_errors(&mut self) -> Arc<Mutex<Vec<ErrorEvent>>> {
    let errors = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&errors);
    let collector = self.system.function_ref("errors", move |_: Option<&ActorRef>, message: Message| {
      if let Some(event) = message.downcast_ref::<ErrorEvent>() {
        seen.lock().unwrap().push(event.clone());
      }
    });
    assert!(self.system.event_stream().subscribe(Some(collector), EventClass::of::<ErrorEvent>()));
    errors
  }
}

/// `init` checks the shared queue against the requirement of the actor, and
/// its `Create` fails the initialization (`dungeon/Dispatch.scala:85-102`).
#[test]
fn an_actor_that_the_shared_queue_does_not_suit_fails_its_initialization() {
  let mut team = Team::new("WrongSharedQueue");
  let errors = team.collect_errors();
  let picky = team.system.actor_of(team.control_worker().with_dispatcher(TEAM));
  tell(&picky, 1_u32);
  assert_eq!(team.drain(), [], "the actor never starts");

  assert!(team.system.is_actor_terminated(&picky), "the guardian stops the actor");
  let errors = errors.lock().unwrap();
  let [error] = errors.as_slice() else { panic!("one failure is logged, not {}", errors.len()) };
  assert_eq!(error.cause_name(), Some("ActorInitializationException"));
  let expected = format!("{}: Actor [{picky}] requires mailbox type [ControlAware] got [Unbounded]", picky.path());
  assert_eq!(error.cause_message(), Some(expected.as_str()));

  team.attach("late");
  assert_eq!(team.drain(), [("late", "1".to_string())], "its message stays with the team");
}

/// The pool escalates the failure of a routee (`RouterConfig.scala:180-182`)
/// once, and the guardian stops the pool.
#[test]
fn routees_that_the_shared_queue_does_not_suit_fail_their_pool() {
  let mut team = Team::new("WrongPoolQueue");
  let errors = team.collect_errors();
  let pool = team.system.actor_of(team.control_worker().with_router(RouterConfig::new(PoolKind::Balancing, 2)));
  tell(&pool, 1_u32);

  assert_eq!(team.drain(), [], "no routee starts");
  assert!(team.system.is_actor_terminated(&pool), "the guardian stops the pool");
  let errors = errors.lock().unwrap();
  let [error] = errors.as_slice() else { panic!("one failure is logged, not {}", errors.len()) };
  assert_eq!(error.cause_name(), Some("ActorInitializationException"));
  let cause = error.cause_message().unwrap();
  assert!(cause.starts_with(&format!("{}/", pool.path())), "the failure names a routee: {cause}");
  assert!(cause.ends_with("requires mailbox type [ControlAware] got [Unbounded]"), "{cause}");
}

#[test]
fn an_actor_that_the_shared_queue_suits_starts() {
  let mut settings = DispatchSettings::new();
  settings.set_dispatcher_mailbox_requirement(TEAM, MailboxRequirement::ControlAware);
  let mut team = Team::with_settings("RightSharedQueue", settings);
  let member = team.system.actor_of(team.control_worker().with_dispatcher(TEAM));
  tell(&member, 1_u32);
  assert_eq!(team.drain(), [("control", "1".to_string())]);
}
