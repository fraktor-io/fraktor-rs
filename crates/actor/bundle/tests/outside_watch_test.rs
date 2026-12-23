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

//! A watch that a thread asks for on behalf of an actor, on a system whose
//! actors run on pools (#2410).
//!
//! Pekko's `watch` sends `Watch` to the watched actor, which takes it behind
//! what its system queue already holds (`dungeon/DeathWatch.scala:36-46`,
//! `:183-190`). The first three tests hold the only thread of the watched
//! actor, so its queue is known when the thread of the test asks for the
//! watch.

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::test_kit_extension::TestKitSettings;

/// The dispatcher of the watched actor, with one thread.
const TARGET: &str = "target-dispatcher";
/// The dispatcher of the watchers, with one thread.
const WATCHERS: &str = "watcher-dispatcher";

/// What a watcher tells the test.
enum Report {
  Done,
  Notice { watcher: &'static str, existence_confirmed: bool },
  Restarted { cause: String },
  Gone,
}

/// What the test asks a watcher to do in its own run.
enum Command {
  Watch(ActorRef),
  WatchWithGone(ActorRef),
  Unwatch(ActorRef),
  Answer,
}

/// The message a watcher gets in place of `Terminated`.
const GONE: &str = "gone";

struct Watcher {
  name: &'static str,
  reports: mpsc::Sender<Report>,
}

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let report = if let Some(terminated) = message.downcast_ref::<Terminated>() {
      Report::Notice { watcher: self.name, existence_confirmed: terminated.existence_confirmed() }
    } else if message == GONE {
      Report::Gone
    } else {
      match message.downcast_ref::<Command>().expect("a watcher takes commands") {
        | Command::Watch(target) => drop(context.watch(target)),
        | Command::WatchWithGone(target) => drop(context.watch_with(target, GONE)),
        | Command::Unwatch(target) => drop(context.unwatch(target)),
        | Command::Answer => {},
      }
      Report::Done
    };
    self.reports.send(report).expect("the test reads the reports");
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, reason: &FailureCause) -> Result<(), ActorError> {
    let cause = reason.message().unwrap_or_default().to_string();
    self.reports.send(Report::Restarted { cause }).expect("the test reads the reports");
    Ok(())
  }
}

/// The watched actor.
struct Target;

impl Actor for Target {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// The parent of the watched actor. `ActorSystem.stop` sends `Terminate`
/// straight to an actor that is not a child of a guardian
/// (`ActorSystem.scala:970-979`).
struct Parent {
  child: mpsc::Sender<ActorRef>,
}

impl Actor for Parent {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let target = context.actor_of_anonymous(Props::new(|| Target).with_dispatcher(TARGET));
    self.child.send(target).expect("the test waits for the child");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Keeps the thread it runs on until the other end of `release` is gone.
struct Gate {
  entered: mpsc::Sender<()>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
}

impl Actor for Gate {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.entered.send(()).expect("the test waits for the gate");
    let released = self.release.lock().expect("one gate reads its release").recv();
    assert!(released.is_err(), "a gate opens when its release is dropped");
    Ok(())
  }
}

/// Keeps the only thread of a dispatcher busy until it is dropped.
struct Held {
  _release: mpsc::Sender<()>,
}

struct World {
  system: ActorSystem,
  target: ActorRef,
  reports: mpsc::Receiver<Report>,
  report_to: mpsc::Sender<Report>,
  notices: Vec<(&'static str, bool)>,
  wait: Duration,
}

impl World {
  fn new(name: &str) -> Self {
    let threads = |count| Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(count).unwrap()));
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, threads(2), Throughput::new(5))
      .with_executor(TARGET, threads(1), Throughput::new(5))
      .with_executor(WATCHERS, threads(1), Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let wait = TestKitSettings::from_system(&system).dilated(Duration::from_secs(10));
    let (child, spawned) = mpsc::channel();
    system.actor_of(Props::new(move || Parent { child: child.clone() }));
    let target = spawned.recv_timeout(wait).expect("the parent made its child");
    let (report_to, reports) = mpsc::channel();
    Self { system, target, reports, report_to, notices: Vec::new(), wait }
  }

  fn watcher(&mut self, name: &'static str) -> ActorRef {
    let reports = self.report_to.clone();
    let watcher =
      self.system.actor_of(Props::new(move || Watcher { name, reports: reports.clone() }).with_dispatcher(WATCHERS));
    self.ask(&watcher, Command::Answer);
    watcher
  }

  /// Has `watcher` carry out `command` and waits until it has.
  fn ask(&mut self, watcher: &ActorRef, command: Command) {
    watcher.tell(command, self.system.dead_letters());
    loop {
      match self.reports.recv_timeout(self.wait).expect("the watcher carries out the command") {
        | Report::Done => return,
        | Report::Notice { watcher, existence_confirmed } => self.notices.push((watcher, existence_confirmed)),
        | Report::Restarted { cause } => panic!("a watcher failed: {cause}"),
        | Report::Gone => panic!("a watcher got its own message"),
      }
    }
  }

  /// Takes the only thread of `dispatcher`, behind every run that was due on
  /// it, so the actors of those runs are back in their mailboxes.
  fn hold(&mut self, dispatcher: &str) -> Held {
    let (entered, held) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let released = Arc::new(Mutex::new(released));
    let gate = self.system.actor_of(
      Props::new(move || Gate { entered: entered.clone(), release: Arc::clone(&released) }).with_dispatcher(dispatcher),
    );
    gate.tell("hold", self.system.dead_letters());
    held.recv_timeout(self.wait).expect("the gate has the thread");
    Held { _release: release }
  }

  /// Returns what `watchers` heard of the end of the target, in the order
  /// they heard it.
  fn notices(mut self, watchers: &[&ActorRef]) -> Vec<(&'static str, bool)> {
    drop(self.hold(TARGET));
    // A notice puts `Terminated` behind the first answer of its watcher.
    for watcher in watchers.iter().chain(watchers) {
      self.ask(watcher, Command::Answer);
    }
    self.notices
  }
}

/// Pekko answers a `Watch` that waits behind `Terminate` from the dead
/// letters, which do not confirm that the actor existed (`Mailbox.scala:331-345`,
/// `ActorRef.scala:665-671`).
#[test]
fn a_watch_behind_a_stop_does_not_confirm_that_the_actor_existed() {
  let mut world = World::new("WatchBehindStop");
  let watcher = world.watcher("w");
  drop(world.hold(WATCHERS));
  let held = world.hold(TARGET);
  let target = world.target.clone();

  world.system.stop(&target);
  world.system.watch(&watcher, &target);
  world.ask(&watcher, Command::Answer);
  drop(held);

  assert_eq!(world.notices(&[&watcher]), [("w", false)]);
}

/// The `Unwatch` of the watch before must not take the new watch away: the
/// watched actor handles `Unwatch` and `Watch` in the order they were sent.
#[test]
fn a_watch_behind_an_unwatch_is_told_of_the_end() {
  let mut world = World::new("WatchBehindUnwatch");
  let watcher = world.watcher("w");
  let target = world.target.clone();
  world.ask(&watcher, Command::Watch(target.clone()));
  let held = world.hold(TARGET);

  world.ask(&watcher, Command::Unwatch(target.clone()));
  drop(world.hold(WATCHERS));
  world.system.watch(&watcher, &target);
  world.ask(&watcher, Command::Answer);
  drop(held);
  world.system.stop(&target);

  assert_eq!(world.notices(&[&watcher]), [("w", true)]);
}

/// The actor tells the watchers it knows as it ends (`tellWatchersWeDied`),
/// and the dead letters answer the `Watch` behind `Terminate` after that.
#[test]
fn a_watcher_from_before_the_stop_hears_of_it_first() {
  let mut world = World::new("WatchOrder");
  // Made first, so the order of the notices is not the order of creation.
  let late = world.watcher("late");
  let early = world.watcher("early");
  let target = world.target.clone();
  world.ask(&early, Command::Watch(target.clone()));
  drop(world.hold(WATCHERS));
  let held = world.hold(TARGET);

  world.system.stop(&target);
  world.system.watch(&late, &target);
  world.ask(&late, Command::Answer);
  drop(held);

  assert_eq!(world.notices(&[&early, &late]), [("early", true), ("late", false)]);
}

/// What `checkWatchingSame` throws fails the actor that handles the `Watch`
/// (`dungeon/DeathWatch.scala:126-132`, `ActorCell.scala:542-543`), not the
/// thread that asks for the watch, and the watch from before stays.
#[test]
fn a_watch_over_the_watchers_own_message_fails_the_watcher() {
  let mut world = World::new("WatchOverMessage");
  let watcher = world.watcher("w");
  let target = world.target.clone();
  world.ask(&watcher, Command::WatchWithGone(target.clone()));

  world.system.watch(&watcher, &target);

  let Report::Restarted { cause } = world.reports.recv_timeout(world.wait).expect("the watcher restarts") else {
    panic!("the watcher took the watch");
  };
  assert!(cause.contains("termination message was not overwritten from [Some(gone)] to [None]"), "{cause}");
  world.system.stop(&target);
  let told = world.reports.recv_timeout(world.wait).expect("the watcher is told of the end");
  assert!(matches!(told, Report::Gone));
}
