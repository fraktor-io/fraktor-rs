// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A pool makes and watches its first routees on the cell of its head before
//! others can find the head, and before the head starts
//! (`RoutedActorCell.scala:69-73, 114-130`, `dungeon/Children.scala:321, 348`, #3052).

use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{configuration::DebugSettings, ActorSystem, WeakActorSystem},
    dead_letter::{DeadLetter, SuppressedDeadLetter},
    logging::{Debug, LogEvent, LogLevel},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, PoisonPill, Props, Terminated,
  },
  dispatch::{DispatcherConfig, DispatcherKind, Dispatchers},
  event::EventClass,
  message::Message,
  routing::{
    router_config::{PoolKind, RouterConfig},
    Resizer, Routee,
  },
};
use fraktor_testkit::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;

const ROUTEES: usize = 2;

type Log = Arc<Mutex<Vec<String>>>;

/// The routees that a pool has made, each with what it has as `context.parent`.
type Made = Arc<Mutex<Vec<(ActorRef, ActorRef)>>>;

fn recording_system(name: &str) -> (ActorSystem, Log) {
  let settings = DebugSettings::defaults().with_lifecycle(true);
  let calling_thread =
    DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
  let setup = ActorSystemSetup::empty()
    .and(settings)
    .with_setup(Dispatchers::with_defaults().with_config_if_absent(calling_thread));
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  system.event_stream().set_log_level(LogLevel::Debug);
  let log = Log::default();
  let recorder = system.function_ref("recorder", {
    let log = Arc::clone(&log);
    move |_: Option<&ActorRef>, message: Message| {
      let entry = if let Some(event) = message.downcast_ref::<Debug>() {
        event.message().map(|text| format!("{} {text}", event.log_source()))
      } else if let Some(letter) = message.downcast_ref::<SuppressedDeadLetter>() {
        letter.message().downcast_ref::<Terminated>().map(|notice| format!("suppressed {notice:?}"))
      } else if let Some(letter) = message.downcast_ref::<DeadLetter>() {
        letter.message().downcast_ref::<&'static str>().map(|text| format!("dead {text}"))
      } else {
        None
      };
      log.lock().unwrap().extend(entry);
    }
  });
  for class in [EventClass::of::<Debug>(), EventClass::of::<SuppressedDeadLetter>(), EventClass::of::<DeadLetter>()] {
    assert!(system.event_stream().subscribe(Some(recorder.clone()), class));
  }
  (system, log)
}

struct Idle;

/// Notes itself and its parent as soon as it is created.
fn routee(made: &Made) -> Props {
  let made = Arc::clone(made);
  Props::with_context(move |context| {
    made.lock().unwrap().push((context.self_ref(), context.parent()));
    Idle
  })
  .with_dispatcher(CALLING_THREAD_DISPATCHER_ID)
}

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// What the initial resize does, which runs after the routees are made and before the
/// head starts (`RoutedActorCell.scala:128-130`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InitialResize {
  Look,
  EndRoutees,
  Throw,
  EndRouteesAndThrow,
}

impl InitialResize {
  fn ends_routees(self) -> bool {
    matches!(self, Self::EndRoutees | Self::EndRouteesAndThrow)
  }

  fn throws(self) -> bool {
    matches!(self, Self::Throw | Self::EndRouteesAndThrow)
  }
}

/// Tells whether the pool can be found by its path in the initial resize, and does what
/// the test asks for.
struct Looker {
  system: WeakActorSystem,
  found: Arc<Mutex<Option<bool>>>,
  made: Made,
  does: InitialResize,
}

impl Resizer for Looker {
  fn is_time_for_resize(&self, message_counter: u64) -> Result<bool, ActorError> {
    Ok(message_counter == 0)
  }

  fn resize(&self, current_routees: &[Routee]) -> Result<i32, ActorError> {
    let routees = current_routees.iter().map(|routee| match routee {
      | Routee::ActorRef(routee) => routee,
      | other => panic!("a pool makes its own routees: {other:?}"),
    });
    for routee in routees {
      let head = self.made.lock().unwrap()[0].1.clone();
      *self.found.lock().unwrap() = Some(self.system.resolve_actor_ref(&routee.path().parent()) == head);
      if self.does.ends_routees() {
        routee.tell(PoisonPill, routee.no_sender());
        assert!(routee.is_mailbox_closed(), "a routee on the calling thread ends at once");
      }
    }
    assert!(!self.does.throws(), "the resizer refuses the start");
    Ok(0)
  }
}

/// Creates the pool with `context.actor_of`.
struct Parent {
  found: Arc<Mutex<Option<bool>>>,
  made: Made,
  does: InitialResize,
}

impl Actor for Parent {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let looker = Looker {
      system: context.system(),
      found: Arc::clone(&self.found),
      made: Arc::clone(&self.made),
      does: self.does,
    };
    let config = RouterConfig::new(PoolKind::RoundRobin, ROUTEES).with_resizer(looker);
    let created = context.actor_of(routee(&self.made).with_router(config), "pool");
    assert_eq!(created.is_err(), self.does.throws(), "{created:?}");
    Ok(())
  }
}

/// What a test sees of the creation of a pool.
struct Seen {
  log: Vec<String>,
  /// Whether the pool could be found by its path in its initial resize.
  found: Option<bool>,
  /// The routees, each with what it has as `context.parent` when it is created.
  made: Vec<(ActorRef, ActorRef)>,
}

fn create_pool(name: &str, does: InitialResize) -> Seen {
  let (mut system, log) = recording_system(name);
  let (found, made) = (Arc::new(Mutex::new(None)), Made::default());
  let parent = system
    .actor_of_named(
      Props::new({
        let (found, made) = (Arc::clone(&found), Arc::clone(&made));
        move || Parent { found: Arc::clone(&found), made: Arc::clone(&made), does }
      }),
      "parent",
    )
    .unwrap();
  system.run_until_idle();
  parent.tell("create", system.dead_letters());
  system.run_until_idle();
  let made = made.lock().unwrap().clone();
  if does.throws() {
    // Nobody stops the routees of a refused pool (`RoutedActorCell.scala:114-130`), so
    // those that still run may end at any time after the refusal.
    for (routee, _) in &made {
      routee.tell(PoisonPill, routee.no_sender());
      assert!(routee.is_mailbox_closed(), "a routee on the calling thread ends at once");
    }
    system.run_until_idle();
  }
  let log = log.lock().unwrap().clone();
  let found = *found.lock().unwrap();
  Seen { log, found, made }
}

/// Where `log` first has an entry of the actor `name` that starts with `text`.
fn position(log: &[String], name: &str, text: &str) -> Option<usize> {
  log.iter().position(|entry| entry.contains(&format!("{name} {text}")))
}

#[test]
fn a_routee_that_ends_before_the_first_run_of_the_head_has_been_watched() {
  let Seen { log, .. } = create_pool("PoolRouteeWatch", InitialResize::EndRoutees);
  for routee in ["pool/$a", "pool/$b"] {
    let watched = position(&log, routee, "now watched by");
    let stopped = position(&log, routee, "stopped");
    assert!(watched.is_some() && watched < stopped, "{routee} is watched before it ends: {log:#?}");
  }
}

#[test]
fn a_pool_cannot_be_found_before_its_routees_exist_and_it_has_started() {
  let Seen { log, found, .. } = create_pool("PoolLookup", InitialResize::Look);
  assert_eq!(found, Some(false), "others find the pool only after `RoutedActorCell.start`: {log:#?}");
}

/// The parent of a cell is what it was made with (`ActorCell.parent`), so a routee has the
/// head of its pool also while nobody else can find that.
#[test]
fn a_first_routee_has_the_head_as_its_parent_before_the_pool_can_be_found() {
  let Seen { made, .. } = create_pool("PoolParent", InitialResize::Look);
  let names: Vec<_> = made.iter().map(|(_, parent)| parent.path().name().to_string()).collect();
  assert_eq!(names, ["pool"; ROUTEES]);
}

/// The refused head keeps its `UnstartedCell`, which queues what comes for it
/// (`RepointableActorRef.scala:129-131, 292-303`). It has watched its routees, and the end
/// of a routee reaches nobody, whether that comes before the refusal or after it.
#[test]
fn a_refused_pool_start_publishes_no_terminated_dead_letters() {
  for does in [InitialResize::Throw, InitialResize::EndRouteesAndThrow] {
    let Seen { log, made, .. } = create_pool("PoolRefused", does);
    assert_eq!(made.len(), ROUTEES, "{does:?}: the pool has made its routees");
    for routee in ["pool/$a", "pool/$b"] {
      assert!(position(&log, routee, "stopped").is_some(), "{does:?}: {routee} has ended: {log:#?}");
    }
    let suppressed: Vec<_> = log.iter().filter(|entry| entry.starts_with("suppressed")).collect();
    assert!(suppressed.is_empty(), "the head watched its routees itself ({does:?}): {suppressed:#?}");
  }
}
