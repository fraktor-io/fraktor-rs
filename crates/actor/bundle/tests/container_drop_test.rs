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

//! Values of the user that panic as a state machine, an event bus, a hash ring or the serialization lets
//! go of them (#4089). A second panic while the first one unwinds aborts the process, so every case runs
//! in a child process.
//!
//! Not a port of a Pekko case: Pekko leaves these values to the garbage collector, which fails nobody.

use std::{
  env,
  fmt::{Display, Formatter, Result as FmtResult},
  num::NonZeroU32,
  panic::{catch_unwind, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    fsm::{Fsm, FsmState, FsmView},
    setup::ActorSystemSetup,
    test_support::fsm::FsmHandle,
    ActorContext, Props,
  },
  event::{LookupEventBus, ScanningEventBus},
  message::Message,
  routing::{ConsistentHash, MurmurHash},
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationSettings, Serializer, SerializerId,
  },
};

const IN_CHILD: &str = "FRAKTOR_ACTOR_CONTAINER_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn(&Bombs)) {
  if env::var_os(IN_CHILD).is_some() {
    return body(&Bombs::default());
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Makes bombs, and counts the ones that went off since they were armed.
#[derive(Clone, Default)]
struct Bombs {
  armed: Arc<AtomicBool>,
  drops: Arc<AtomicUsize>,
}

impl Bombs {
  fn bomb(&self, name: impl Into<String>) -> Bomb {
    Bomb { name: name.into(), bombs: self.clone() }
  }

  fn two(&self) -> [Bomb; 2] {
    ["one", "two"].map(|name| self.bomb(name))
  }

  fn arm(&self) {
    self.armed.store(true, Ordering::SeqCst);
  }

  fn expect_drops(&self, count: usize) {
    assert_eq!(self.drops.load(Ordering::SeqCst), count, "every value is dropped once");
  }

  /// Drops `container`, which lets no panic out, and expects `count` drops.
  fn expect_after_drop<C>(&self, container: C, count: usize) {
    self.arm();
    drop(container);
    self.expect_drops(count);
  }
}

/// A value of the user whose drop panics once it is armed, also while another panic unwinds.
#[derive(Clone)]
struct Bomb {
  name: String,
  bombs: Bombs,
}

impl PartialEq for Bomb {
  fn eq(&self, other: &Self) -> bool {
    self.name == other.name
  }
}

impl Display for Bomb {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str(&self.name)
  }
}

impl Drop for Bomb {
  fn drop(&mut self) {
    if self.bombs.armed.load(Ordering::SeqCst) {
      self.bombs.drops.fetch_add(1, Ordering::SeqCst);
      panic!("the drop of value {} panics (expected)", self.name);
    }
  }
}

fn new_system(setup: ActorSystemSetup) -> ActorSystem {
  let quiet = setup.with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));
  ActorSystem::with_setup("ContainerDrop", Arc::new(ChannelBoundary::new()), quiet)
}

type Machine = Fsm<Bomb, ()>;

/// Starts the machine that `build` completes, sends it `events`, arms the bombs, and stops it.
fn stop_a_machine(bombs: &Bombs, build: fn(&mut Machine, &Bombs), events: Vec<Message>) {
  let mut system = new_system(ActorSystemSetup::empty());
  let own = bombs.clone();
  let machine = system.actor_of(Props::with_context(move |context: &mut ActorContext<'_>| {
    let mut machine = Fsm::new(context);
    build(&mut machine, &own);
    machine
  }));
  system.run_until_idle();
  for event in events {
    machine.tell(event, machine.no_sender());
  }
  system.run_until_idle();
  bombs.arm();
  system.stop(&machine);
  system.run_until_idle();
  assert!(!system.is_terminated(), "the system goes on");
}

/// Each entry holds its name next to its function, and both panic.
#[test]
fn the_state_functions_of_a_machine() {
  in_a_child_process("the_state_functions_of_a_machine", |bombs| {
    let build = |machine: &mut Machine, bombs: &Bombs| {
      for held in bombs.two() {
        machine.when(held.clone(), move |_: &mut ActorContext<'_>, _: &FsmView<Bomb>, _: &Message, _: &()| {
          let _kept = &held;
          Ok(None)
        });
      }
    };
    stop_a_machine(bombs, build, Vec::new());
    bombs.expect_drops(4);
  });
}

/// A timeout keeps a name of its own beside the one of the state function.
#[test]
fn the_state_timeouts_of_a_machine() {
  in_a_child_process("the_state_timeouts_of_a_machine", |bombs| {
    let build = |machine: &mut Machine, bombs: &Bombs| {
      bombs.two().into_iter().for_each(|name| machine.when_with_state_timeout(name, None, |_, _, _, _| Ok(None)));
    };
    stop_a_machine(bombs, build, Vec::new());
    bombs.expect_drops(4);
  });
}

#[test]
fn the_transition_handlers_of_a_machine() {
  in_a_child_process("the_transition_handlers_of_a_machine", |bombs| {
    let build = |machine: &mut Machine, bombs: &Bombs| {
      let [plain, with_view] = bombs.two();
      machine.on_transition(move |_, _, _| {
        let _kept = &plain;
      });
      machine.on_transition_with_view(move |_, _, _, _| {
        let _kept = &with_view;
        Ok(())
      });
    };
    stop_a_machine(bombs, build, Vec::new());
    bombs.expect_drops(2);
  });
}

/// The log is the last to hold the events that the machine has handled.
#[test]
fn the_rolling_log_of_a_machine() {
  in_a_child_process("the_rolling_log_of_a_machine", |bombs| {
    let mut system = new_system(ActorSystemSetup::empty());
    let machine = system.actor_of(Props::with_context(|context: &mut ActorContext<'_>| {
      let mut machine = Fsm::<u8, ()>::new(context);
      drop(machine.with_log_depth(2));
      machine.start_with(1, ());
      machine.when(1, |_: &mut ActorContext<'_>, _: &FsmView<u8>, _: &Message, _: &()| Ok(Some(FsmState::stay())));
      machine
    }));
    bombs.two().into_iter().for_each(|event| machine.tell(Message::new(event), machine.no_sender()));
    system.run_until_idle();
    bombs.arm();
    system.stop(&machine);
    system.run_until_idle();
    bombs.expect_drops(2);
  });
}

#[test]
fn the_state_names_of_a_machine_handle() {
  in_a_child_process("the_state_names_of_a_machine_handle", |bombs| {
    let handle = FsmHandle::<Bomb, ()>::new();
    handle.set_state_names(bombs.two().into());
    bombs.expect_after_drop(handle, 2);
  });
}

#[test]
fn the_replaced_state_names_of_a_machine_handle() {
  in_a_child_process("the_replaced_state_names_of_a_machine_handle", |bombs| {
    let handle = FsmHandle::<Bomb, ()>::new();
    handle.set_state_names(bombs.two().into());
    bombs.arm();
    handle.set_state_names(Vec::new());
    bombs.expect_drops(2);
  });
}

/// A bus in which two subscriptions hold a classifier and a subscriber each.
fn lookup_bus(bombs: &Bombs) -> LookupEventBus<(), Bomb, Bomb> {
  let classifier = Bombs::default().bomb("one");
  let mut bus = LookupEventBus::new(move |(): &()| classifier.clone(), |_, _| {});
  bombs.two().into_iter().for_each(|name| assert!(bus.subscribe(name.clone(), name)));
  bus
}

fn scanning_bus(bombs: &Bombs) -> ScanningEventBus<(), Bomb, Bomb> {
  let mut bus = ScanningEventBus::new(|_, (): &()| true, |_, _| {});
  bombs.two().into_iter().for_each(|name| assert!(bus.subscribe(name.clone(), name)));
  bus
}

#[test]
fn the_subscriptions_of_a_lookup_event_bus() {
  in_a_child_process("the_subscriptions_of_a_lookup_event_bus", |bombs| {
    let mut bus = LookupEventBus::new(|(): &()| 0, |_, _| {});
    bombs.two().into_iter().zip(0..).for_each(|(subscriber, to)| assert!(bus.subscribe(subscriber, to)));
    bombs.expect_after_drop(bus, 2);
  });
}

#[test]
fn the_subscriptions_of_a_scanning_event_bus() {
  in_a_child_process("the_subscriptions_of_a_scanning_event_bus", |bombs| {
    let mut bus = ScanningEventBus::new(|_: &i32, (): &()| true, |_, _| {});
    bombs.two().into_iter().zip(0..).for_each(|(subscriber, to)| assert!(bus.subscribe(subscriber, to)));
    bombs.expect_after_drop(bus, 2);
  });
}

/// One subscription holds two values of the user, which also go together when it ends.
#[test]
fn one_subscription_of_a_lookup_event_bus() {
  in_a_child_process("one_subscription_of_a_lookup_event_bus", |bombs| {
    let mut bus = lookup_bus(bombs);
    let [one, two] = ["one", "two"].map(|name| Bombs::default().bomb(name));
    bombs.arm();
    assert!(bus.unsubscribe(&one, &one));
    bombs.expect_drops(2);
    assert!(!bus.subscribe(bombs.bomb("two"), bombs.bomb("two")), "the table has the pair");
    bombs.expect_drops(4);
    assert!(bus.unsubscribe(&two, &two), "the bus goes on");
    bombs.expect_drops(6);
  });
}

#[test]
fn one_subscription_of_a_scanning_event_bus() {
  in_a_child_process("one_subscription_of_a_scanning_event_bus", |bombs| {
    let mut bus = scanning_bus(bombs);
    let [one, two] = ["one", "two"].map(|name| Bombs::default().bomb(name));
    bombs.arm();
    assert!(bus.unsubscribe(&one, &one));
    bombs.expect_drops(2);
    assert!(!bus.subscribe(bombs.bomb("two"), bombs.bomb("two")), "the table has the pair");
    bombs.expect_drops(4);
    assert!(bus.unsubscribe(&two, &two), "the bus goes on");
    bombs.expect_drops(6);
  });
}

/// Three names, in their order, whose only virtual nodes have the same place in the ring.
fn colliding_names() -> [String; 3] {
  let names = [2_745_157, 289_279, 354_518].map(|number| format!("node-{number}"));
  let [first, second, third] = names.each_ref().map(|name| MurmurHash::string_hash(name));
  assert_eq!((first, second), (second, third), "the names have one hash");
  names
}

fn ring(nodes: impl IntoIterator<Item = Bomb>) -> ConsistentHash<Bomb> {
  ConsistentHash::new(nodes, NonZeroU32::MIN)
}

/// The ring holds each node in its table and in its order.
#[test]
fn the_nodes_of_a_hash_ring() {
  in_a_child_process("the_nodes_of_a_hash_ring", |bombs| {
    let ring = ring(bombs.two());
    bombs.expect_after_drop(ring, 4);
  });
}

/// Two nodes wait behind the owner of their place.
#[test]
fn the_colliding_nodes_of_a_hash_ring() {
  in_a_child_process("the_colliding_nodes_of_a_hash_ring", |bombs| {
    let ring = ring(colliding_names().map(|name| bombs.bomb(name)));
    bombs.expect_after_drop(ring, 4);
  });
}

/// The copies of the nodes that a changed ring does not keep go one by one as well.
#[test]
fn a_hash_ring_that_changes() {
  in_a_child_process("a_hash_ring_that_changes", |bombs| {
    let names = colliding_names();
    let quiet = names.clone().map(|name| Bombs::default().bomb(name));
    let full = ring(names.map(|name| bombs.bomb(name)));
    bombs.arm();
    let smaller = full.remove(&quiet[0]);
    assert_eq!(smaller.node_for_str("key").map(ToString::to_string), Some(quiet[1].name.clone()));
    let same = smaller.add(bombs.bomb(quiet[0].name.clone()));
    assert_eq!(same.node_for_str("key").map(ToString::to_string), Some(quiet[0].name.clone()));
    drop((full, smaller, same));
    assert!(bombs.drops.load(Ordering::SeqCst) > 11, "the nodes of the three rings and the copies are gone");
  });
}

struct HeldSerializer {
  id: SerializerId,
  _held: Bomb,
}

impl Serializer for HeldSerializer {
  fn identifier(&self) -> SerializerId {
    self.id
  }

  fn class_name(&self) -> &str {
    "example.HeldSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(()))
  }
}

/// A setup that gives the serialization two serializers with the identifiers `ids`, and keeps neither.
fn two_serializers(bombs: &Bombs, ids: [i32; 2]) -> SerializationSetup {
  let bombs = bombs.clone();
  SerializationSetup::new(move |cx| {
    let bound = [cx.types().register::<u8>("example.One"), cx.types().register::<u16>("example.Two")];
    let details = bombs.two().into_iter().zip(ids).zip(bound).map(|((held, id), ty)| {
      let name = held.name.clone();
      SerializerDetails::new(&name, Arc::new(HeldSerializer { id: SerializerId::new(id), _held: held }), vec![ty])
    });
    details.collect()
  })
}

#[test]
fn the_serializers_of_a_system() {
  in_a_child_process("the_serializers_of_a_system", |bombs| {
    let mut system = new_system(ActorSystemSetup::empty().with_setup(two_serializers(bombs, [41, 42])));
    bombs.arm();
    drop(system.terminate_and_run());
    drop(system);
    bombs.expect_drops(2);
  });
}

/// Starts a system that refuses its serialization, and returns what the panic says.
fn refused_start(bombs: &Bombs, setup: ActorSystemSetup) -> String {
  bombs.arm();
  let Err(payload) = catch_unwind(AssertUnwindSafe(|| new_system(setup))) else {
    panic!("the system has started");
  };
  payload.downcast_ref::<String>().cloned().expect("the panic has a text")
}

/// The serializers by their alias are the last to go when the registry refuses one of them.
#[test]
fn the_serializers_of_a_refused_registry() {
  in_a_child_process("the_serializers_of_a_refused_registry", |bombs| {
    let setup = ActorSystemSetup::empty().with_setup(two_serializers(bombs, [41, 41]));
    let failure = refused_start(bombs, setup);
    assert!(failure.contains("is not unique"), "{failure}");
    bombs.expect_drops(2);
  });
}

/// The details of the setup are the last to go when the settings name an unknown serializer.
#[test]
fn the_serializers_of_a_refused_setting() {
  in_a_child_process("the_serializers_of_a_refused_setting", |bombs| {
    let settings = SerializationSettings::default().with_serializer("unknown", "example.Unknown");
    let setup = ActorSystemSetup::empty().with_setup(two_serializers(bombs, [41, 42])).with_setup(settings);
    let failure = refused_start(bombs, setup);
    assert!(failure.contains("No serializer factory named"), "{failure}");
    bombs.expect_drops(2);
  });
}
