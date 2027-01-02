// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

//! Owners in the kernel that let go of several values of the user in one go (#4224).
//!
//! The garbage collector of the JVM fails nobody, so Pekko has no counterpart. Here each of these values
//! panics in its drop, and two such panics at once end the process. So every test runs in a child process
//! of this binary.

use std::{
  any::TypeId,
  env,
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Error, LogEvent},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::message_queue::{MessagePriority, MessageQueue, PriorityQueue},
  drop_one_by_one::DropOneByOne,
  event::EventClass,
  message::{Envelope, Message, MessageEnvelope, MessageTransport},
  routing::{
    management::Routees, scatter_gather::ScatterGatherFirstCompletedRoutingLogic, selection::SelectedRoutee,
    tail_chopping::TailChoppingRoutingLogic, CustomRoutee, RoundRobinRoutingLogic, Routee, Router, RoutingLogic,
  },
  serialization::SerializationSettings,
  sync::SpinLockFactory,
};

const IN_CHILD: &str = "FRAKTOR_SEVERAL_VALUES_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .env("RUST_BACKTRACE", "0")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

static DROPS: AtomicUsize = AtomicUsize::new(0);

/// A value of the user whose drop panics.
struct Brittle;

impl Drop for Brittle {
  fn drop(&mut self) {
    DROPS.fetch_add(1, Ordering::SeqCst);
    panic!("the drop of a value panics (expected)");
  }
}

impl CustomRoutee for Brittle {
  fn send(&self, _message: Message, _sender: ActorRef) {}
}

fn brittle_routees() -> Vec<Routee> {
  (0..2).map(|_| Routee::Custom(Arc::new(Brittle))).collect()
}

/// Lets go of `owner`, the last one of two brittle values. Neither panic may reach the caller.
fn lets_go_of_two(owner: impl Sized) {
  assert_eq!(DROPS.load(Ordering::SeqCst), 0, "the owner keeps its values");
  panic::catch_unwind(AssertUnwindSafe(|| drop(owner))).expect("no panic of a drop reaches the caller");
  assert_eq!(DROPS.load(Ordering::SeqCst), 2, "each value is dropped once");
}

#[test]
fn a_priority_queue_lets_go_of_several_envelopes() {
  in_a_child_process("a_priority_queue_lets_go_of_several_envelopes", || {
    let system = ActorSystem::new("SeveralValues", Arc::new(ChannelBoundary::new()));
    let queue = PriorityQueue::new(|_: &Message| MessagePriority::new(0), true, &SpinLockFactory);
    for _ in 0..2 {
      let envelope = Envelope::new(system.dead_letters(), Message::new(Brittle), system.dead_letters());
      assert!(queue.enqueue(envelope).is_ok(), "the queue has no limit");
    }
    lets_go_of_two(queue);
  });
}

#[test]
fn a_router_lets_go_of_several_custom_routees() {
  in_a_child_process("a_router_lets_go_of_several_custom_routees", || {
    lets_go_of_two(Router::new(Arc::new(RoundRobinRoutingLogic::new()), brittle_routees()));
  });
}

#[test]
fn a_router_that_gets_other_routees_lets_go_of_several_custom_ones() {
  in_a_child_process("a_router_that_gets_other_routees_lets_go_of_several_custom_ones", || {
    let router = Router::new(Arc::new(RoundRobinRoutingLogic::new()), Vec::new());
    let replaced = router.with_routees(brittle_routees());
    let kept = replaced.with_routees(Vec::new());
    lets_go_of_two(replaced);
    assert!(kept.routees().is_empty());
  });
}

#[test]
fn a_destination_of_several_routees_lets_go_of_them() {
  in_a_child_process("a_destination_of_several_routees_lets_go_of_them", || {
    let routees = DropOneByOne(brittle_routees());
    let several = SelectedRoutee::Several(&routees).into_routee();
    drop(routees);
    lets_go_of_two(several);
  });
}

#[test]
fn a_reply_with_several_routees_lets_go_of_them() {
  in_a_child_process("a_reply_with_several_routees_lets_go_of_them", || {
    lets_go_of_two(Routees::new(brittle_routees()));
  });
}

/// Lets `logic` copy brittle routees, and lets go of the copy last.
fn lets_go_of_a_selection(logic: &dyn RoutingLogic) {
  let routees = DropOneByOne(brittle_routees());
  let selected = logic.select(&Message::new(()), &routees).into_routee();
  drop(routees);
  lets_go_of_two(selected);
}

#[test]
fn a_tail_chopping_delivery_lets_go_of_several_custom_routees() {
  in_a_child_process("a_tail_chopping_delivery_lets_go_of_several_custom_routees", || {
    lets_go_of_a_selection(&TailChoppingRoutingLogic::new(Duration::MAX, Duration::MAX));
  });
}

#[test]
fn a_scatter_gather_delivery_lets_go_of_several_custom_routees() {
  in_a_child_process("a_scatter_gather_delivery_lets_go_of_several_custom_routees", || {
    lets_go_of_a_selection(&ScatterGatherFirstCompletedRoutingLogic::new(Duration::MAX));
  });
}

/// An envelope that panics when the check of a sent message asks for its transport, and again in its drop.
struct Untransportable(Brittle);

impl MessageEnvelope for Untransportable {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn transport(&self) -> Option<&dyn MessageTransport> {
    panic!("the envelope has no transport (expected)")
  }
}

/// Notes that it got a message.
struct Worker(Arc<AtomicBool>);

impl Actor for Worker {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.store(true, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn a_send_survives_a_failing_transport_and_the_drop_of_its_message() {
  in_a_child_process("a_send_survives_a_failing_transport_and_the_drop_of_its_message", || {
    let settings = SerializationSettings::default().with_serialize_messages(true).with_no_verification_prefixes(&[]);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let mut system = ActorSystem::with_setup("SeveralValues", Arc::new(ChannelBoundary::new()), setup);
    let has_arrived = Arc::new(AtomicBool::new(false));
    let noted = Arc::clone(&has_arrived);
    let worker = system.actor_of(Props::new(move || Worker(Arc::clone(&noted))));
    system.run_until_idle();
    let (sender, logged) = mpsc::channel();
    let listener = system.downgrade().function_ref("errors", move |_, message| {
      let error = message.downcast_ref::<Error>().expect("an error");
      sender.send(error.message().unwrap_or_default().to_string()).unwrap_or_default();
    });
    system.event_stream().subscribe(Some(listener), EventClass::of::<Error>());

    worker.tell(Message::from_envelope(Untransportable(Brittle)), worker.no_sender());
    system.run_until_idle();

    assert_eq!(DROPS.load(Ordering::SeqCst), 1, "the message is dropped once");
    assert_eq!(logged.try_iter().collect::<Vec<_>>(), ["swallowing exception during message send"]);
    assert!(!has_arrived.load(Ordering::SeqCst), "a send that failed delivers nothing");
  });
}
