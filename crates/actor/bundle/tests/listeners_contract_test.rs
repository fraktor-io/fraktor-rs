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

//! Contract tests for `Subscribers` (`org.apache.pekko.routing.Listeners`) derived from
//! Pekko v2.0.0 `actor/src/main/scala/org/apache/pekko/routing/Listeners.scala`.

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::listeners::{Subscribe, Subscribers, Unsubscribe, WithSubscribers};
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::sync::Mutex;
const SPEC_SYSTEM_NAME: &str = "ListenersContractTest";

fn expect_timeout() -> Duration {
  Duration::from_secs(5)
}

fn no_delivery_timeout() -> Duration {
  Duration::from_millis(100)
}

struct GossipWithSender {
  payload: &'static str,
  sender: ActorRef,
}

struct Broadcaster {
  subscribers: Subscribers,
  fallback_count: Arc<AtomicUsize>,
}

impl Actor for Broadcaster {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if self.subscribers.handle_management(&message) {
      return Ok(());
    }
    if let Some(custom) = message.downcast_ref::<GossipWithSender>() {
      self.subscribers.broadcast_with_sender(custom.payload, custom.sender.clone());
      return Ok(());
    }
    if let Some(text) = message.downcast_ref::<&'static str>() {
      if *text == "ping" {
        self.fallback_count.fetch_add(1, Ordering::SeqCst);
        context.sender().tell("pong", context.self_ref());
        return Ok(());
      }
      self.subscribers.broadcast(*text, context);
    };
    Ok(())
  }
}

struct RecordingListener {
  probe: ActorRef,
}

impl Actor for RecordingListener {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&'static str>() {
      self.probe.tell((*text, context.sender()), context.self_ref());
    };
    Ok(())
  }
}

fn spawn_broadcaster(spec: &mut FraktorSpec, fallback_count: Arc<AtomicUsize>) -> ActorRef {
  spec.system_mut().actor_of(Props::new(move || Broadcaster {
    subscribers: Subscribers::new(),
    fallback_count: fallback_count.clone(),
  }))
}

fn spawn_recording_listener(spec: &mut FraktorSpec, probe: ActorRef) -> ActorRef {
  spec.system_mut().actor_of(Props::new(move || RecordingListener { probe: probe.clone() }))
}

// Pekko v2.0.0 Listeners.scala:47-53, 58-61
// Empty listener set: WithListeners runs 0 times, Deafen of absent listener is a no-op,
// gossip sends nothing, and non-management messages fall through to the actor's receive.
#[test]
fn empty_set_deafen_absent_and_non_management_fallthrough() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fallback = Arc::new(AtomicUsize::new(0));
  let visits = Arc::new(AtomicUsize::new(0));
  let mut probe = TestProbe::new(spec.system_mut());
  let broadcaster = spawn_broadcaster(&mut spec, fallback.clone());
  let stranger = spawn_recording_listener(&mut spec, probe.ref_handle());

  let sender = spec.test_actor();
  broadcaster.tell(Unsubscribe::new(stranger), sender.clone());
  let visits_ref = visits.clone();
  broadcaster.tell(
    WithSubscribers::new(move |_| {
      visits_ref.fetch_add(1, Ordering::SeqCst);
    }),
    sender.clone(),
  );
  broadcaster.tell("silent", sender);
  broadcaster.tell("ping", probe.ref_handle());

  probe.expect_msg_within(expect_timeout(), "pong");
  assert_eq!(visits.load(Ordering::SeqCst), 0);
  assert_eq!(fallback.load(Ordering::SeqCst), 1);

  spec.terminate();
}

// Pekko v2.0.0 Listeners.scala:33-37, 48-53
// Re-subscribing after Deafen resumes delivery for both gossip and WithListeners; double Deafen is a no-op.
#[test]
fn re_listen_after_deafen_resumes_delivery() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fallback = Arc::new(AtomicUsize::new(0));
  let mut probe = TestProbe::new(spec.system_mut());
  let broadcaster = spawn_broadcaster(&mut spec, fallback);
  let listener = spawn_recording_listener(&mut spec, probe.ref_handle());

  let sender = spec.test_actor();
  broadcaster.tell(Subscribe::new(listener.clone()), sender.clone());
  broadcaster.tell(Unsubscribe::new(listener.clone()), sender.clone());
  broadcaster.tell(Unsubscribe::new(listener.clone()), sender.clone());
  broadcaster.tell("missed", sender.clone());

  probe.expect_no_message(TestTimeFactor::from_env().dilated(no_delivery_timeout()));

  broadcaster.tell(Subscribe::new(listener), sender.clone());
  broadcaster.tell("resumed", sender);

  let (msg, observed_sender) = probe.expect_msg_type::<(&'static str, ActorRef)>();
  assert_eq!(msg, "resumed");
  assert_eq!(observed_sender, broadcaster);

  spec.terminate();
}

// Pekko v2.0.0 Listeners.scala:56-61
// `gossip(msg)` uses `self` (broadcaster) by default inside an actor, and delivers with the
// provided sender when an explicit sender (including `dead_letters` / `noSender`) is passed.
#[test]
fn gossip_delivers_with_broadcaster_or_explicit_sender() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fallback = Arc::new(AtomicUsize::new(0));
  let mut probe = TestProbe::new(spec.system_mut());
  let custom_probe = TestProbe::new(spec.system_mut());
  let broadcaster = spawn_broadcaster(&mut spec, fallback);
  let listener = spawn_recording_listener(&mut spec, probe.ref_handle());

  let sender = spec.test_actor();
  broadcaster.tell(Subscribe::new(listener), sender.clone());

  broadcaster.tell("default-sender", sender.clone());
  let (msg1, sender1) = probe.expect_msg_type::<(&'static str, ActorRef)>();
  assert_eq!(msg1, "default-sender");
  assert_eq!(sender1, broadcaster);

  broadcaster.tell(GossipWithSender { payload: "custom-sender", sender: custom_probe.ref_handle() }, sender.clone());
  let (msg2, sender2) = probe.expect_msg_type::<(&'static str, ActorRef)>();
  assert_eq!(msg2, "custom-sender");
  assert_eq!(sender2, custom_probe.ref_handle());

  let dead_letters = spec.system().dead_letters();
  broadcaster.tell(GossipWithSender { payload: "no-sender", sender: dead_letters.clone() }, sender);
  let (msg3, sender3) = probe.expect_msg_type::<(&'static str, ActorRef)>();
  assert_eq!(msg3, "no-sender");
  assert_eq!(sender3, dead_letters);

  spec.terminate();
}

// Pekko v2.0.0 Listeners.scala:40, 58-61
// Listeners does not watch subscribers: stopping one listener without Deafen still delivers
// gossip to remaining live listeners.
#[test]
fn stopped_listener_without_deafen_does_not_block_live_listeners() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fallback = Arc::new(AtomicUsize::new(0));
  let mut dead_probe = TestProbe::new(spec.system_mut());
  let mut live_probe = TestProbe::new(spec.system_mut());
  let broadcaster = spawn_broadcaster(&mut spec, fallback);
  let dead_listener = spawn_recording_listener(&mut spec, dead_probe.ref_handle());
  let live_listener = spawn_recording_listener(&mut spec, live_probe.ref_handle());

  let sender = spec.test_actor();
  broadcaster.tell(Subscribe::new(dead_listener.clone()), sender.clone());
  broadcaster.tell(Subscribe::new(live_listener), sender.clone());

  dead_probe.watch(&dead_listener);
  spec.system_mut().stop(&dead_listener);
  let terminated = dead_probe.expect_msg_terminated_within(expect_timeout());
  assert_eq!(terminated.target(), &dead_listener);

  broadcaster.tell("after-stop", sender);

  let (msg, observed_sender) = live_probe.expect_msg_type::<(&'static str, ActorRef)>();
  assert_eq!(msg, "after-stop");
  assert_eq!(observed_sender, broadcaster);
  dead_probe.expect_no_message(TestTimeFactor::from_env().dilated(no_delivery_timeout()));

  spec.terminate();
}

// Pekko v2.0.0 Listeners.scala:40 (`protected val listeners: Set[ActorRef] = new TreeSet[ActorRef]`)
#[test]
fn with_listeners_traverses_in_actor_ref_tree_set_order() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fallback = Arc::new(AtomicUsize::new(0));
  let mut probe = TestProbe::new(spec.system_mut());
  let broadcaster = spawn_broadcaster(&mut spec, fallback);
  let probe_b = probe.ref_handle();
  let actor_b = spec
    .system_mut()
    .actor_of_named(Props::new(move || RecordingListener { probe: probe_b.clone() }), "b")
    .expect("named actor b");
  let probe_a = probe.ref_handle();
  let actor_a = spec
    .system_mut()
    .actor_of_named(Props::new(move || RecordingListener { probe: probe_a.clone() }), "a")
    .expect("named actor a");

  let sender = spec.test_actor();
  broadcaster.tell(Subscribe::new(actor_b.clone()), sender.clone());
  broadcaster.tell(Subscribe::new(actor_a.clone()), sender.clone());

  let visited = Arc::new(Mutex::new(Vec::new()));
  let visited_ref = visited.clone();
  broadcaster.tell(
    WithSubscribers::new(move |listener: &ActorRef| {
      if let Ok(mut guard) = visited_ref.lock() {
        guard.push(listener.path().to_string());
      }
    }),
    sender,
  );
  broadcaster.tell("ping", probe.ref_handle());
  probe.expect_msg_within(expect_timeout(), "pong");

  let order = visited.lock().expect("visited lock").clone();
  assert_eq!(order, vec![actor_a.path().to_string(), actor_b.path().to_string()]);
  spec.terminate();
}

/// A management message for the listener at `index`.
#[derive(Clone, Copy)]
enum Management {
  Listen(usize),
  Deafen(usize),
}

/// Every sequence of up to `max` management messages for `listeners` listeners.
fn management_sequences(listeners: usize, max: usize) -> Vec<Vec<Management>> {
  let mut sequences = vec![Vec::new()];
  let mut start = 0;
  for _ in 0..max {
    let end = sequences.len();
    for index in start..end {
      for listener in 0..listeners {
        for step in [Management::Listen(listener), Management::Deafen(listener)] {
          let mut longer = sequences[index].clone();
          longer.push(step);
          sequences.push(longer);
        }
      }
    }
    start = end;
  }
  sequences
}

/// How often one gossip reaches each of `listeners` listeners after `steps`.
fn deliveries_of_the_set(steps: &[Management], listeners: usize) -> Vec<usize> {
  let mut deliveries = vec![0; listeners];
  for step in steps {
    match *step {
      | Management::Listen(index) => deliveries[index] = 1,
      | Management::Deafen(index) => deliveries[index] = 0,
    }
  }
  deliveries
}

/// The same for a broken broadcaster that keeps a list and not a set.
fn deliveries_of_a_list(steps: &[Management], listeners: usize) -> Vec<usize> {
  let mut deliveries: Vec<usize> = vec![0; listeners];
  for step in steps {
    match *step {
      | Management::Listen(index) => deliveries[index] += 1,
      | Management::Deafen(index) => deliveries[index] = deliveries[index].saturating_sub(1),
    }
  }
  deliveries
}

/// The same for a broken broadcaster that ignores `Deafen`.
fn deliveries_without_deafen(steps: &[Management], listeners: usize) -> Vec<usize> {
  let mut deliveries = vec![0; listeners];
  for step in steps {
    if let Management::Listen(index) = *step {
      deliveries[index] = 1;
    }
  }
  deliveries
}

// Pekko v2.0.0 Listeners.scala:40, 48-61
// After any sequence of Listen and Deafen, both forms of `gossip` reach each current listener
// exactly once with the right sender, and nobody else.
#[test]
fn gossip_reaches_exactly_the_current_listeners_after_every_management_sequence() {
  const LISTENERS: usize = 2;
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut fence = TestProbe::new(spec.system_mut());
  let explicit_sender = TestProbe::new(spec.system_mut()).ref_handle();
  let mut probes: Vec<TestProbe> = (0..LISTENERS).map(|_| TestProbe::new(spec.system_mut())).collect();
  let listeners: Vec<ActorRef> =
    probes.iter().map(|probe| spawn_recording_listener(&mut spec, probe.ref_handle())).collect();
  let sender = spec.test_actor();
  let (mut list_differs, mut no_deafen_differs) = (0, 0);

  for steps in management_sequences(LISTENERS, 3) {
    let broadcaster = spawn_broadcaster(&mut spec, Arc::new(AtomicUsize::new(0)));
    for step in &steps {
      match *step {
        | Management::Listen(index) => {
          broadcaster.tell(Subscribe::new(listeners[index].clone()), sender.clone());
        },
        | Management::Deafen(index) => {
          broadcaster.tell(Unsubscribe::new(listeners[index].clone()), sender.clone());
        },
      }
    }
    broadcaster.tell("implicit", sender.clone());
    broadcaster.tell(GossipWithSender { payload: "explicit", sender: explicit_sender.clone() }, sender.clone());
    broadcaster.tell("ping", fence.ref_handle());
    fence.expect_msg_within(expect_timeout(), "pong");

    let mut observed = Vec::new();
    for (probe, listener) in probes.iter_mut().zip(&listeners) {
      listener.tell("end", sender.clone());
      let (mut implicit, mut explicit) = (0, 0);
      loop {
        let (text, from) = probe.expect_msg_type::<(&'static str, ActorRef)>();
        match text {
          | "implicit" => {
            assert_eq!(from, broadcaster, "gossip names the broadcaster as the sender");
            implicit += 1;
          },
          | "explicit" => {
            assert_eq!(from, explicit_sender, "gossip keeps the sender it is given");
            explicit += 1;
          },
          | _ => break,
        }
      }
      assert_eq!(implicit, explicit, "both forms of gossip reach the same listeners");
      observed.push(implicit);
    }

    assert_eq!(observed, deliveries_of_the_set(&steps, LISTENERS));
    list_differs += usize::from(observed != deliveries_of_a_list(&steps, LISTENERS));
    no_deafen_differs += usize::from(observed != deliveries_without_deafen(&steps, LISTENERS));
    spec.system_mut().stop(&broadcaster);
  }

  assert!(list_differs > 0, "a broadcaster that keeps a list is told apart");
  assert!(no_deafen_differs > 0, "a broadcaster that ignores Deafen is told apart");
  spec.terminate();
}
