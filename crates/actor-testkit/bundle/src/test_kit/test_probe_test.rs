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

//! Unit tests for [`TestProbe`](super::TestProbe).

use crate::test_kit_extension::TestKitSettings;
use crate::test_kit_extension::TestTimeFactor;
use std::panic::catch_unwind;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::AllDeadLetters;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::Kill;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;

use super::TestProbe;
use crate::test_actors::echo_actor_props;
use crate::test_kit::un_watch::UnWatch;
use crate::test_kit::watch::Watch;
use crate::test_kit::AutoPilot;
use crate::test_kit::AutoPilotControl;
use crate::test_kit::ReceiveWhile;

use core::any::Any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::time::Instant;
fn failure_text(failure: Box<dyn Any + Send>) -> String {
  match failure.downcast::<String>() {
    | Ok(text) => *text,
    | Err(failure) => failure.downcast::<&'static str>().map(|text| text.to_string()).unwrap_or_default(),
  }
}

#[test]
fn fish_for_message_fails_when_no_message_matches_in_time() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  probe.ref_handle().tell("other", probe.ref_handle());

  let failure = catch_unwind(AssertUnwindSafe(|| {
    probe.fish_for_message(Duration::from_millis(50), |message: &Message| message == *"wanted");
  }))
  .expect_err("fish_for_message returned although nothing matched");

  assert!(failure_text(failure).contains("during fishForMessage"));
}

#[test]
fn fish_for_specific_message_fails_when_no_message_matches_in_time() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  probe.ref_handle().tell("other", probe.ref_handle());

  let failure = catch_unwind(AssertUnwindSafe(|| {
    probe.fish_for_specific_message(Duration::from_millis(50), |_: &Message| None::<()>);
  }))
  .expect_err("fish_for_specific_message returned although nothing matched");

  assert!(failure_text(failure).contains("during fishForSpecificMessage"));
}

#[test]
fn fish_for_message_updates_last_message() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let other = TestProbe::new(&mut system);
  let other_ref = other.ref_handle();
  probe.ref_handle().tell("skip", probe.ref_handle());
  probe.ref_handle().tell("wanted", other_ref.clone());

  let found = probe.fish_for_message(Duration::from_millis(200), |message: &Message| message == *"wanted");

  assert_eq!(found, *"wanted");
  assert_eq!(
    probe.last_message().sender(),
    &other_ref,
    "fish_for_message did not record the sender of the message it accepted"
  );
}

#[test]
#[should_panic(expected = "terminat")]
fn creating_a_probe_after_terminate_is_rejected() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  system.terminate_and_run();

  let _probe = TestProbe::new(&mut system);
}

#[test]
fn watching_a_live_probe_receives_no_terminated() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let other = TestProbe::new(&mut system);
  let other_ref = other.ref_handle();

  probe.watch(&other_ref);
  probe.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(50)));
}

struct AnswerOnce {
  answered: bool,
}

impl AutoPilot for AnswerOnce {
  fn run(&mut self, sender: &ActorRef, _message: Message) -> AutoPilotControl {
    if !self.answered {
      self.answered = true;
      sender.tell("reply", sender.clone());
    }
    AutoPilotControl::KeepRunning
  }
}

#[test]
fn a_pilot_that_sends_to_its_own_probe_does_not_deadlock() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let probe_ref = probe.ref_handle();
  probe.set_auto_pilot(AnswerOnce { answered: false });

  probe_ref.tell("go", probe_ref.clone());

  probe.expect_msg(&"go");
  probe.expect_msg(&"reply");
}

/// Counts every message it is given and, on the first run, tells the test that
/// it started before waiting for the test to let it go.
struct BlockingPilot {
  runs: Arc<AtomicUsize>,
  started: mpsc::Sender<usize>,
  release: mpsc::Receiver<()>,
}

impl AutoPilot for BlockingPilot {
  fn run(&mut self, _sender: &ActorRef, _message: Message) -> AutoPilotControl {
    let run = self.runs.fetch_add(1, Ordering::SeqCst) + 1;
    if run == 1 {
      let _ = self.started.send(run);
      let _ = self.release.recv();
    }
    AutoPilotControl::KeepRunning
  }
}

#[test]
fn messages_from_other_threads_during_a_pilot_run_are_piloted_in_order() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let probe_ref = probe.ref_handle();
  let runs = Arc::new(AtomicUsize::new(0));
  let (started_sender, started_receiver) = mpsc::channel();
  let (release_sender, release_receiver) = mpsc::channel();
  probe.set_auto_pilot(BlockingPilot { runs: Arc::clone(&runs), started: started_sender, release: release_receiver });
  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(5));

  // A thread of its own drives the system, so the test thread stays free
  // while the pilot holds the first run inside the test actor.
  probe_ref.tell("first", probe_ref.clone());
  let driven = system.downgrade();
  let driver = thread::spawn(move || driven.run_until_idle());
  assert_eq!(started_receiver.recv_timeout(wait).expect("the first message never reached the pilot"), 1);

  for text in ["second", "third"] {
    let reference = probe_ref.clone();
    thread::spawn(move || reference.tell(text, reference.clone())).join().expect("a sending thread panicked");
  }
  assert_eq!(runs.load(Ordering::SeqCst), 1, "a message sent while the pilot ran was handled beside it");
  release_sender.send(()).expect("the pilot waits for the release");
  driver.join().expect("the driving thread panicked");

  probe.expect_msg_within(wait, &"first");
  probe.expect_msg_within(wait, &"second");
  probe.expect_msg_within(wait, &"third");
  assert_eq!(runs.load(Ordering::SeqCst), 3, "a message sent while the pilot ran did not reach the pilot");
}

/// Fails the test actor on `"boom"`, as a pilot that throws fails Pekko's
/// `TestActor`.
struct PanicOnBoom;

impl AutoPilot for PanicOnBoom {
  fn run(&mut self, _sender: &ActorRef, message: Message) -> AutoPilotControl {
    assert!(message != *"boom", "the pilot fails on boom");
    AutoPilotControl::KeepRunning
  }
}

#[test]
fn a_failing_pilot_restarts_the_probe_without_its_pilot_and_filter() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut listener = TestProbe::with_name(&mut system, "listener");
  system.event_stream().subscribe(Some(listener.ref_handle()), EventClass::of::<DeadLetter>());
  let mut probe = TestProbe::new(&mut system);
  let probe_ref = probe.ref_handle();
  probe.ignore_msg(|message| *message == "ignored");
  probe.set_auto_pilot(PanicOnBoom);

  probe_ref.tell("queued", probe_ref.clone());
  probe_ref.tell("boom", probe_ref.clone());
  // The system guardian restarts the failed test actor; the default
  // `preRestart` runs `postStop`, which leaves the queue to dead letters, and
  // the new incarnation starts with neither the filter nor the pilot.
  let letter = listener.expect_msg_type::<DeadLetter>();
  assert!(*letter.message() == "queued", "the dead letter carries {:?}", letter.message());
  assert_eq!(*letter.recipient(), probe_ref);
  listener.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));

  probe_ref.tell("ignored", probe_ref.clone());
  probe_ref.tell("boom", probe_ref.clone());
  probe.expect_msg(&"queued");
  probe.expect_msg(&"ignored");
  probe.expect_msg(&"boom");
  assert!(!system.is_actor_terminated(&probe_ref), "the failure restarts the probe instead of stopping it");
}

/// Sends `"noise"` to the probe on every tick and ticks itself again.
struct NoiseSender {
  probe: ActorRef,
}

impl Actor for NoiseSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<usize>().is_some() {
      self.probe.tell("noise", context.self_ref());
      context.self_ref().tell(1usize, context.self_ref());
    };
    Ok(())
  }
}

#[test]
fn fish_for_message_times_out_while_an_actor_keeps_sending_it_noise() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let probe_ref = probe.ref_handle();
  let actor = system.actor_of(Props::new(move || NoiseSender { probe: probe_ref.clone() }));
  actor.tell(1usize, actor.clone());
  let started = Instant::now();

  let outcome = catch_unwind(AssertUnwindSafe(|| {
    probe.fish_for_message(Duration::from_millis(200), |message| *message == "never");
  }));

  let elapsed = started.elapsed();
  assert!(outcome.is_err(), "fish_for_message returned although no message matched");
  let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(4));
  assert!(elapsed < limit, "fish_for_message kept settling after its deadline for {elapsed:?}");
}

#[test]
fn receive_while_takes_the_messages_of_the_probe() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  probe.ref_handle().tell(1usize, probe.ref_handle());
  probe.ref_handle().tell("stop", probe.ref_handle());

  let received = probe.receive_while(ReceiveWhile::new().max(Duration::from_millis(200)), |message: &Message| {
    message.downcast_ref::<usize>().copied()
  });

  assert_eq!(received, vec![1]);
  probe.expect_msg_within(Duration::from_millis(200), "stop");
}

#[test]
fn a_message_sent_after_the_poison_pill_goes_to_dead_letters() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut target = TestProbe::with_name(&mut system, "target");
  let mut watcher = TestProbe::with_name(&mut system, "watcher");
  let mut listener = TestProbe::with_name(&mut system, "listener");
  system.event_stream().subscribe(Some(listener.ref_handle()), EventClass::of::<DeadLetter>());
  let target_ref = target.ref_handle();
  watcher.watch(&target_ref);

  target_ref.tell(PoisonPill, watcher.ref_handle());
  target_ref.tell("after the pill", watcher.ref_handle());

  let terminated = watcher.expect_msg_terminated_within(Duration::from_secs(1));
  assert_eq!(*terminated.target(), target_ref);
  let letter = listener.expect_msg_type::<DeadLetter>();
  assert!(*letter.message() == "after the pill", "the dead letter carries {:?}", letter.message());
  assert_eq!(*letter.recipient(), target_ref);
  target.expect_no_message(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
}

#[test]
fn a_probe_that_subscribes_to_dead_letters_does_not_receive_its_own_after_the_poison_pill() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let target = TestProbe::with_name(&mut system, "target");
  let mut watcher = TestProbe::with_name(&mut system, "watcher");
  let target_ref = target.ref_handle();
  system.event_stream().subscribe(Some(target_ref.clone()), EventClass::of::<AllDeadLetters>());
  watcher.watch(&target_ref);

  let (sent, done) = mpsc::channel();
  let sender = watcher.ref_handle();
  let sending = target_ref.clone();
  thread::spawn(move || {
    sending.tell(PoisonPill, sender.clone());
    sending.tell("after the pill", sender);
    let _ = sent.send(());
  });
  done
    .recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(10)))
    .expect("the sends return although the probe receives dead letters");

  let terminated = watcher.expect_msg_terminated_within(Duration::from_secs(1));
  assert_eq!(*terminated.target(), target_ref);
}

/// Stops `target` while the probe handles its next message.
struct StopOnMessage {
  system: WeakActorSystem,
  target: ActorRef,
}

impl AutoPilot for StopOnMessage {
  fn run(&mut self, _sender: &ActorRef, _message: Message) -> AutoPilotControl {
    self.system.stop(&self.target);
    AutoPilotControl::NoAutoPilot
  }
}

#[test]
fn a_message_in_hand_when_the_probe_stops_goes_to_dead_letters() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let target = TestProbe::with_name(&mut system, "target");
  let mut listener = TestProbe::with_name(&mut system, "listener");
  system.event_stream().subscribe(Some(listener.ref_handle()), EventClass::of::<DeadLetter>());
  let target_ref = target.ref_handle();
  target.set_auto_pilot(StopOnMessage { system: system.downgrade(), target: target_ref.clone() });

  target_ref.tell("in hand", listener.ref_handle());

  let letter = listener.expect_msg_type::<DeadLetter>();
  assert!(*letter.message() == "in hand", "the dead letter carries {:?}", letter.message());
  assert_eq!(*letter.recipient(), target_ref);
  assert_eq!(*letter.sender(), listener.ref_handle());
}

#[test]
fn a_watch_waits_behind_the_messages_sent_to_the_probe_before_it() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  // `stop` reaches the child of a probe at once. The guardian would stop a probe in a later turn.
  let target = TestProbe::with_name(&mut system, "parent").child_actor_of(echo_actor_props());
  let mut watcher = TestProbe::with_name(&mut system, "watcher");
  watcher.set_auto_pilot(StopOnMessage { system: system.downgrade(), target: target.clone() });
  system.run_until_idle();

  watcher.ref_handle().tell("stop the target", system.dead_letters());
  watcher.watch(&target);

  watcher.expect_msg(&"stop the target");
  let terminated = watcher.expect_msg_terminated_within(Duration::from_secs(1));
  assert_eq!(terminated.target(), &target);
  assert!(!terminated.existence_confirmed(), "the watch overtook the message that stops the target");
}

#[test]
fn an_unwatch_withdraws_the_watch_asked_before_it() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let target = TestProbe::with_name(&mut system, "target").ref_handle();
  let mut watcher = TestProbe::with_name(&mut system, "watcher");
  let mut control = TestProbe::with_name(&mut system, "control");
  watcher.watch(&target);
  control.watch(&target);
  system.run_until_idle();

  watcher.unwatch(&target);
  system.run_until_idle();
  system.stop(&target);

  let terminated = control.expect_msg_terminated_within(Duration::from_secs(1));
  assert_eq!(terminated.target(), &target);
  watcher.expect_no_message(Duration::ZERO);
}

#[test]
fn a_watch_and_an_unwatch_asked_of_a_stopped_probe_go_to_dead_letters() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let target = TestProbe::with_name(&mut system, "target").ref_handle();
  let mut stopped = TestProbe::with_name(&mut system, "stopped");
  let mut listener = TestProbe::with_name(&mut system, "listener");
  system.stop(&stopped.ref_handle());
  system.run_until_idle();
  system.event_stream().subscribe(Some(listener.ref_handle()), EventClass::of::<AllDeadLetters>());

  stopped.watch(&target);
  stopped.unwatch(&target);

  let watch = listener.expect_msg_type::<DeadLetter>();
  assert_eq!(watch.recipient(), &stopped.ref_handle());
  assert_eq!(watch.message().downcast_ref::<Watch>().map(Watch::target), Some(&target));
  let unwatch = listener.expect_msg_type::<DeadLetter>();
  assert_eq!(unwatch.recipient(), &stopped.ref_handle());
  assert_eq!(unwatch.message().downcast_ref::<UnWatch>().map(UnWatch::target), Some(&target));
  listener.expect_no_message(Duration::ZERO);
}

struct CountRuns {
  runs: Arc<AtomicUsize>,
}

impl AutoPilot for CountRuns {
  fn run(&mut self, _sender: &ActorRef, _message: Message) -> AutoPilotControl {
    self.runs.fetch_add(1, Ordering::SeqCst);
    AutoPilotControl::KeepRunning
  }
}

#[test]
fn a_watch_and_an_unwatch_reach_neither_the_pilot_nor_the_filter_nor_the_queue() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let target = TestProbe::with_name(&mut system, "target").ref_handle();
  let mut probe = TestProbe::new(&mut system);
  let piloted = Arc::new(AtomicUsize::new(0));
  let judged = Arc::new(AtomicUsize::new(0));
  probe.set_auto_pilot(CountRuns { runs: Arc::clone(&piloted) });
  probe.ignore_msg({
    let judged = Arc::clone(&judged);
    move |_| {
      judged.fetch_add(1, Ordering::SeqCst);
      false
    }
  });

  probe.watch(&target);
  probe.unwatch(&target);
  probe.expect_no_message(Duration::ZERO);
  assert_eq!((piloted.load(Ordering::SeqCst), judged.load(Ordering::SeqCst)), (0, 0));

  probe.ref_handle().tell("a message", system.dead_letters());
  probe.expect_msg(&"a message");
  assert_eq!((piloted.load(Ordering::SeqCst), judged.load(Ordering::SeqCst)), (1, 1));
}

struct FromAnotherThread {
  target: ActorRef,
  sender: ActorRef,
  kill: bool,
}

/// Sends `Kill` or `Identify` from a thread it starts and joins inside its own
/// `receive`, so the system is lent to the driving thread while the probe's
/// handler runs on the new one.
struct Relay {
  sender_failed: Arc<AtomicBool>,
}

impl Actor for Relay {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(request) = message.downcast_ref::<FromAnotherThread>() else {
      return Ok(());
    };
    let (target, sender, kill) = (request.target.clone(), request.sender.clone(), request.kill);
    let sent = thread::spawn(move || {
      if kill {
        target.tell(Kill, sender);
      } else {
        target.tell(Identify::new(7_u32), sender);
      }
    })
    .join();
    if sent.is_err() {
      self.sender_failed.store(true, Ordering::SeqCst);
    };
    Ok(())
  }
}

fn spawn_relay(system: &mut ActorSystem) -> (ActorRef, Arc<AtomicBool>) {
  let sender_failed = Arc::new(AtomicBool::new(false));
  let relay = system.actor_of(Props::new({
    let sender_failed = Arc::clone(&sender_failed);
    move || Relay { sender_failed: Arc::clone(&sender_failed) }
  }));
  (relay, sender_failed)
}

#[test]
fn an_identify_from_another_thread_while_the_system_runs_is_answered() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let target = TestProbe::with_name(&mut system, "target");
  let mut listener = TestProbe::with_name(&mut system, "listener");
  let (relay, sender_failed) = spawn_relay(&mut system);
  let target_ref = target.ref_handle();

  listener.send(&relay, FromAnotherThread { target: target_ref.clone(), sender: listener.ref_handle(), kill: false });

  let identity = listener.expect_msg_type::<ActorIdentity>();
  assert_eq!(identity.actor_ref(), Some(&target_ref));
  assert!(!sender_failed.load(Ordering::SeqCst), "the sender on another thread failed");
}

#[test]
fn a_kill_from_another_thread_while_the_system_runs_stops_the_probe() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let target = TestProbe::with_name(&mut system, "target");
  let mut watcher = TestProbe::with_name(&mut system, "watcher");
  let (relay, sender_failed) = spawn_relay(&mut system);
  let target_ref = target.ref_handle();
  watcher.watch(&target_ref);

  watcher.send(&relay, FromAnotherThread { target: target_ref.clone(), sender: watcher.ref_handle(), kill: true });

  let terminated = watcher.expect_msg_terminated_within(Duration::from_secs(1));
  assert_eq!(*terminated.target(), target_ref);
  assert!(!sender_failed.load(Ordering::SeqCst), "the sender on another thread failed");
}

#[test]
fn receive_n_returns_expected_messages_in_order() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let sender = TestProbe::new(&mut system);
  let sender_ref = sender.ref_handle();

  probe.ref_handle().tell("first", sender_ref.clone());
  probe.ref_handle().tell("second", sender_ref.clone());
  probe.ref_handle().tell("third", sender_ref.clone());

  let received = probe.receive_n(3, Duration::from_secs(1));
  let payloads: Vec<&'static str> =
    received.iter().map(|entry| *entry.message().downcast_ref::<&'static str>().expect("string payload")).collect();

  assert_eq!(payloads, ["first", "second", "third"]);
  assert_eq!(*probe.last_message().message(), *"third");
  assert_eq!(probe.last_message().sender(), &sender_ref);
}

#[test]
fn receive_n_zero_returns_empty_without_waiting() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);

  let received = probe.receive_n(0, Duration::ZERO);

  assert!(received.is_empty());
}

#[test]
fn receive_n_zero_with_max_duration_returns_empty_without_panicking() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);

  let received = probe.receive_n(0, Duration::MAX);

  assert!(received.is_empty());
}

#[test]
fn receive_n_with_max_duration_receives_queued_message_without_panicking() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let sender = probe.ref_handle();
  probe.ref_handle().tell("ready", sender.clone());

  let received = probe.receive_n(1, Duration::MAX);

  assert_eq!(received.len(), 1);
  assert_eq!(*received[0].message(), *"ready");
  assert_eq!(received[0].sender(), &sender);
}

#[test]
fn receive_n_handles_overflowing_time_factor_without_panicking() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let settings = TestKitSettings::with_time_factor(TestTimeFactor::new(f64::MAX));
  let mut probe = TestProbe::with_settings(&mut system, settings);
  let sender = probe.ref_handle();
  probe.ref_handle().tell("dilated", sender.clone());

  let received = probe.receive_n(1, Duration::from_secs(1));

  assert_eq!(received.len(), 1);
  assert_eq!(*received[0].message(), *"dilated");
  assert_eq!(received[0].sender(), &sender);
}

#[test]
fn receive_n_fails_when_fewer_than_n_messages_arrive_before_deadline() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  probe.ref_handle().tell("only-one", probe.ref_handle());

  let failure = catch_unwind(AssertUnwindSafe(|| {
    probe.receive_n(2, Duration::from_millis(50));
  }))
  .expect_err("receive_n returned although only one of two messages arrived");

  let text = failure_text(failure);
  assert!(text.contains("while expecting 2 messages (got 1)"), "unexpected failure text: {text}");
}

/// Runs `call` on a probe that has received `messages`, and returns the text
/// of its failure.
fn failure_of(messages: &[&'static str], call: impl FnOnce(&mut TestProbe)) -> String {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  for message in messages {
    probe.ref_handle().tell(*message, system.dead_letters());
  }
  failure_text(catch_unwind(AssertUnwindSafe(|| call(&mut probe))).expect_err("the call must fail"))
}

#[test]
fn all_of_compares_membership_in_both_directions_without_consuming_duplicates() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  for message in ["two", "two", "one"] {
    probe.ref_handle().tell(message, system.dead_letters());
  }
  assert!(probe.expect_msg_all_of::<str>(&[]).is_empty());
  let received = probe.expect_msg_all_of(&["one", "one", "two"]);
  assert_eq!(received[0], *"two");
  assert_eq!(received[1], *"two");
  assert_eq!(received[2], *"one");

  let extra = failure_of(&["one", "two"], |probe| {
    probe.expect_msg_all_of(&["one", "one"]);
  });
  assert_eq!(extra, r#"found unexpected ["two"]"#);
  let both = failure_of(&["three", "four", "three"], |probe| {
    probe.expect_msg_all_of(&["one", "one", "two"]);
  });
  assert_eq!(both, r#"not found ["one", "one", "two"] found unexpected ["three", "four", "three"]"#);
}

/// The texts are those of `TestKit.scala:297-317, 485-549, 599-605, 648-665`.
#[test]
fn a_failed_wait_says_what_it_waited_for() {
  let short = Duration::from_millis(20);
  let polling = failure_of(&[], |probe| probe.await_cond_every(|| false, short, short, "details"));
  assert!(polling.contains("expired: details"), "{polling}");

  let silent = failure_of(&[], |probe| probe.expect_msg_pf(short, "hint", |_| Some(())));
  assert!(silent.contains("during expectMsg: hint"), "{silent}");
  let undefined = failure_of(&["other"], |probe| probe.expect_msg_pf(short, "hint", |_| None::<()>));
  assert_eq!(undefined, "expected: hint but got unexpected message \"other\"");

  let fished = failure_of(&["other"], |probe| {
    probe.fish_for_message_hint(short, "hint", |_| None);
  });
  assert_eq!(fished, "fishForMessage(hint) found unexpected message \"other\"");
  let specific = failure_of(&["other"], |probe| {
    probe.fish_for_specific_message_hint(short, "hint", |_| None::<()>);
  });
  assert!(specific.contains("during fishForSpecificMessage, hint: hint"), "{specific}");

  let any_of = failure_of(&["three"], |probe| {
    probe.expect_msg_any_of(&["one", "two"]);
  });
  assert_eq!(any_of, "found unexpected \"three\"");
  let all_of = failure_of(&["one", "three"], |probe| {
    probe.expect_msg_all_of(&["one", "two"]);
  });
  assert_eq!(all_of, "not found [\"two\"] found unexpected [\"three\"]");
  let only_missing = failure_of(&["one", "one"], |probe| {
    probe.expect_msg_all_of(&["one", "two"]);
  });
  assert_eq!(only_missing, "not found [\"two\"] ");

  let unsent = failure_of(&[], |probe| probe.forward(&probe.ref_handle()));
  assert_eq!(unsent, "no message has been received yet");
}

#[test]
fn expect_terminated_rejects_the_terminated_of_another_actor() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let mut probe = TestProbe::new(&mut system);
  let expected = probe.child_actor_of(echo_actor_props());
  let stopped = probe.child_actor_of(echo_actor_props());
  probe.watch(&stopped);
  stopped.tell(PoisonPill, stopped.no_sender());

  let failure = catch_unwind(AssertUnwindSafe(|| probe.expect_terminated(&expected, Duration::from_secs(3))));

  let text = failure_text(failure.expect_err("the other actor stopped"));
  assert!(text.starts_with(&format!("expected: Terminated {expected} but got unexpected message")), "{text}");
}

/// `max` is dilated once by each method, and `interval` not at all.
#[test]
fn await_cond_every_dilates_only_its_time_limit() {
  let mut system = ActorSystem::new("TestProbeTest", Arc::new(ChannelBoundary::new()));
  let settings = TestKitSettings::with_time_factor(TestTimeFactor::new(3.0));
  let mut probe = TestProbe::with_settings(&mut system, settings);
  let limit = Duration::from_millis(50);

  let failure = catch_unwind(AssertUnwindSafe(|| probe.await_cond_every(|| false, limit, limit, "")));

  assert!(failure_text(failure.expect_err("the condition never holds")).starts_with("timeout 150ms expired"));
}
