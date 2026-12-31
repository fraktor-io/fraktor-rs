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

//! A panic that meets the unwind of another one ends the process. So every case runs in a child
//! process of this binary, whose end is part of the check. Pekko leaves the values to the garbage
//! collector, and a call that fails throws its own `AssertionError` (`TestProbeImpl.scala:86,265-330`,
//! `TestInboxImpl.scala:53-60`, `TestKit.scala:117-124,174-175,660,757,828-836`,
//! `ExplicitlyTriggeredScheduler.scala:51`).

use std::{
  env,
  process::Command,
  sync::{mpsc, Arc},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef as ClassicActorRef,
    fsm::{Fsm, FsmState, FsmView},
    ActorContext as ClassicActorContext,
  },
  message::Message,
};
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behaviors};
use fraktor_testkit::{
  event_filter::EventFilter,
  fraktorspec::FraktorSpec,
  manual_scheduler::ManualScheduler,
  test_fsm_ref::TestFsmRef,
  test_kit::{expected_messages::ClassOf, AutoPilot, AutoPilotControl, ReceiveWhile, TestProbe as ClassicTestProbe},
  test_kit_extension::TestTimeFactor,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, ReplyInbox, TestInbox},
  logging_test_kit::{LoggingEvent, LoggingTestKit},
  test_probe::TestProbe,
  FishingOutcome, TestKitSettings,
};

use super::{
  support::{failure_of, kit_with_an_adapter},
  value::{Notes, Value},
};

const IN_CHILD: &str = "FRAKTOR_TEST_KIT_QUEUE_DROP_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("test_kit_queue_drop::child_process_test::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A typed probe that has `count` messages in its queue.
fn waiting_probe(notes: &Notes, count: usize) -> (ActorTestKit, TestProbe<Value>) {
  let kit = ActorTestKit::new("TestKitQueueDrop");
  let probe = kit.create_test_probe::<Value>();
  (0..count).for_each(|id| probe.actor_ref().tell(notes.value(id)));
  kit.system().classic().downgrade().run_until_idle();
  (kit, probe)
}

/// A Classic probe that has `count` messages in its queue.
fn waiting_classic_probe(notes: &Notes, count: usize) -> (FraktorSpec, ClassicTestProbe) {
  let mut spec = FraktorSpec::new("TestKitQueueDrop");
  let probe = ClassicTestProbe::new(spec.system_mut());
  let target = probe.ref_handle();
  (0..count).for_each(|id| target.tell(notes.value(id), target.no_sender()));
  spec.system().downgrade().run_until_idle();
  (spec, probe)
}

#[test]
fn a_typed_probe_goes_before_its_system() {
  in_a_child_process("a_typed_probe_goes_before_its_system", || {
    let notes = Notes::default();
    let (mut kit, probe) = waiting_probe(&notes, 2);
    drop(probe);
    kit.shutdown_test_kit();
    drop(kit);
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_typed_probe_goes_after_its_system() {
  in_a_child_process("a_typed_probe_goes_after_its_system", || {
    let notes = Notes::default();
    let (mut kit, probe) = waiting_probe(&notes, 2);
    kit.shutdown_test_kit();
    drop(kit);
    assert!(notes.dropped().is_empty());
    drop(probe);
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_typed_probe_goes_after_its_actor() {
  in_a_child_process("a_typed_probe_goes_after_its_actor", || {
    let notes = Notes::default();
    let (kit, probe) = waiting_probe(&notes, 2);
    probe.stop();
    kit.system().classic().downgrade().run_until_idle();
    drop(probe);
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// One value is enough to end the process here, because the test unwinds already.
#[test]
fn a_test_fails_while_a_typed_probe_holds_messages() {
  in_a_child_process("a_test_fails_while_a_typed_probe_holds_messages", || {
    for count in [1, 2] {
      let notes = Notes::default();
      let failure = failure_of(|| {
        let (_kit, _probe) = waiting_probe(&notes, count);
        panic!("the test fails");
      });
      assert_eq!(failure, "the test fails");
      assert_eq!(notes.dropped().len(), count);
    }
  });
}

#[test]
fn a_typed_probe_receives_too_few_messages() {
  in_a_child_process("a_typed_probe_receives_too_few_messages", || {
    let notes = Notes::default();
    let (_kit, probe) = waiting_probe(&notes, 2);
    let failure = failure_of(|| drop(probe.receive_messages_within(3, Duration::ZERO)));
    assert_eq!(failure, "timeout (0ns) while expecting 3 messages (got 2)");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_typed_probe_fishes_in_vain() {
  in_a_child_process("a_typed_probe_fishes_in_vain", || {
    let notes = Notes::default();
    let (_kit, probe) = waiting_probe(&notes, 2);
    let failure = failure_of(|| drop(probe.fish_for_message(Duration::ZERO, "", |_| FishingOutcome::Continue)));
    assert!(failure.starts_with("timeout (0ns) during fishForMessage, seen messages [Value"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// The message in hand goes beside those that the probe has collected.
#[test]
fn a_fisher_refuses_a_message() {
  in_a_child_process("a_fisher_refuses_a_message", || {
    for panics in [false, true] {
      let notes = Notes::default();
      let (_kit, probe) = waiting_probe(&notes, 2);
      let last = notes.value(1);
      let failure = failure_of(|| {
        drop(probe.fish_for_message(Duration::ZERO, "", |message| {
          if *message != last {
            return FishingOutcome::Continue;
          }
          assert!(!panics, "no such message");
          FishingOutcome::Fail("no such message".to_owned())
        }));
      });
      last.disarm();
      assert_eq!(failure, if panics { "no such message" } else { "no such message, hint: " });
      assert_eq!(notes.dropped(), [0, 1]);
    }
  });
}

/// An inbox that holds two values and a message of another type, which `BehaviorTestKit::run_one`
/// would adapt, in the place `other` among them.
fn mixed_kit(notes: &Notes, other: usize) -> BehaviorTestKit<Value> {
  let (kit, adapter) = kit_with_an_adapter(notes);
  for place in 0..3 {
    match place {
      | place if place == other => adapter.tell(7),
      | place => kit.self_inbox().actor_ref().tell(notes.value(place)),
    }
  }
  kit
}

/// The values in front of the other message are collected, and those behind it are not.
#[test]
fn an_inbox_receives_a_message_of_another_type() {
  in_a_child_process("an_inbox_receives_a_message_of_another_type", || {
    for (other, values) in [(0, [1, 2]), (1, [0, 2]), (2, [0, 1])] {
      let notes = Notes::default();
      let kit = mixed_kit(&notes, other);
      let failure = failure_of(|| drop(kit.self_inbox().receive_all()));
      assert!(
        failure.ends_with("holds a message for a registered message adapter; run it with `BehaviorTestKit::run_one`")
      );
      assert_eq!(notes.dropped(), values);
    }
  });
}

/// The message of the other type is a value of the user, too.
#[test]
fn an_inbox_receives_messages_for_an_adapter() {
  in_a_child_process("an_inbox_receives_messages_for_an_adapter", || {
    let notes = Notes::default();
    let (sender, adapters) = mpsc::channel::<ActorRef<Value>>();
    let kit = BehaviorTestKit::<String>::new(Behaviors::setup(move |context| {
      sender.send(context.message_adapter(|value| format!("{value:?}"))).expect("the test waits for the adapter");
      Behaviors::empty()
    }));
    let adapter = adapters.recv().expect("the behavior has started");
    (0..2).for_each(|id| adapter.tell(notes.value(id)));
    let failure = failure_of(|| drop(kit.self_inbox().receive_all()));
    assert!(failure.contains("holds a message for a registered message adapter"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// The caller owns what `receive_all` returns.
#[test]
fn an_inbox_hands_its_messages_over() {
  in_a_child_process("an_inbox_hands_its_messages_over", || {
    let notes = Notes::default();
    let kit = BehaviorTestKit::<Value>::new(Behaviors::empty());
    (0..2).for_each(|id| kit.self_inbox().actor_ref().tell(notes.value(id)));
    let received: Vec<Value> = kit.self_inbox().receive_all();
    assert_eq!((received.len(), notes.dropped()), (2, vec![]));
    received.iter().for_each(Value::disarm);
  });
}

/// The kit also keeps the last message that it handed out.
#[test]
fn a_classic_probe_goes_before_its_system() {
  in_a_child_process("a_classic_probe_goes_before_its_system", || {
    let notes = Notes::default();
    let (mut spec, mut probe) = waiting_classic_probe(&notes, 3);
    drop(probe.receive_n(1, Duration::ZERO));
    assert!(notes.dropped().is_empty());
    drop(probe);
    spec.terminate();
    drop(spec);
    assert_eq!(notes.dropped(), [0, 1, 2]);
  });
}

#[test]
fn a_classic_probe_goes_after_its_system() {
  in_a_child_process("a_classic_probe_goes_after_its_system", || {
    let notes = Notes::default();
    let (mut spec, probe) = waiting_classic_probe(&notes, 2);
    spec.terminate();
    drop(spec);
    assert!(notes.dropped().is_empty());
    drop(probe);
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_test_fails_while_a_classic_probe_holds_messages() {
  in_a_child_process("a_test_fails_while_a_classic_probe_holds_messages", || {
    for received in [0, 1] {
      let notes = Notes::default();
      let failure = failure_of(|| {
        let (_spec, mut probe) = waiting_classic_probe(&notes, 1);
        drop(probe.receive_n(received, Duration::ZERO));
        panic!("the test fails");
      });
      assert_eq!(failure, "the test fails");
      assert_eq!(notes.dropped(), [0]);
    }
  });
}

#[test]
fn a_classic_probe_receives_too_few_messages() {
  in_a_child_process("a_classic_probe_receives_too_few_messages", || {
    let notes = Notes::default();
    let (_spec, mut probe) = waiting_classic_probe(&notes, 2);
    let failure = failure_of(|| drop(probe.receive_n(3, Duration::ZERO)));
    assert_eq!(failure, "timeout (0ns) while expecting 3 messages (got 2)");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// The kit keeps the last message until the next one, and lets it go by itself then.
#[test]
fn a_classic_probe_lets_the_last_message_go() {
  in_a_child_process("a_classic_probe_lets_the_last_message_go", || {
    let notes = Notes::default();
    let (_spec, mut probe) = waiting_classic_probe(&notes, 2);
    drop(probe.receive_n(1, Duration::ZERO));
    drop(probe.receive_n(1, Duration::ZERO));
    assert_eq!(notes.dropped(), [0]);
    assert!(probe.receive_one(Duration::ZERO).is_none());
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// The values that the function picks belong to the kit until the call returns.
#[test]
fn a_pick_fails() {
  in_a_child_process("a_pick_fails", || {
    let notes = Notes::default();
    let picked = notes.clone();
    let (_spec, mut probe) = waiting_classic_probe(&Notes::default(), 0);
    let target = probe.ref_handle();
    (0..3_usize).for_each(|id| target.tell(id, target.no_sender()));
    let failure = failure_of(|| {
      drop(probe.receive_while(ReceiveWhile::new().max(Duration::ZERO), |message| {
        let id = *message.downcast_ref::<usize>().expect("a number");
        assert!(id < 2, "the pick fails");
        Some(picked.value(id))
      }));
    });
    assert_eq!(failure, "the pick fails");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// The kit clones the values of the right type before it finds the message of another one.
#[test]
fn a_classic_kit_finds_a_message_of_another_class() {
  in_a_child_process("a_classic_kit_finds_a_message_of_another_class", || {
    let notes = Notes::default();
    let mut spec = FraktorSpec::new("TestKitQueueDrop");
    let target = spec.test_actor();
    (0..2).for_each(|id| target.tell(notes.value(id), target.no_sender()));
    target.tell(7_u32, target.no_sender());
    let failure = failure_of(|| drop(spec.expect_msg_all_class_of(&[ClassOf::of::<Value>(); 3])));
    assert!(failure.starts_with("found non-matching object(s)"), "{failure}");
    assert_eq!(notes.dropped(), [0, 0, 1, 1]);
  });
}

#[test]
fn a_classic_probe_finds_unexpected_messages() {
  in_a_child_process("a_classic_probe_finds_unexpected_messages", || {
    let notes = Notes::default();
    let (_spec, mut probe) = waiting_classic_probe(&notes, 2);
    let target = probe.ref_handle();
    target.tell("one", target.no_sender());
    let failure = failure_of(|| drop(probe.expect_msg_all_of(&["one", "two", "three"])));
    assert!(failure.starts_with("not found [\"two\", \"three\"] found unexpected"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// The probe holds the message, and the one that it expects, while it fails.
#[test]
fn a_typed_probe_receives_another_message() {
  in_a_child_process("a_typed_probe_receives_another_message", || {
    let notes = Notes::default();
    let (_kit, probe) = waiting_probe(&notes, 1);
    let failure = failure_of(|| drop(probe.expect_message(notes.value(1))));
    assert!(failure.starts_with("expected Value { id: 1"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1]);
    let failure = failure_of(|| drop(probe.expect_message_within(Duration::ZERO, notes.value(2))));
    assert!(failure.starts_with("timeout (0ns) during expectMessage while waiting for Value { id: 2"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1, 2]);
  });
}

#[test]
fn a_typed_probe_expects_no_message() {
  in_a_child_process("a_typed_probe_expects_no_message", || {
    let notes = Notes::default();
    let (_kit, probe) = waiting_probe(&notes, 1);
    let failure = failure_of(|| probe.expect_no_message_within(Duration::ZERO));
    assert!(failure.starts_with("Received unexpected message Value"), "{failure}");
    assert_eq!(notes.dropped(), [0]);
  });
}

/// The probe holds the result of the block while it checks how long the block took.
#[test]
fn a_block_takes_too_long_or_not_long_enough() {
  in_a_child_process("a_block_takes_too_long_or_not_long_enough", || {
    const LIMIT: Duration = Duration::from_millis(1);
    let notes = Notes::default();
    let (_kit, probe) = waiting_probe(&notes, 0);
    let block = |id: usize| {
      thread::sleep(TestTimeFactor::from_env().dilated(LIMIT * 2));
      notes.value(id)
    };
    let failure = failure_of(|| drop(probe.within_max(LIMIT, || block(0))));
    assert!(failure.starts_with("block took") && failure.contains("exceeding"), "{failure}");
    let min = TestTimeFactor::from_env().dilated(Duration::from_secs(9));
    let failure = failure_of(|| drop(probe.within(min, min, || block(1))));
    assert!(failure.contains("should at least have been"), "{failure}");
    let mut spec = FraktorSpec::new("TestKitQueueDrop");
    let failure = failure_of(|| drop(spec.within(LIMIT, |_| block(2))));
    assert!(failure.starts_with("block took") && failure.contains("exceeding"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1, 2]);
  });
}

/// The filters and the logging test kit hold the result of the block while they count the events.
#[test]
fn a_block_publishes_no_event() {
  in_a_child_process("a_block_publishes_no_event", || {
    let notes = Notes::default();
    let filter = EventFilter::error().with_occurrences(1);
    let mut spec = FraktorSpec::new("TestKitQueueDrop");
    let failure = failure_of(|| drop(spec.intercept(&filter, |_| notes.value(0))));
    assert!(failure.contains("expected 1 event(s) matching"), "{failure}");
    let kit = ActorTestKit::new("TestKitQueueDrop");
    let quick = TestKitSettings::new().with_filter_leeway(Duration::ZERO);
    let expected = LoggingTestKit::error("nothing");
    let failure = failure_of(|| drop(expected.expect_with_settings(kit.system(), quick, || notes.value(1))));
    assert!(failure.contains("waiting for 1 messages"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_typed_probe_is_sent_a_message_of_another_type() {
  in_a_child_process("a_typed_probe_is_sent_a_message_of_another_type", || {
    let notes = Notes::default();
    let kit = ActorTestKit::new("TestKitQueueDrop");
    let probe = kit.create_test_probe::<u32>();
    let wrong = probe.actor_ref().unsafe_upcast::<Value>();
    let failure = failure_of(|| wrong.tell(notes.value(0)));
    assert!(failure.starts_with("ProbeRef expecting u32"), "{failure}");
    assert_eq!(notes.dropped(), [0]);
  });
}

fn machine(context: &mut ClassicActorContext<'_>) -> Fsm<u32, Option<Value>> {
  let mut fsm = Fsm::new(context);
  fsm.start_with(1, None);
  fsm.when(1, |_context: &mut ClassicActorContext<'_>, _view: &FsmView<u32>, _event: &Message, _data| {
    Ok(Some(FsmState::stay()))
  });
  fsm
}

/// The call holds the data or the message when it finds that the machine has stopped.
#[test]
fn a_stopped_machine_is_given_values() {
  in_a_child_process("a_stopped_machine_is_given_values", || {
    let notes = Notes::default();
    let mut spec = FraktorSpec::new("TestKitQueueDrop");
    let fsm = TestFsmRef::new(spec.system_mut(), machine);
    spec.terminate();
    let failure = failure_of(|| fsm.set_state(None, Some(Some(notes.value(0))), None));
    assert_eq!(failure, "underlying actor is terminated");
    let failure = failure_of(|| fsm.start_single_timer("timer", Message::new(notes.value(1)), Duration::ZERO));
    assert_eq!(failure, "underlying actor is terminated");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn an_inbox_receives_another_message() {
  in_a_child_process("an_inbox_receives_another_message", || {
    let notes = Notes::default();
    let inbox = TestInbox::<Value>::new();
    inbox.actor_ref().tell(notes.value(0));
    let failure = failure_of(|| {
      inbox.expect_message(notes.value(1));
    });
    assert!(failure.starts_with("expected: Value { id: 1"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_classic_probe_expects_no_message() {
  in_a_child_process("a_classic_probe_expects_no_message", || {
    let notes = Notes::default();
    let (_spec, mut probe) = waiting_classic_probe(&notes, 1);
    let failure = failure_of(|| probe.expect_no_message(Duration::ZERO));
    assert!(failure.starts_with("assertion failed: received unexpected message"), "{failure}");
    assert_eq!(notes.dropped(), [0]);
  });
}

/// The scheduler owns the callback while it runs.
#[test]
fn a_callback_fails() {
  in_a_child_process("a_callback_fails", || {
    let notes = Notes::default();
    let scheduler = ManualScheduler::new();
    let value = notes.value(0);
    drop(scheduler.schedule(
      Duration::from_secs(1),
      Duration::from_secs(1),
      Arc::new(move || panic!("{} fails", value.name())),
    ));
    assert_eq!(failure_of(|| scheduler.time_passes(Duration::from_secs(1))), "value 0 fails");
    assert_eq!(notes.dropped(), [0]);
  });
}

/// A callback that has run goes, and the scheduler goes on with the next one.
#[test]
fn a_callback_goes() {
  in_a_child_process("a_callback_goes", || {
    let notes = Notes::default();
    let scheduler = waiting_scheduler(&notes, 2);
    scheduler.time_passes(Duration::from_secs(1));
    assert_eq!(notes.dropped(), [0, 1]);
    let value = notes.value(2);
    let task = scheduler.schedule_once(Duration::from_secs(1), Arc::new(move || value.look()));
    assert!(task.cancel());
    assert_eq!(notes.dropped(), [0, 1, 2]);
  });
}

#[test]
fn a_scheduler_refuses_a_callback() {
  in_a_child_process("a_scheduler_refuses_a_callback", || {
    let notes = Notes::default();
    let scheduler = ManualScheduler::new();
    scheduler.time_passes(Duration::from_secs(1));
    let value = notes.value(0);
    let failure = failure_of(|| drop(scheduler.schedule_once(Duration::MAX, Arc::new(move || value.look()))));
    assert_eq!(failure, "the first deadline of a registration must fit the time range");
    let value = notes.value(1);
    let failure = failure_of(|| {
      drop(scheduler.schedule(Duration::ZERO, Duration::ZERO, Arc::new(move || value.look())));
    });
    assert_eq!(failure, "a repeating schedule needs a non-zero interval");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

/// A kit whose behavior answers `run_ask` with the value 0.
fn asked_for_a_value(notes: &Notes) -> ReplyInbox<Value> {
  let notes = notes.clone();
  BehaviorTestKit::<ActorRef<Value>>::new(Behaviors::receive_message(move |reply_to: ActorRef<Value>| {
    reply_to.tell(notes.value(0));
    Behaviors::same()
  }))
  .run_ask(|reply_to| reply_to)
}

#[test]
fn a_reply_inbox_receives_another_reply() {
  in_a_child_process("a_reply_inbox_receives_another_reply", || {
    let notes = Notes::default();
    let failure = failure_of(|| asked_for_a_value(&notes).expect_reply(notes.value(1)));
    assert!(failure.starts_with("Expected Value { id: 1"), "{failure}");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_reply_inbox_expects_no_reply() {
  in_a_child_process("a_reply_inbox_expects_no_reply", || {
    let notes = Notes::default();
    let failure = failure_of(|| assert!(!asked_for_a_value(&notes).expect_no_reply().has_reply()));
    assert!(failure.starts_with("Expected no reply, but Value { id: 0"), "{failure}");
    assert_eq!(notes.dropped(), [0]);
  });
}

/// The first function goes when the second one takes its place.
#[test]
fn a_logging_test_kit_gets_another_function() {
  in_a_child_process("a_logging_test_kit_gets_another_function", || {
    let notes = Notes::default();
    let test = |value: Value| {
      move |_: &LoggingEvent| {
        value.look();
        true
      }
    };
    let kit = LoggingTestKit::custom(test(notes.value(0))).with_custom(test(notes.value(1)));
    assert_eq!(notes.dropped(), [0]);
    let failure = failure_of(move || {
      let _kit = kit;
      panic!("the test fails");
    });
    assert_eq!(failure, "the test fails");
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

struct Pilot(Value, AutoPilotControl);

impl AutoPilot for Pilot {
  fn run(&mut self, _sender: &ClassicActorRef, _message: Message) -> AutoPilotControl {
    self.0.look();
    self.1
  }
}

fn install(probe: &ClassicTestProbe, notes: &Notes, first: usize, answer: AutoPilotControl) {
  let kept = notes.value(first);
  probe.ignore_msg(move |_| {
    kept.look();
    false
  });
  probe.set_auto_pilot(Pilot(notes.value(first + 1), answer));
}

/// The test actor owns the filter and the pilot, and goes on when one of them goes.
#[test]
fn a_test_actor_lets_its_filter_and_its_pilot_go() {
  in_a_child_process("a_test_actor_lets_its_filter_and_its_pilot_go", || {
    let notes = Notes::default();
    let (mut spec, mut probe) = waiting_classic_probe(&notes, 0);
    install(&probe, &notes, 0, AutoPilotControl::KeepRunning);
    install(&probe, &notes, 2, AutoPilotControl::NoAutoPilot);
    let target = probe.ref_handle();
    target.tell("replaced", target.no_sender());
    probe.expect_msg("replaced");
    assert_eq!(notes.dropped(), [0, 1, 3], "the first two are replaced, and the last pilot has no more to do");
    install(&probe, &notes, 4, AutoPilotControl::KeepRunning);
    target.tell("goes on", target.no_sender());
    probe.expect_msg("goes on");
    spec.terminate();
    drop((probe, spec));
    assert_eq!(notes.dropped(), [0, 1, 2, 3, 4, 5]);
  });
}

fn waiting_scheduler(notes: &Notes, count: usize) -> ManualScheduler {
  let scheduler = ManualScheduler::new();
  for id in 0..count {
    let value = notes.value(id);
    scheduler.schedule_once(Duration::from_secs(1), Arc::new(move || value.look()));
  }
  scheduler
}

#[test]
fn a_manual_scheduler_goes() {
  in_a_child_process("a_manual_scheduler_goes", || {
    let notes = Notes::default();
    drop(waiting_scheduler(&notes, 2));
    assert_eq!(notes.dropped(), [0, 1]);
  });
}

#[test]
fn a_test_fails_while_a_manual_scheduler_waits() {
  in_a_child_process("a_test_fails_while_a_manual_scheduler_waits", || {
    for count in [1, 2] {
      let notes = Notes::default();
      let failure = failure_of(|| {
        let _scheduler = waiting_scheduler(&notes, count);
        panic!("the test fails");
      });
      assert_eq!(failure, "the test fails");
      assert_eq!(notes.dropped().len(), count);
    }
  });
}
