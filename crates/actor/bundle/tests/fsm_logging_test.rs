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

// The conditions under which a machine logs as a `LoggingFSM`
// (`FSM.scala:733`, `:963-1009`, #1658), beside the two `FSMActorSpec`
// cases in `fsm_actor_spec.rs`: only a `LoggingFSM` reads
// `pekko.actor.debug.fsm` (a plain `FSM`'s `debugEvent` is `false`),
// and `log.debug` publishes only while the log level admits it.

use core::time::Duration;
use std::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_kernel::kernel::actor::actor_system::configuration::DebugSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::fsm::FsmState;
use fraktor_actor_kernel::kernel::actor::fsm::FsmView;
use fraktor_actor_kernel::kernel::actor::fsm::StateTimeout;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_fsm_ref::TestFsmRef;
use fraktor_testkit::test_kit::{ReceiveWhile, TestProbe};

use core::fmt;
const TIMEOUT: Duration = Duration::from_secs(3);
const QUIET: Duration = Duration::from_millis(300);

fn spec(level: LogLevel, debug_fsm: bool) -> FraktorSpec {
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_log_level(level))
    .and(DebugSettings::defaults().with_fsm(debug_fsm));
  FraktorSpec::with_setup("fsmLogging", setup)
}

fn word(event: &Message) -> Option<&'static str> {
  event.downcast_ref::<&'static str>().copied()
}

/// A machine that moves from 1 to 2 on `go`, starting a repeating timer
/// on the way, and answers `done` once it has handled the event.
fn machine(context: &mut ActorContext<'_>, logging: bool) -> Fsm<i32, i32> {
  let mut fsm: Fsm<i32, i32> = Fsm::new(context);
  if logging {
    fsm.enable_logging_fsm();
  }
  fsm.with_state_display();
  fsm.with_data_display();
  fsm.start_with(1, 7);
  fsm.when(1, |_context: &mut ActorContext<'_>, view: &FsmView<i32>, event: &Message, _: &i32| {
    let Some(received) = word(event) else {
      return Ok(None);
    };
    match received {
      | "go" => {
        view.start_timer_with_fixed_delay("tick", Message::new("tick"), Duration::from_secs(60))?;
        Ok(Some(FsmState::goto(2).replying("done")))
      },
      | _ => Ok(None),
    }
  });
  fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| {
    Ok(Some(FsmState::stay().replying("done")))
  });
  fsm
}

/// Sends `go` and returns the debug lines the machine published.
fn lines_for_go(spec: &mut FraktorSpec, logging: bool) -> Vec<String> {
  let mut probe = TestProbe::new(spec.system_mut());
  assert!(spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let fsm = TestFsmRef::new(spec.system_mut(), move |context| machine(context, logging));
  let name = fsm.actor_ref().path().to_string();
  fsm.tell("go", spec.test_actor());
  spec.expect_msg(&"done");
  let received = probe.receive_while(ReceiveWhile::new().max(QUIET).idle(QUIET), |message| {
    message
      .downcast_ref::<Debug>()
      .map(|event| (event.log_source().to_string(), event.message().expect("the event carries a message").to_string()))
  });
  let lines: Vec<String> = received.into_iter().filter(|(source, _)| source == &name).map(|(_, line)| line).collect();
  lines
}

#[test]
fn a_logging_fsm_logs_its_events_transitions_and_repeating_timers() {
  let mut spec = spec(LogLevel::Debug, true);
  let lines = lines_for_go(&mut spec, true);
  assert_eq!(lines.len(), 3, "{lines:?}");
  assert!(lines[0].starts_with("processing Event(go,7) from Actor["), "{lines:?}");
  assert!(lines[0].ends_with(" in state 1"), "{lines:?}");
  assert_eq!(lines[1], "setting repeating timer 'tick'/1 minute: tick");
  assert_eq!(lines[2], "transition 1 -> 2");
  spec.terminate();
}

#[test]
fn a_plain_fsm_logs_nothing_with_debug_fsm_on() {
  let mut spec = spec(LogLevel::Debug, true);
  assert!(lines_for_go(&mut spec, false).is_empty());
  spec.terminate();
}

#[test]
fn a_logging_fsm_logs_nothing_with_debug_fsm_off() {
  let mut spec = spec(LogLevel::Debug, false);
  assert!(lines_for_go(&mut spec, true).is_empty());
  spec.terminate();
}

#[test]
fn a_logging_fsm_logs_nothing_above_the_debug_level() {
  let mut spec = spec(LogLevel::Info, true);
  assert!(lines_for_go(&mut spec, true).is_empty());
  spec.terminate();
}

#[test]
fn a_state_timeout_is_logged_with_its_source() {
  let mut spec = spec(LogLevel::Debug, true);
  let mut probe = TestProbe::new(spec.system_mut());
  assert!(spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let test_actor = spec.test_actor();
  let fsm = TestFsmRef::new(spec.system_mut(), move |context| {
    let test_actor = test_actor.clone();
    let mut fsm: Fsm<i32, i32> = Fsm::new(context);
    fsm.enable_logging_fsm();
    fsm.with_state_display();
    fsm.with_data_display();
    fsm.start_with(1, 0);
    fsm.when_with_state_timeout(
      1,
      Some(Duration::from_millis(50)),
      move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, event: &Message, _: &i32| {
        if event.downcast_ref::<StateTimeout>().is_none() {
          return Ok(None);
        }
        test_actor.tell("timed out", test_actor.clone());
        Ok(Some(FsmState::stay()))
      },
    );
    fsm.initialize(context).expect("the machine enters its first state");
    fsm
  });
  let name = fsm.actor_ref().path().to_string();
  spec.expect_msg_within(TIMEOUT, &"timed out");
  let line = probe.fish_for_specific_message(TIMEOUT, |message| {
    message
      .downcast_ref::<Debug>()
      .filter(|event| event.log_source() == name)
      .map(|event| event.message().expect("the event carries a message").to_string())
  });
  assert_eq!(line, "processing Event(StateTimeout,0) from state timeout in state 1");
  spec.terminate();
}

static CLONES: AtomicUsize = AtomicUsize::new(0);
static DISPLAYS: AtomicUsize = AtomicUsize::new(0);

/// Data that counts its copies and its prints.
#[derive(Debug)]
struct Counted;

impl Clone for Counted {
  fn clone(&self) -> Self {
    CLONES.fetch_add(1, Ordering::SeqCst);
    Counted
  }
}

impl fmt::Display for Counted {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    DISPLAYS.fetch_add(1, Ordering::SeqCst);
    formatter.write_str("counted")
  }
}

#[test]
fn a_log_of_depth_zero_copies_no_data_and_a_dropped_line_prints_nothing() {
  let mut spec = spec(LogLevel::Info, true);
  // A plain actor: a test handle copies the data for its snapshot.
  let fsm = spec.system_mut().actor_of(Props::with_context(|context| {
    let mut fsm: Fsm<i32, Counted> = Fsm::new(context);
    let _reader = fsm.with_log_depth(0);
    fsm.with_data_display();
    fsm.start_with(1, Counted);
    fsm.when(1, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &Counted| {
      Ok(Some(FsmState::stay().replying("done")))
    });
    fsm
  }));
  let (clones, displays) = (CLONES.load(Ordering::SeqCst), DISPLAYS.load(Ordering::SeqCst));
  fsm.tell("go", spec.test_actor());
  spec.expect_msg(&"done");
  assert_eq!(CLONES.load(Ordering::SeqCst), clones, "a log of depth zero copies nothing");
  assert_eq!(DISPLAYS.load(Ordering::SeqCst), displays, "a line the log level drops is not built");
  spec.terminate();
}

#[test]
fn setting_the_depth_back_to_zero_stops_the_earlier_log() {
  let mut spec = spec(LogLevel::Info, false);
  let fsm = spec.system_mut().actor_of(Props::with_context(|context| {
    let mut fsm: Fsm<i32, i32> = Fsm::new(context);
    let earlier = fsm.with_log_depth(3);
    let _none = fsm.with_log_depth(0);
    fsm.start_with(1, 0);
    fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| {
      Ok(Some(FsmState::stay().replying(earlier.get_log().len())))
    });
    fsm
  }));
  fsm.tell("go", spec.test_actor());
  let recorded: usize = spec.expect_msg_type();
  assert_eq!(recorded, 0, "the earlier log records nothing once the depth is set back to zero");
  spec.terminate();
}

// The original keeps `oldState` whatever the log level, and `log.debug`
// judges the level when the transition line is logged: a level raised to
// `DEBUG` while the event is handled publishes the transition line, not
// the processing line logged before it.
#[test]
fn the_transition_line_is_judged_at_the_level_when_it_is_logged() {
  let mut spec = spec(LogLevel::Info, true);
  let mut probe = TestProbe::new(spec.system_mut());
  assert!(spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<Debug>()));
  let stream = spec.system().event_stream();
  let fsm = TestFsmRef::new(spec.system_mut(), move |context| {
    let stream = stream.clone();
    let mut fsm: Fsm<i32, i32> = Fsm::new(context);
    fsm.enable_logging_fsm();
    fsm.with_state_display();
    fsm.start_with(1, 0);
    fsm.when(1, move |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| {
      stream.set_log_level(LogLevel::Debug);
      Ok(Some(FsmState::goto(2).replying("done")))
    });
    fsm.when(2, |_context: &mut ActorContext<'_>, _view: &FsmView<i32>, _event: &Message, _: &i32| Ok(None));
    fsm
  });
  let name = fsm.actor_ref().path().to_string();
  fsm.tell("go", spec.test_actor());
  spec.expect_msg(&"done");
  let lines: Vec<String> = probe
    .receive_while(ReceiveWhile::new().max(QUIET).idle(QUIET), |message| {
      message.downcast_ref::<Debug>().map(|event| {
        (event.log_source().to_string(), event.message().expect("the event carries a message").to_string())
      })
    })
    .into_iter()
    .filter(|(source, _)| source == &name)
    .map(|(_, line)| line)
    .collect();
  assert_eq!(lines, ["transition 1 -> 2"]);
  spec.terminate();
}
