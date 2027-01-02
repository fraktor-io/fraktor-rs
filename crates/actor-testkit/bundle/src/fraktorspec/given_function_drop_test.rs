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

//! A function that a test gives to the test kit, and whose own value panics as it is dropped (#4178).
//!
//! Pekko fails a call with its `AssertionError`, or with what the function throws, and leaves the
//! function to the garbage collector (`TestKit.scala:297-358,414-437,485-546,786-815`).

use std::any::Any;
use std::cell::Cell;
use std::env;
use std::mem::ManuallyDrop;
use std::panic::{self, AssertUnwindSafe};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::fsm::Fsm;
use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use serde::Deserialize;

use crate::event_filter::EventFilter;
use crate::fraktorspec::FraktorSpec;
use crate::metrics_kit::{MetricKey, MetricsKit, MetricsKitSettings};
use crate::test_actor_ref::TestActorRef;
use crate::test_fsm_ref::TestFsmRef;
use crate::test_kit::{AutoPilot, AutoPilotControl, ReceiveWhile, TestProbe};

const IN_CHILD: &str = "FRAKTOR_GIVEN_FUNCTION_DROP_CHILD";
const TIME_FACTOR: &str = "FRAKTOR_TEST_TIME_FACTOR";
pub(super) const DROP_PANIC: &str = "the drop of a value panics (expected)";
pub(super) const FUNCTION_PANIC: &str = "the function of the test panics (expected)";
/// No case takes so long, at any time factor.
const AMPLE: Duration = Duration::from_secs(9);
const NEVER: Duration = Duration::from_secs(86_400);

/// The call of the test kit that gets the function. The variants have the names of the model.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Call {
  Within,
  AwaitAssert,
  Eventually,
  AwaitCond,
  ExpectMsgPf,
  FishForMessage,
  FishForSpecificMessage,
  ReceiveWhile,
  Intercept,
}

/// How the call ends: by itself, with the panic of the function, or with what it waits for.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(super) enum Ending {
  GivesUp,
  Panics,
  Holds,
}

/// What the test kit does with the function when it is done with it. The two flaws stand around the real
/// kit, which only borrows the function then.
#[derive(Clone, Copy, Debug)]
pub(super) enum Flaw {
  None,
  /// It never drops the function.
  Leaks,
  /// It drops the function without a guard. A call that fails would end the process.
  Unguarded,
}

/// A value that a function of the test owns.
pub(super) struct Owned {
  drop_panics: bool,
  drops: Arc<AtomicUsize>,
}

impl Owned {
  pub(super) fn new(drop_panics: bool, drops: &Arc<AtomicUsize>) -> Self {
    Self { drop_panics, drops: Arc::clone(drops) }
  }

  /// Makes a closure own the value.
  fn look(&self) {
    assert!(Arc::strong_count(&self.drops) > 1, "the test counts the drops");
  }
}

impl Drop for Owned {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    assert!(!self.drop_panics, "{DROP_PANIC}");
  }
}

/// A sink that is no `EventSinkRegistry`, so nothing can be intercepted.
struct OtherSink;

impl EventSink for OtherSink {
  fn publish(&self, _event: &dyn LogEvent) {}

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A real spec and a real probe that get the functions.
pub(super) struct Kits {
  spec: FraktorSpec,
  probe: TestProbe,
}

impl Kits {
  pub(super) fn new() -> Self {
    let mut spec = FraktorSpec::new("GivenFunctionDrop");
    let probe = TestProbe::new(spec.system_mut());
    spec.system().set_event_sink(Arc::new(OtherSink));
    Self { spec, probe }
  }

  /// Gives a function that owns `owned` to `call`, which ends as `ending` tells. Returns the text of the
  /// panic that reaches the test.
  pub(super) fn end(&mut self, call: Call, ending: Ending, owned: Owned, flaw: Flaw) -> Result<(), String> {
    let receives = matches!(call, Call::FishForMessage | Call::FishForSpecificMessage | Call::ReceiveWhile);
    if receives && ending != Ending::GivesUp {
      let target = self.probe.ref_handle();
      target.tell(1_u32, target.no_sender());
    }
    text_of_panic(|| self.give(call, ending, owned, flaw))
  }

  fn give(&mut self, call: Call, ending: Ending, owned: Owned, flaw: Flaw) {
    let fails = ending == Ending::Panics || matches!(call, Call::AwaitAssert | Call::Eventually);
    let holds = move || {
      owned.look();
      assert!(ending == Ending::Holds || !fails, "{FUNCTION_PANIC}");
      ending == Ending::Holds
    };
    match flaw {
      | Flaw::None => self.make(call, holds),
      | Flaw::Leaks => {
        let holds = ManuallyDrop::new(holds);
        self.make(call, &*holds);
      },
      | Flaw::Unguarded => self.make(call, &holds),
    }
  }

  fn make(&mut self, call: Call, holds: impl Fn() -> bool) {
    let now = Duration::ZERO;
    match call {
      | Call::Within => {
        self.spec.within(AMPLE, |spec| spec.within_range(NEVER, NEVER, move |_| holds()));
      },
      | Call::AwaitAssert => assert!(self.spec.await_assert(now, now, holds)),
      | Call::Eventually => self.spec.eventually(now, now, move || assert!(holds())),
      | Call::AwaitCond => self.spec.await_cond(holds, now),
      | Call::ExpectMsgPf => {
        self.probe.expect_msg_pf(now, "", move |_| Some(holds()));
      },
      | Call::FishForMessage => {
        self.probe.fish_for_message(now, move |_| holds());
      },
      | Call::FishForSpecificMessage => {
        self.probe.fish_for_specific_message(now, move |_| holds().then_some(()));
      },
      | Call::ReceiveWhile => {
        let limits = ReceiveWhile::new().max(now).messages(1);
        assert_eq!(self.probe.receive_while(limits, move |_| holds().then_some(())), [()]);
      },
      | Call::Intercept => {
        self.spec.intercept(&EventFilter::warning(), move |_| holds());
      },
    }
  }

  /// Makes a call that succeeds only if the last one has left nothing behind.
  pub(super) fn go_on(&mut self) {
    self.spec.test_kit_mut().expect_no_message(Duration::ZERO);
    assert!(text_of_panic(|| self.spec.remaining()).is_err(), "a scope of `within` is left");
    self.probe.expect_no_message(Duration::ZERO);
  }
}

/// Runs `call` and returns the text of its panic.
pub(super) fn text_of_panic<T>(call: impl FnOnce() -> T) -> Result<(), String> {
  panic::catch_unwind(AssertUnwindSafe(call)).map(drop).map_err(|payload| match payload.downcast::<String>() {
    | Ok(text) => *text,
    | Err(payload) => (*payload.downcast::<&str>().expect("the text of a panic")).to_owned(),
  })
}

/// How the text of the failure of `call` starts.
pub(super) fn failure_of(call: Call) -> &'static str {
  match call {
    | Call::Within => "required min time 86400s not possible, only ",
    | Call::AwaitAssert | Call::Eventually => FUNCTION_PANIC,
    | Call::AwaitCond => "timeout 0ns expired: ",
    | Call::ExpectMsgPf => "timeout (0ns) during expectMsg: ",
    | Call::FishForMessage => "timeout (0ns) during fishForMessage, hint: ",
    | Call::FishForSpecificMessage => "timeout (0ns) during fishForSpecificMessage, hint: ",
    | Call::Intercept => "the spec uses an EventSinkRegistry",
    | Call::ReceiveWhile => "never: the call returns at its deadline",
  }
}

/// Runs `body` in a child process of this binary with the variables `vars`. Two panics at once would
/// end the process.
fn alone_with(name: &str, vars: &[(&str, &str)], body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let module = module_path!().split_once("::").expect("a module of the test crate").1;
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    // A backtrace for each panic would take most of the time.
    .env("RUST_BACKTRACE", "0")
    .envs(vars.iter().copied())
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

fn alone(name: &str, body: impl FnOnce()) {
  alone_with(name, &[], body);
}

/// The drop of the function panics as `call` ends, and the test still hears `text` alone.
fn keeps_its_text(name: &str, call: Call, ending: Ending, text: &str) {
  alone(name, || {
    let (drops, mut kits) = (Arc::default(), Kits::new());
    let heard = kits.end(call, ending, Owned::new(true, &drops), Flaw::None).expect_err("the call fails");
    assert!(heard.starts_with(text), "{heard}");
    assert_eq!(drops.load(Ordering::SeqCst), 1, "the function goes once");
    kits.go_on();
  });
}

fn gives_up(name: &str, call: Call) {
  keeps_its_text(name, call, Ending::GivesUp, failure_of(call));
}

fn passes_on(name: &str, call: Call) {
  keeps_its_text(name, call, Ending::Panics, FUNCTION_PANIC);
}

#[test]
fn a_block_needs_more_time_than_the_outer_one_has() {
  gives_up("a_block_needs_more_time_than_the_outer_one_has", Call::Within);
}

#[test]
fn an_assertion_of_await_assert_never_holds() {
  gives_up("an_assertion_of_await_assert_never_holds", Call::AwaitAssert);
}

#[test]
fn an_assertion_of_eventually_never_holds() {
  gives_up("an_assertion_of_eventually_never_holds", Call::Eventually);
}

#[test]
fn a_condition_never_holds() {
  gives_up("a_condition_never_holds", Call::AwaitCond);
}

#[test]
fn a_condition_panics() {
  passes_on("a_condition_panics", Call::AwaitCond);
}

#[test]
fn no_message_comes_for_expect_msg_pf() {
  gives_up("no_message_comes_for_expect_msg_pf", Call::ExpectMsgPf);
}

#[test]
fn no_message_comes_for_fish_for_message() {
  gives_up("no_message_comes_for_fish_for_message", Call::FishForMessage);
}

#[test]
fn a_fisher_panics() {
  passes_on("a_fisher_panics", Call::FishForMessage);
}

#[test]
fn a_fisher_refuses_a_message() {
  alone("a_fisher_refuses_a_message", || {
    let (drops, mut kits) = (Arc::default(), Kits::new());
    let owned = Owned::new(true, &drops);
    let target = kits.probe.ref_handle();
    target.tell(1_u32, target.no_sender());
    let refuse = move |_: &Message| {
      owned.look();
      None
    };
    let heard = text_of_panic(|| kits.probe.fish_for_message_hint(AMPLE, "hint", refuse));
    let heard = heard.expect_err("the fisher is not defined at the message");
    assert!(heard.starts_with("fishForMessage(hint) found unexpected message "), "{heard}");
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  });
}

#[test]
fn no_message_comes_for_fish_for_specific_message() {
  gives_up("no_message_comes_for_fish_for_specific_message", Call::FishForSpecificMessage);
}

#[test]
fn a_specific_fisher_panics() {
  passes_on("a_specific_fisher_panics", Call::FishForSpecificMessage);
}

#[test]
fn a_receiver_panics() {
  passes_on("a_receiver_panics", Call::ReceiveWhile);
}

#[test]
fn a_spec_cannot_intercept() {
  gives_up("a_spec_cannot_intercept", Call::Intercept);
}

#[test]
fn a_system_without_a_registry_cannot_intercept() {
  alone("a_system_without_a_registry_cannot_intercept", || {
    let (drops, mut system) = (Arc::default(), ActorSystem::new("GivenFunctionDrop", Arc::new(ChannelBoundary::new())));
    let owned = Owned::new(true, &drops);
    let heard = text_of_panic(|| EventFilter::warning().intercept_any(&mut system, move || owned.look()));
    assert_eq!(heard, Err("the actor system has no event sink to intercept".to_owned()));
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  });
}

/// An actor that no test lets run.
struct Failing;

impl Actor for Failing {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    panic!("{FUNCTION_PANIC}")
  }
}

/// The end of the wait lies behind the last instant of the clock, which fails before the function runs.
#[test]
fn a_limit_is_too_far_away() {
  alone("a_limit_is_too_far_away", || {
    let (drops, mut kits, never) = (Arc::default(), Kits::new(), Duration::MAX);
    let holds = || {
      let owned = Owned::new(true, &drops);
      move || {
        owned.look();
        true
      }
    };
    let (block, assertion, attempt) = (holds(), holds(), holds());
    let (fisher, specific, receiver) = (holds(), holds(), holds());
    let heard = [
      text_of_panic(|| kits.spec.within(never, move |_| block())),
      text_of_panic(|| kits.spec.await_assert(never, never, assertion)),
      text_of_panic(|| kits.spec.eventually(never, never, move || assert!(attempt()))),
      text_of_panic(|| kits.spec.await_cond(holds(), never)),
      text_of_panic(|| kits.probe.fish_for_message(never, move |_| fisher())),
      text_of_panic(|| kits.probe.fish_for_specific_message(never, move |_| Some(specific()))),
      text_of_panic(|| kits.probe.receive_while(ReceiveWhile::new().max(never), move |_| Some(receiver()))),
    ];
    for heard in &heard {
      assert_eq!(*heard, Err("overflow when adding duration to instant".to_owned()));
    }
    assert_eq!(drops.load(Ordering::SeqCst), heard.len());
  });
}

/// The payload of a failed attempt is a value of the test as well, and nobody hears of it.
#[test]
fn an_assertion_holds_after_a_failure_whose_drop_panics() {
  alone("an_assertion_holds_after_a_failure_whose_drop_panics", || {
    let (drops, mut kits, attempts) = (Arc::default(), Kits::new(), Cell::new(0));
    let second_holds = || {
      let (owned, payload) = (Owned::new(true, &drops), Cell::new(Some(Owned::new(true, &drops))));
      let attempts = &attempts;
      move || {
        owned.look();
        attempts.set(attempts.get() + 1);
        if let Some(payload) = payload.take() {
          panic::panic_any(payload);
        }
      }
    };
    kits.spec.await_assert(AMPLE, Duration::ZERO, second_holds());
    assert_eq!((attempts.get(), drops.load(Ordering::SeqCst)), (2, 2));
    kits.spec.eventually(AMPLE, Duration::ZERO, second_holds());
    assert_eq!((attempts.get(), drops.load(Ordering::SeqCst)), (4, 4));
  });
}

/// The function goes before the test gets the result.
#[test]
fn a_call_returns_when_the_drop_of_its_function_panics() {
  alone("a_call_returns_when_the_drop_of_its_function_panics", || {
    let (drops, mut kits) = (Arc::default(), Kits::new());
    let calls = [
      Call::AwaitAssert,
      Call::Eventually,
      Call::AwaitCond,
      Call::FishForMessage,
      Call::FishForSpecificMessage,
      Call::ReceiveWhile,
    ];
    let heard = calls.map(|call| kits.end(call, Ending::Holds, Owned::new(true, &drops), Flaw::None));
    assert_eq!(heard, [const { Ok(()) }; 6]);
    assert_eq!(drops.load(Ordering::SeqCst), calls.len());
  });
}

/// A pilot that is never asked.
struct Pilot(Owned);

impl AutoPilot for Pilot {
  fn run(&mut self, _sender: &ActorRef, _message: Message) -> AutoPilotControl {
    self.0.look();
    AutoPilotControl::KeepRunning
  }
}

/// The filter and the pilot are on their way to a test actor that is gone with its system.
#[test]
fn a_probe_outlives_its_system() {
  alone("a_probe_outlives_its_system", || {
    let (drops, kits) = (Arc::default(), Kits::new());
    let probe = kits.probe;
    drop(kits.spec);
    let (filter, pilot) = (Owned::new(true, &drops), Pilot(Owned::new(true, &drops)));
    let heard = [
      text_of_panic(|| {
        probe.ignore_msg(move |_| {
          filter.look();
          false
        });
      }),
      text_of_panic(|| probe.set_auto_pilot(pilot)),
    ];
    assert_eq!(heard, [(); 2].map(|()| Err("the actor system GivenFunctionDrop is gone".to_owned())));
    assert_eq!(drops.load(Ordering::SeqCst), 2);
  });
}

/// Pekko looks the supervisor and the dispatcher up before it takes the recipe
/// (`TestActorRef.scala:30-78`).
#[test]
fn a_test_actor_is_created_in_a_system_that_is_gone() {
  alone("a_test_actor_is_created_in_a_system_that_is_gone", || {
    let (drops, kits) = (Arc::default(), Kits::new());
    let (system, supervisor) = (kits.spec.system().downgrade(), kits.spec.test_actor());
    drop(kits);
    let recipe = || {
      let owned = Owned::new(true, &drops);
      Props::new(move || {
        owned.look();
        Failing
      })
    };
    let (first, second) = (recipe(), recipe());
    let heard = [
      text_of_panic(|| TestActorRef::from_props(system.clone(), first)),
      text_of_panic(|| TestActorRef::from_props_with_supervisor(system.clone(), second, &supervisor)),
    ];
    assert_eq!(heard, [(); 2].map(|()| Err("the actor system GivenFunctionDrop is gone".to_owned())));
    assert_eq!(drops.load(Ordering::SeqCst), 2);
  });
}

/// The time factor of the environment is read before the machine gets its factory.
#[test]
fn a_machine_has_no_time_factor() {
  alone_with("a_machine_has_no_time_factor", &[(TIME_FACTOR, "none")], || {
    let (drops, mut system) = (Arc::default(), ActorSystem::new("GivenFunctionDrop", Arc::new(ChannelBoundary::new())));
    let owned = Owned::new(true, &drops);
    let factory = move |context: &mut ActorContext<'_>| {
      owned.look();
      Fsm::<i32, ()>::new(context)
    };
    let heard = text_of_panic(|| TestFsmRef::new(&mut system, factory)).expect_err("there is no time factor");
    assert!(heard.starts_with("FRAKTOR_TEST_TIME_FACTOR must be a finite positive number"), "{heard}");
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  });
}

/// The key holds a gauge, so the block does not run.
#[test]
fn a_timer_is_refused() {
  alone("a_timer_is_refused", || {
    let (drops, kit, key) =
      (Arc::default(), MetricsKit::new(MetricsKitSettings::default()), MetricKey::from_string("gauge"));
    kit.average_gauge(&key).expect("a new gauge");
    let owned = Owned::new(true, &drops);
    let refused = kit.timed_with_known_ops(&key, 1, move || owned.look());
    assert!(refused.is_err());
    assert_eq!(drops.load(Ordering::SeqCst), 1);
  });
}
