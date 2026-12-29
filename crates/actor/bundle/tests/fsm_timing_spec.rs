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

// Ported from Pekko (Apache Pekko, actor-tests):
//   actor-tests/src/test/scala/org/apache/pekko/actor/FSMTimingSpec.scala
//   (Pekko v2.0.0)
// Original test names are kept as comments next to the ported cases.
//
// Design: docs/design/issue-198-fsm-timing-actor-ref.md. All ten cases are
// ported here.
//
// The state functions of cases 7 and 8 wait until the message of a timer they
// have just started is in the mailbox (`:240`, `:267`). So these two run on
// threads, as the original does, while the test drives the system of the other
// cases by itself. The original looks into the mailbox with
// `ActorCell.mailbox.hasMessages`. The port gives the machine a queue of its own
// (`OpenMailbox`), as an application may, and looks into that. Case 8 also
// suspends the machine and resumes it (`:168-176`, `:265`, `:120`). The port lets
// the parent of the machine fail, which suspends the machine with the same
// system message, and the parent's supervisor answers `Resume` when the test
// says so (`Suspension`).
//
// The original shares one `StateMachine` (and, for case 3, one
// `StoppingActor`) across the ten cases of the suite. Rust runs tests in
// parallel, so every case starts its own `FraktorSpec` and its own machine
// (design section 1.2). `start_fsm` plays the original's `beforeEach`
// (`FSMTimingSpec.scala:26-31`): subscribe, wait for the `CurrentState`, and
// ignore the transition out of the starting state.
//
// No machine calls `initialize()`, as neither `StateMachine` (`:198-290`) nor
// `StoppingActor` (`:292-300`) does (design section 3.1(a)). `initialState` is
// `goto(Initial)` in the original; `startWith(Initial, 0)` arms no timer for
// `Initial`, and the first state timer is armed by the `make_transition` of the
// first handled event.
//
// The delays of `StateMachine` are the original's, scaled by
// `TestKitSettings::dilated`; `StoppingActor`'s 200 milliseconds are not
// scaled, as in the original. `expectNoMessage(remainingOrDefault)` inside a
// `within` is `spec.test_kit_mut().expect_no_message(spec.remaining())`, and
// the argument-less `expectNoMessage()` waits the dilated
// `expect-no-message-default` (100 milliseconds), as the original does
// (design section 1.2).
//
// The original keeps the timer a state function arms in a field of
// `StateMachine` and starts it on the first event of the state (`:205-227`,
// `:243`). The port arms the named timer from the state function that handles
// the event naming the state, which is the same event and the same turn, and
// lets `make_transition` arm the state timer afterwards.
//
// The original builds `StateMachine` with the `tester` (`:198`) that its state
// functions tell when a named timer's message reaches them. The port passes it
// to `state_machine`, and each of those state functions tells it before it
// builds its answer, so the report precedes the transition notice
// (docs/design/issue-369-fsm-timer-sender.md, section 4).

use core::{fmt, time::Duration};
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::Instant;

use fraktor_actor::adaptor::std_dispatcher_prerequisites;
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::WeakActorSystem;
use fraktor_actor_kernel::kernel::actor::{
  dead_letter::DeadLetter,
  dispatch_settings::{DispatchSettings, MailboxKind, MailboxSemantics},
  fsm::{CurrentState, Fsm, FsmState, FsmTimeout, StateTimeout, SubscribeTransitionCallBack, Transition},
  setup::ActorSystemSetup,
  supervision::{ActorError, Directive, SupervisorStrategy},
  Actor, ActorContext, Props,
};
use fraktor_actor_kernel::kernel::dispatch::message_queue::{MessageQueue, MessageQueueFactory, UnboundedQueue};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::sync::LockFactory;
use fraktor_testkit::{
  event_filter::EventFilter,
  fraktorspec::FraktorSpec,
  test_kit::{ReceiveWhile, TestProbe},
  test_kit_extension::TestKitSettings,
};

use crate::support::Signal;

const SPEC_SYSTEM_NAME: &str = "FSMTimingSpec";
const OPEN_MAILBOX: &str = "open-mailbox";

// Original: `sealed trait State` with the states `StateMachine` uses.
#[derive(Clone, Debug, PartialEq, Eq)]
enum State {
  Initial,
  TestStateTimeout,
  TestSingleTimer,
  TestSingleTimerResubmit,
  TestRepeatedTimer,
  TestUnhandled,
  TestCancelTimer,
  TestCancelStateTimerInNamedTimerMessage,
  TestCancelStateTimerInNamedTimerMessage2,
}

// The original's states extend `FSM.State`, whose `toString` prints the name.
// The port carries the state name apart from the next state, and the warning
// text is compared to the character, so the display prints the name unquoted
// (design section 3.2(a)).
impl fmt::Display for State {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Initial => formatter.write_str("Initial"),
      | Self::TestStateTimeout => formatter.write_str("TestStateTimeout"),
      | Self::TestSingleTimer => formatter.write_str("TestSingleTimer"),
      | Self::TestSingleTimerResubmit => formatter.write_str("TestSingleTimerResubmit"),
      | Self::TestRepeatedTimer => formatter.write_str("TestRepeatedTimer"),
      | Self::TestUnhandled => formatter.write_str("TestUnhandled"),
      | Self::TestCancelTimer => formatter.write_str("TestCancelTimer"),
      | Self::TestCancelStateTimerInNamedTimerMessage => formatter.write_str("TestCancelStateTimerInNamedTimerMessage"),
      | Self::TestCancelStateTimerInNamedTimerMessage2 => {
        formatter.write_str("TestCancelStateTimerInNamedTimerMessage2")
      },
    }
  }
}

// Original: `case object Tick`.
#[derive(Clone, Copy, Debug)]
struct Tick;

// Original `Tick.toString` is `Tick`; the warning is matched to the character.
impl fmt::Display for Tick {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("Tick")
  }
}

// Original: `case object Tock`.
#[derive(Clone, Copy, Debug)]
struct Tock;

// Original: `case class Unhandled(msg: AnyRef)`, whose `toString` is
// `Unhandled(test)`, without quotes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Unhandled(&'static str);

impl fmt::Display for Unhandled {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Unhandled({})", self.0)
  }
}

// Original: `case object SetHandler`.
#[derive(Clone, Copy, Debug)]
struct SetHandler;

// Original: `case object Cancel`.
#[derive(Clone, Copy, Debug)]
struct Cancel;

fn millis(value: u64) -> Duration {
  Duration::from_millis(value)
}

fn dilated(settings: TestKitSettings, duration: Duration) -> Duration {
  settings.dilated(duration)
}

// The original's argument-less `expectNoMessage()` waits
// `ExpectNoMessageDefaultTimeout.dilated` (`TestKit.scala:733-734`), not the
// rest of the scope.
fn expect_no_message_by_default(spec: &mut FraktorSpec) {
  let settings = spec.test_kit_settings();
  let max = settings.dilated(settings.expect_no_message_default_timeout());
  spec.test_kit_mut().expect_no_message(max);
}

fn sender(spec: &FraktorSpec) -> ActorRef {
  spec.system().dead_letters()
}

// Original: `class StateMachine(tester: ActorRef) extends FSM[State, Int]`
// (`FSMTimingSpec.scala:198-290`).
fn state_machine(context: &mut ActorContext<'_>, settings: TestKitSettings, tester: ActorRef) -> Fsm<State, i32> {
  let state_timeout = dilated(settings, millis(800));
  let single_timer = dilated(settings, millis(500));
  let resubmit_tick = dilated(settings, millis(500));
  let resubmit_tock = dilated(settings, millis(500));
  let repeated_timer = dilated(settings, millis(100));

  let mut machine = Fsm::new(context);
  machine.with_state_display();
  machine.start_with(State::Initial, 0);
  // `:198-210`
  machine.when_with_state_timeout(State::Initial, None, move |_context, _view, message, data| {
    if message == "TestStateTimeout" {
      Ok(Some(FsmState::goto(State::TestStateTimeout).using(*data)))
    } else if message == "TestSingleTimer" {
      Ok(Some(FsmState::goto(State::TestSingleTimer).using(*data)))
    } else if message == "TestSingleTimerResubmit" {
      Ok(Some(FsmState::goto(State::TestSingleTimerResubmit).using(*data)))
    } else if message == "TestRepeatedTimer" {
      // `:209-211`: the remaining count starts at 4, so the fifth `Tick`
      // finds it at zero.
      Ok(Some(FsmState::goto(State::TestRepeatedTimer).using(4)))
    } else if message == "TestUnhandled" {
      Ok(Some(FsmState::goto(State::TestUnhandled).using(*data)))
    } else if message == "TestCancelTimer" {
      Ok(Some(FsmState::goto(State::TestCancelTimer).using(*data)))
    } else if message == "TestCancelStateTimerInNamedTimerMessage" {
      Ok(Some(FsmState::goto(State::TestCancelStateTimerInNamedTimerMessage).using(*data)))
    } else {
      Ok(Some(FsmState::stay()))
    }
  });
  // `:212-219`
  machine.when_with_state_timeout(
    State::TestStateTimeout,
    Some(state_timeout),
    move |_context, _view, message, data| {
      if message.is::<Cancel>() {
        Ok(Some(FsmState::goto(State::Initial).using(*data).replying(Cancel)))
      } else if message.is::<StateTimeout>() {
        Ok(Some(FsmState::goto(State::Initial).using(*data)))
      } else {
        Ok(Some(FsmState::stay()))
      }
    },
  );
  // `:220-224`
  let single_tester = tester.clone();
  machine.when(State::TestSingleTimer, move |context, view, message, data| {
    if message == "TestSingleTimer" {
      view.start_single_timer("tester", Message::new(Tick), single_timer)?;
      Ok(Some(FsmState::stay().using(*data)))
    } else if message.is::<Tick>() {
      context.tell(&single_tester, Tick);
      Ok(Some(FsmState::goto(State::Initial).using(*data)))
    } else {
      Ok(None)
    }
  });
  // `:225-235`
  let resubmit_tester = tester.clone();
  machine.when(State::TestSingleTimerResubmit, move |context, view, message, data| {
    if message == "TestSingleTimerResubmit" {
      view.start_single_timer("blah", Message::new(Tick), resubmit_tick)?;
      Ok(Some(FsmState::stay().using(*data)))
    } else if message.is::<Tick>() {
      // The fired `Tick` has the dead letters as its sender, so the machine
      // tells the tester, and starts the same name again for `Tock`.
      context.tell(&resubmit_tester, Tick);
      view.start_single_timer("blah", Message::new(Tock), resubmit_tock)?;
      Ok(Some(FsmState::stay().using(*data)))
    } else if message.is::<Tock>() {
      context.tell(&resubmit_tester, Tock);
      Ok(Some(FsmState::goto(State::Initial).using(*data)))
    } else {
      Ok(None)
    }
  });
  // `:252-260`
  let repeated_tester = tester.clone();
  machine.when(State::TestRepeatedTimer, move |context, view, message, data| {
    if message == "TestRepeatedTimer" {
      view.start_timer_with_fixed_delay("tester", Message::new(Tick), repeated_timer)?;
      Ok(Some(FsmState::stay().using(*data)))
    } else if message.is::<Tick>() {
      context.tell(&repeated_tester, Tick);
      if *data == 0 {
        view.cancel_timer("tester");
        Ok(Some(FsmState::goto(State::Initial).using(*data)))
      } else {
        Ok(Some(FsmState::stay().using(*data - 1)))
      }
    } else {
      Ok(None)
    }
  });
  // `:278-289`: the unhandled state. `Tick` before `SetHandler` is
  // unhandled; `SetHandler` arms a custom `whenUnhandled` that reports `Tick`
  // to the tester and answers it with `stay()`, so the next `Tick` is handled
  // and `Unhandled("test")` is not; `Cancel` leaves the state and clears the
  // custom handler.
  machine.when(State::TestUnhandled, move |_context, _view, message, data| {
    if message.is::<SetHandler>() {
      let tester = tester.clone();
      let next = FsmState::stay().with_unhandled(move |context, _, message, data| {
        Ok(message.is::<Tick>().then(|| {
          context.tell(&tester, Unhandled("Tick"));
          FsmState::stay().using(*data)
        }))
      });
      Ok(Some(next.using(*data)))
    } else if message.is::<Cancel>() {
      Ok(Some(FsmState::goto(State::Initial).clear_unhandled().using(*data)))
    } else {
      Ok(None)
    }
  });
  machine
}

/// The mailbox of a machine whose state functions look into it.
#[derive(Default)]
struct OpenMailbox(OnceLock<Arc<dyn MessageQueue>>);

impl OpenMailbox {
  fn number_of_messages(&self) -> usize {
    self.0.get().map_or(0, |queue| queue.number_of_messages())
  }

  // `TestKit.awaitCond(mailbox.hasMessages, 1.second.dilated)` (`:240`, `:267`).
  fn await_message(&self, settings: TestKitSettings) {
    let started = Instant::now();
    while self.number_of_messages() == 0 {
      assert!(started.elapsed() < dilated(settings, millis(1000)), "no message comes while the state function runs");
      thread::sleep(dilated(settings, millis(1)));
    }
  }
}

impl MessageQueueFactory for OpenMailbox {
  fn create_queue(
    &self,
    _owner: Option<&ActorRef>,
    _system: Option<&WeakActorSystem>,
    locks: &dyn LockFactory,
  ) -> Arc<dyn MessageQueue> {
    Arc::clone(self.0.get_or_init(|| Arc::new(UnboundedQueue::new(locks))))
  }
}

/// Suspends a machine and resumes it by the failure of its parent, which suspends
/// its children (`FaultHandling.scala:215-233`) and resumes them with itself
/// (`:136-152`).
#[derive(Default)]
struct Suspension {
  suspended: Signal,
  resumed: Signal,
}

impl Suspension {
  // Called in a state function of the machine. The machine is suspended after
  // the message it handles.
  fn suspend(&self, context: &mut ActorContext<'_>) {
    let parent = context.parent();
    context.tell(&parent, "suspend");
    assert!(self.suspended.comes(), "the supervisor does not hear of the failure");
  }

  fn decide(&self) -> Directive {
    self.suspended.give();
    self.resumed.comes();
    Directive::Resume
  }
}

/// Starts each child it is sent the props of, and fails on any other message.
struct Supervisor(SupervisorStrategy);

impl Actor for Supervisor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(props) = message.downcast_ref::<Props>() else {
      return Err(ActorError::message("suspends its children"));
    };
    let child = context.actor_of_anonymous(props.clone());
    context.sender().tell(child, context.self_ref());
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    self.0.clone()
  }
}

/// Starts the `StateMachine` with the states of cases 7 and 8 (`:237-277`), whose
/// state functions wait for the message of a timer.
fn waiting_machine_props(spec: &FraktorSpec, mailbox: &Arc<OpenMailbox>, suspension: &Arc<Suspension>) -> Props {
  let (settings, tester) = (spec.test_kit_settings(), spec.test_actor());
  let (mailbox, suspension) = (Arc::clone(mailbox), Arc::clone(suspension));
  let recipe = move |context: &mut ActorContext<'_>| {
    let mut machine = state_machine(context, settings, tester.clone());
    add_test_cancel_timer(&mut machine, settings, tester.clone(), Arc::clone(&mailbox));
    add_test_cancel_state_timer(&mut machine, settings, Arc::clone(&mailbox), Arc::clone(&suspension));
    machine
  };
  Props::with_context(recipe).with_mailbox(OPEN_MAILBOX)
}

// `:237-251`
fn add_test_cancel_timer(
  machine: &mut Fsm<State, i32>,
  settings: TestKitSettings,
  tester: ActorRef,
  mailbox: Arc<OpenMailbox>,
) {
  machine.when(State::TestCancelTimer, move |context, view, message, data| {
    if message.is::<Tick>() {
      view.start_single_timer("hallo", Message::new(Tock), dilated(settings, millis(1)))?;
      mailbox.await_message(settings);
      view.cancel_timer("hallo");
      let sender = context.sender();
      context.tell(&sender, Tick);
      view.start_single_timer("hallo", Message::new(Tock), dilated(settings, millis(500)))?;
      Ok(Some(FsmState::stay().using(*data)))
    } else if message.is::<Tock>() {
      context.tell(&tester, Tock);
      Ok(Some(FsmState::stay().using(*data)))
    } else if message.is::<Cancel>() {
      view.cancel_timer("hallo");
      Ok(Some(FsmState::goto(State::Initial).using(*data)))
    } else {
      Ok(None)
    }
  });
}

// `:262-277`
fn add_test_cancel_state_timer(
  machine: &mut Fsm<State, i32>,
  settings: TestKitSettings,
  mailbox: Arc<OpenMailbox>,
  suspension: Arc<Suspension>,
) {
  let short = dilated(settings, millis(1));
  machine.when(State::TestCancelStateTimerInNamedTimerMessage, move |context, view, message, data| {
    if message.is::<Tick>() {
      suspension.suspend(context);
      view.start_single_timer("named", Message::new(Tock), short)?;
      mailbox.await_message(settings);
      Ok(Some(FsmState::stay().for_max(FsmTimeout::After(short)).using(*data).replying(Tick)))
    } else if message.is::<Tock>() {
      Ok(Some(FsmState::goto(State::TestCancelStateTimerInNamedTimerMessage2).using(*data)))
    } else {
      Ok(None)
    }
  });
  machine.when(State::TestCancelStateTimerInNamedTimerMessage2, |_context, _view, message, data| {
    if message.is::<StateTimeout>() {
      Ok(Some(FsmState::goto(State::Initial).using(*data)))
    } else if message.is::<Cancel>() {
      Ok(Some(FsmState::goto(State::Initial).using(*data).replying(Cancel)))
    } else {
      Ok(None)
    }
  });
}

/// A spec whose actors run on threads. `mailbox` belongs to the one actor that
/// asks for it.
fn threaded_spec(mailbox: &Arc<OpenMailbox>) -> FraktorSpec {
  let mut settings = DispatchSettings::new();
  let factory = Arc::clone(mailbox);
  settings.set_mailbox_kind(OPEN_MAILBOX, MailboxKind::Custom(factory, MailboxSemantics::Unbounded));
  let pool = Arc::new(ForkJoinExecutorFactory::new(NonZeroUsize::new(4).expect("four threads")));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  FraktorSpec::with_setup(SPEC_SYSTEM_NAME, setup.with_setup(settings))
}

fn child_of(spec: &mut FraktorSpec, parent: &ActorRef, props: Props) -> ActorRef {
  parent.tell(props, spec.test_actor());
  spec.expect_msg_type()
}

// Original: `class StoppingActor extends FSM[State, Int]` (`FSMTimingSpec.scala:292-300`).
// It has one state, `Initial`, with a 200 millisecond timeout (undilated, as in
// the original), and never calls `initialize()`: the first event arms the
// state timer and the stop takes it away before it fires.
fn stopping_actor(context: &mut ActorContext<'_>) -> Fsm<State, i32> {
  let timeout = millis(200);
  let mut machine = Fsm::new(context);
  machine.with_state_display();
  machine.start_with(State::Initial, 0);
  machine.when_with_state_timeout(State::Initial, Some(timeout), move |context, _view, _message, data| {
    context.stop(&context.self_ref());
    Ok(Some(FsmState::stay().using(*data)))
  });
  machine
}

/// Starts the `StateMachine` of the original with `settings` as its delays and
/// `tester` as the actor its state functions report to.
fn machine_props(settings: TestKitSettings, tester: ActorRef) -> Props {
  Props::with_context(move |context| state_machine(context, settings, tester.clone()))
}

fn stopping_props() -> Props {
  Props::with_context(stopping_actor)
}

/// Starts the original's `StateMachine`, with the test actor as its tester
/// (`:24`), and plays its `beforeEach`.
fn start_fsm(spec: &mut FraktorSpec) -> ActorRef {
  let settings = spec.test_kit_settings();
  let test_actor = spec.test_actor();
  let fsm = spec.system_mut().actor_of(machine_props(settings, test_actor));
  subscribe(spec, &fsm);
  fsm
}

/// Subscribes to the machine, waits for the `CurrentState`, and lets the
/// transition out of `Initial` through untouched.
fn subscribe(spec: &mut FraktorSpec, fsm: &ActorRef) {
  let test_actor = spec.test_actor();
  fsm.tell(SubscribeTransitionCallBack(test_actor.clone()), test_actor);
  let current: CurrentState<State> = spec.expect_msg_type();
  assert_eq!(current.state, State::Initial, "the machine starts in Initial");
  assert_eq!(current.fsm, *fsm, "the current state names the machine");
  let initial_machine = fsm.clone();
  spec.test_kit_mut().ignore_msg(move |message| {
    matches!(
      message.downcast_ref::<Transition<State>>(),
      Some(transition) if transition.fsm == initial_machine && transition.from == State::Initial
    )
  });
}

// "receive StateTimeout" (case 1, `:32-40`)
#[test]
fn receives_a_state_timeout() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = start_fsm(&mut spec);
  let test_actor = spec.test_actor();
  spec.within(millis(2000), |spec| {
    fsm.tell("TestStateTimeout", test_actor.clone());
    spec.within_range(millis(500), millis(2000), |spec| {
      let expected = Transition { fsm: fsm.clone(), from: State::TestStateTimeout, to: State::Initial };
      let received: Transition<State> = spec.expect_msg_type();
      assert_eq!(received, expected);
    });
    let remaining = spec.remaining();
    spec.test_kit_mut().expect_no_message(remaining);
  });
  spec.terminate();
}

// "cancel a StateTimeout" (case 2, `:42-50`)
#[test]
fn cancels_a_state_timeout() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = start_fsm(&mut spec);
  let test_actor = spec.test_actor();
  fsm.tell("TestStateTimeout", test_actor.clone());
  spec.within(millis(1000), |spec| {
    fsm.tell(Cancel, test_actor.clone());
    let _: Cancel = spec.expect_msg_type();
    let expected = Transition { fsm: fsm.clone(), from: State::TestStateTimeout, to: State::Initial };
    let received: Transition<State> = spec.expect_msg_type();
    assert_eq!(received, expected);
    let remaining = spec.remaining();
    spec.test_kit_mut().expect_no_message(remaining);
  });
  spec.terminate();
}

// "cancel a StateTimeout when actor is stopped" (case 3, `:52-59`)
#[test]
fn cancels_a_state_timeout_when_the_actor_is_stopped() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let mut probe = TestProbe::new(spec.system_mut());
  spec.system().event_stream().subscribe(Some(probe.ref_handle()), EventClass::of::<DeadLetter>());
  let stopping = spec.system_mut().actor_of(stopping_props());
  probe.watch(&stopping);
  let dead_letters = sender(&spec);
  stopping.tell("die", dead_letters);
  probe.expect_msg_terminated_within(millis(2000));
  // The original waits 400 milliseconds, undilated, for no `DeadLetter`.
  probe.expect_no_message(millis(400));
  spec.terminate();
}

// "allow StateTimeout override" (case 4, `:61-71`)
#[test]
fn allows_a_state_timeout_override() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let settings = spec.test_kit_settings();
  let fsm = spec.system_mut().actor_of(Props::with_context(move |context| override_state_machine(context, settings)));
  let test_actor = spec.test_actor();
  fsm.tell(SubscribeTransitionCallBack(test_actor.clone()), test_actor.clone());
  let current: CurrentState<State> = spec.expect_msg_type();
  assert_eq!(current.state, State::Initial);
  let initial_machine = fsm.clone();
  spec.test_kit_mut().ignore_msg(move |message| {
    matches!(
      message.downcast_ref::<Transition<State>>(),
      Some(transition) if transition.fsm == initial_machine && transition.from == State::Initial
    )
  });
  // `forMax(Duration.Inf)` disables the state's own timeout, which is the
  // dilated 800 milliseconds. The quiet wait has to outlast that timeout: a
  // shorter one would pass even when the machine ignored `Infinite` and armed
  // the timer, because the `Cancel` below would then arrive first. The wait is
  // twice the dilated state timeout and the scope covers it, so a timeout
  // armed by mistake reaches the test actor during the wait and fails it.
  let state_timeout = dilated(settings, millis(800));
  spec.within(state_timeout * 2, |spec| {
    fsm.tell("TestStateTimeout", test_actor.clone());
    spec.test_kit_mut().expect_no_message(state_timeout * 2);
  });
  spec.within(millis(1000), |spec| {
    fsm.tell(Cancel, test_actor.clone());
    let _: Cancel = spec.expect_msg_type();
    let expected = Transition { fsm: fsm.clone(), from: State::TestStateTimeout, to: State::Initial };
    let received: Transition<State> = spec.expect_msg_type();
    assert_eq!(received, expected);
  });
  spec.terminate();
}

// The machine of case 4 (`:211-214`): `Initial` moves to `TestStateTimeout`
// with `for_max(FsmTimeout::Infinite)`, so the state's own timeout is not
// armed.
fn override_state_machine(context: &mut ActorContext<'_>, settings: TestKitSettings) -> Fsm<State, i32> {
  let state_timeout = dilated(settings, millis(800));
  let mut machine = Fsm::new(context);
  machine.with_state_display();
  machine.start_with(State::Initial, 0);
  machine.when_with_state_timeout(State::Initial, None, move |_context, _view, message, data| {
    if message == "TestStateTimeout" {
      Ok(Some(FsmState::goto(State::TestStateTimeout).for_max(FsmTimeout::Infinite).using(*data)))
    } else {
      Ok(Some(FsmState::stay()))
    }
  });
  machine.when_with_state_timeout(
    State::TestStateTimeout,
    Some(state_timeout),
    move |_context, _view, message, data| {
      if message.is::<Cancel>() {
        Ok(Some(FsmState::goto(State::Initial).using(*data).replying(Cancel)))
      } else if message.is::<StateTimeout>() {
        Ok(Some(FsmState::goto(State::Initial).using(*data)))
      } else {
        Ok(Some(FsmState::stay()))
      }
    },
  );
  machine
}

// "A Finite State Machine" must "receive single-shot timer" (case 5,
// `:77-86`)
#[test]
fn receives_a_single_shot_timer() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = start_fsm(&mut spec);
  let test_actor = spec.test_actor();
  spec.within(millis(2000), |spec| {
    fsm.tell("TestSingleTimer", test_actor.clone());
    spec.within_range(millis(500), millis(1000), |spec| {
      let _tick: Tick = spec.expect_msg_type();
      let expected = Transition { fsm: fsm.clone(), from: State::TestSingleTimer, to: State::Initial };
      let received: Transition<State> = spec.expect_msg_type();
      assert_eq!(received, expected);
    });
    expect_no_message_by_default(spec);
  });
  spec.terminate();
}

// "A Finite State Machine" must "resubmit single-shot timer" (case 6,
// `:88-100`)
#[test]
fn resubmits_a_single_shot_timer() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = start_fsm(&mut spec);
  let test_actor = spec.test_actor();
  spec.within(millis(2500), |spec| {
    fsm.tell("TestSingleTimerResubmit", test_actor.clone());
    spec.within_range(millis(500), millis(1000), |spec| {
      let _tick: Tick = spec.expect_msg_type();
    });
    spec.within(millis(1000), |spec| {
      let _tock: Tock = spec.expect_msg_type();
      let expected = Transition { fsm: fsm.clone(), from: State::TestSingleTimerResubmit, to: State::Initial };
      let received: Transition<State> = spec.expect_msg_type();
      assert_eq!(received, expected);
    });
    expect_no_message_by_default(spec);
  });
  spec.terminate();
}

// "A Finite State Machine" must "correctly cancel a named timer" (case 7,
// `:102-113`)
#[test]
fn correctly_cancels_a_named_timer() {
  let mailbox = Arc::new(OpenMailbox::default());
  let mut spec = threaded_spec(&mailbox);
  let props = waiting_machine_props(&spec, &mailbox, &Arc::default());
  let fsm = spec.system_mut().actor_of(props);
  subscribe(&mut spec, &fsm);
  let test_actor = spec.test_actor();
  fsm.tell("TestCancelTimer", test_actor.clone());
  spec.within(millis(500), |spec| {
    fsm.tell(Tick, test_actor.clone());
    let _tick: Tick = spec.expect_msg_type();
  });
  spec.within_range(millis(300), millis(1000), |spec| {
    let _tock: Tock = spec.expect_msg_type();
  });
  fsm.tell(Cancel, test_actor);
  spec.within(millis(1000), |spec| {
    let expected = Transition { fsm: fsm.clone(), from: State::TestCancelTimer, to: State::Initial };
    let received: Transition<State> = spec.expect_msg_type();
    assert_eq!(received, expected);
  });
  spec.terminate();
}

// "A Finite State Machine" must "not get confused between named and state
// timers" (case 8, `:115-129`)
#[test]
fn does_not_get_confused_between_named_and_state_timers() {
  let (mailbox, suspension) = (Arc::new(OpenMailbox::default()), Arc::new(Suspension::default()));
  let mut spec = threaded_spec(&mailbox);
  let decides = Arc::clone(&suspension);
  let strategy =
    SupervisorStrategy::one_for_one(1).with_logging_enabled(false).with_decider(move |_, _| decides.decide());
  let supervisor = spec.system_mut().actor_of(Props::new(move || Supervisor(strategy.clone())));
  let parent = child_of(&mut spec, &supervisor, Props::new(|| Supervisor(SupervisorStrategy::default_strategy())));
  let props = waiting_machine_props(&spec, &mailbox, &suspension);
  let fsm = child_of(&mut spec, &parent, props);
  subscribe(&mut spec, &fsm);
  let (first, second) =
    (State::TestCancelStateTimerInNamedTimerMessage, State::TestCancelStateTimerInNamedTimerMessage2);
  let test_actor = spec.test_actor();
  fsm.tell("TestCancelStateTimerInNamedTimerMessage", test_actor.clone());
  fsm.tell(Tick, test_actor.clone());
  spec.within(millis(500), |spec| {
    let _tick: Tick = spec.expect_msg_type();
  });
  // The original sleeps here for 200 milliseconds, for the `StateTimeout` to be
  // queued behind the `Tock`.
  let limit = dilated(spec.test_kit_settings(), millis(1000));
  spec.await_cond(|| mailbox.number_of_messages() == 2, limit);
  suspension.resumed.give();
  spec.within(millis(500), |spec| {
    let expected = Transition { fsm: fsm.clone(), from: first, to: second.clone() };
    let received: Transition<State> = spec.expect_msg_type();
    assert_eq!(received, expected);
  });
  fsm.tell(Cancel, test_actor);
  spec.within(millis(500), |spec| {
    // If this does not arrive, the `StateTimeout` was not discarded.
    let _cancel: Cancel = spec.expect_msg_type();
    let expected = Transition { fsm: fsm.clone(), from: second, to: State::Initial };
    let received: Transition<State> = spec.expect_msg_type();
    assert_eq!(received, expected);
  });
  spec.terminate();
}

// "A Finite State Machine" must "receive and cancel a repeated timer" (case 9,
// `:131-140`)
#[test]
fn receives_and_cancels_a_repeated_timer() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = start_fsm(&mut spec);
  let test_actor = spec.test_actor();
  fsm.tell("TestRepeatedTimer", test_actor);
  let ticks: Vec<Tick> =
    spec.receive_while(ReceiveWhile::new().max(millis(2000)), |message| message.downcast_ref::<Tick>().copied());
  assert_eq!(ticks.len(), 5, "the tester was not told once for each of the five ticks");
  let expected = Transition { fsm, from: State::TestRepeatedTimer, to: State::Initial };
  spec.within(millis(500), |spec| {
    let received: Transition<State> = spec.expect_msg_type();
    assert_eq!(received, expected);
  });
  spec.terminate();
}

// "notify unhandled messages" (case 10, `:143-160`)
#[test]
fn notifies_unhandled_messages() {
  let mut spec = FraktorSpec::new(SPEC_SYSTEM_NAME);
  let fsm = start_fsm(&mut spec);
  let path = fsm.path().to_string();
  let filters = [
    EventFilter::warning()
      .with_message("unhandled event Tick in state TestUnhandled")
      .with_source(&path)
      .with_occurrences(1),
    EventFilter::warning()
      .with_message("unhandled event Unhandled(test) in state TestUnhandled")
      .with_source(&path)
      .with_occurrences(1),
  ];
  let test_actor = spec.test_actor();
  spec.filter_events(&filters, |spec| {
    // `:149`, outside the `within`.
    fsm.tell("TestUnhandled", test_actor.clone());
    spec.within(millis(3000), |spec| {
      fsm.tell(Message::with_display(Tick), test_actor.clone());
      fsm.tell(SetHandler, test_actor.clone());
      fsm.tell(Message::with_display(Tick), test_actor.clone());
      assert_eq!(spec.expect_msg_type::<Unhandled>(), Unhandled("Tick"));
      fsm.tell(Message::with_display(Unhandled("test")), test_actor.clone());
      fsm.tell(Cancel, test_actor.clone());
      let expected = Transition { fsm: fsm.clone(), from: State::TestUnhandled, to: State::Initial };
      let received: Transition<State> = spec.expect_msg_type();
      assert_eq!(received, expected);
    });
  });
  spec.terminate();
}
