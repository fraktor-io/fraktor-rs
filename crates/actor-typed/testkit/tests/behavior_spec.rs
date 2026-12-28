// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/BehaviorSpec.scala.
//
// The original mixes each group of cases into one spec class per way of
// building the behavior. Here each case is one test that runs every variant
// whose original class mixes in the case's group (`VARIANTS`). The six Java
// DSL variants are folded into their matching Scala variants.

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{
    Behavior, BehaviorInterceptor, Behaviors, ExtensibleBehavior, PartialReceive, ReceiveTarget, Signal, SignalTarget,
    SupervisorStrategy, Terminated,
  },
  context::ActorContext,
};
use fraktor_testkit_typed::behavior_test_kit::{BehaviorTestKit, TestInbox};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum State {
  A,
  B,
}

impl State {
  fn next(self) -> Self {
    match self {
      | Self::A => Self::B,
      | Self::B => Self::A,
    }
  }
}

// The original's `GetState()(s)` carries the state the case expects in a
// second parameter list, which its equality ignores; the behaviors here match
// `GetState(_)` for the same reason.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Command {
  GetSelf,
  Miss,
  Ignore,
  Ping,
  Swap,
  GetState(State),
  Stop,
}

impl Command {
  fn expected_response(&self, ctx: &dyn ActorContext<Command>) -> Vec<Event> {
    match self {
      | Self::GetSelf => vec![Event::SelfRef(ctx.self_ref())],
      | Self::Miss => vec![Event::Missed],
      | Self::Ignore => vec![Event::Ignored],
      | Self::Ping => vec![Event::Pong],
      | Self::Swap => vec![Event::Swapped],
      | Self::GetState(state) => vec![Event::State(*state)],
      | Self::Stop => Vec::new(),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
  ReceivedSignal(Signal),
  SelfRef(ActorRef<Command>),
  Missed,
  Ignored,
  Pong,
  Swapped,
  State(State),
}

#[derive(Debug, PartialEq, Eq)]
struct Done;

/// The original's `Either[Signal, Command]` of the tap listener.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Tapped {
  Signal(Signal),
  Command(Command),
}

/// What a variant records besides the events: the original's `Aux` and its
/// `checkAux` overrides.
enum Aux {
  None,
  Deferred(TestInbox<Done>),
  Siphon(TestInbox<Command>),
  SignalSiphon(TestInbox<Tapped>),
}

impl Aux {
  fn check_command(&self, command: &Command, variant: &str) {
    match self {
      | Self::Siphon(inbox) => assert_eq!(inbox.receive_all(), vec![command.clone()], "{variant}"),
      | Self::SignalSiphon(inbox) => {
        assert_eq!(inbox.receive_all(), vec![Tapped::Command(command.clone())], "{variant}");
      },
      | Self::None | Self::Deferred(_) => {},
    }
  }

  fn check_signal(&self, signal: &Signal, variant: &str) {
    match self {
      | Self::None | Self::Siphon(_) => {},
      | Self::Deferred(inbox) => assert_eq!(inbox.receive_all(), vec![Done], "{variant}"),
      | Self::SignalSiphon(inbox) => assert_eq!(inbox.receive_all(), vec![Tapped::Signal(signal.clone())], "{variant}"),
    }
  }
}

/// The groups of cases the original mixes into its spec classes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Suite {
  Lifecycle,
  Messages,
  Unhandled,
  Stoppable,
  Become,
  BecomeWithLifecycle,
  Reuse,
}

/// `Messages with BecomeWithLifecycle with Stoppable`; `Become` brings
/// `Unhandled`, and `BecomeWithLifecycle` brings `Become` and `Lifecycle`.
const WITH_LIFECYCLE: &[Suite] =
  &[Suite::Messages, Suite::Unhandled, Suite::Become, Suite::Lifecycle, Suite::BecomeWithLifecycle, Suite::Stoppable];

/// `Messages with Become with Stoppable`.
const WITHOUT_LIFECYCLE: &[Suite] = &[Suite::Messages, Suite::Unhandled, Suite::Become, Suite::Stoppable];

const WITH_LIFECYCLE_AND_REUSE: &[Suite] = &[
  Suite::Messages,
  Suite::Unhandled,
  Suite::Become,
  Suite::Lifecycle,
  Suite::BecomeWithLifecycle,
  Suite::Stoppable,
  Suite::Reuse,
];

/// One spec class of the original: how it builds the behavior under test and
/// which groups of cases it runs.
struct Variant {
  name: &'static str,
  suites: &'static [Suite],
  behavior: fn(ActorRef<Event>) -> (Behavior<Command>, Aux),
}

const VARIANTS: &[Variant] = &[
  Variant { name: "FullBehaviorSpec", suites: WITH_LIFECYCLE, behavior: full },
  Variant { name: "ReceiveBehaviorSpec", suites: WITH_LIFECYCLE, behavior: receive },
  Variant {
    name: "ReceiveMessageWithSameBehaviorSpec",
    suites: &[Suite::Messages],
    behavior: receive_message_with_same,
  },
  Variant { name: "ImmutableWithSignalScalaBehaviorSpec", suites: WITH_LIFECYCLE, behavior: immutable_with_signal },
  Variant { name: "ImmutableScalaBehaviorSpec", suites: WITHOUT_LIFECYCLE, behavior: immutable },
  Variant { name: "MutableScalaBehaviorSpec", suites: WITHOUT_LIFECYCLE, behavior: mutable },
  Variant {
    name: "TransformMessagesScalaBehaviorSpec",
    suites: WITH_LIFECYCLE_AND_REUSE,
    behavior: transform_messages,
  },
  Variant { name: "DeferredScalaBehaviorSpec", suites: WITH_LIFECYCLE, behavior: deferred },
  Variant { name: "InterceptScalaBehaviorSpec", suites: WITH_LIFECYCLE_AND_REUSE, behavior: intercept },
  Variant { name: "RestarterScalaBehaviorSpec", suites: WITH_LIFECYCLE_AND_REUSE, behavior: restarter },
];

/// Runs `case` once for each variant that mixes in `suite`.
fn for_each_variant(suite: Suite, case: impl Fn(&Init)) {
  let variants: Vec<&Variant> = VARIANTS.iter().filter(|variant| variant.suites.contains(&suite)).collect();
  assert!(!variants.is_empty(), "no variant runs {suite:?}");
  for variant in variants {
    case(&Init::new(variant));
  }
}

/// The original's `Init`: the behavior under test, before an actor runs it.
struct Init {
  variant: &'static str,
  behavior: Behavior<Command>,
  inbox: TestInbox<Event>,
  aux: Aux,
}

impl Init {
  fn new(variant: &Variant) -> Self {
    let inbox = TestInbox::named("evt");
    let (behavior, aux) = (variant.behavior)(inbox.actor_ref().clone());
    Self { variant: variant.name, behavior, inbox, aux }
  }

  fn mk_ctx(&self) -> Setup<'_> {
    let kit = BehaviorTestKit::new(self.behavior.clone());
    self.inbox.receive_all();
    Setup { init: self, kit }
  }
}

/// The original's `Setup` and its `Check`.
struct Setup<'a> {
  init: &'a Init,
  kit: BehaviorTestKit<Command>,
}

impl Setup<'_> {
  fn check_signal(mut self, signal: Signal) -> Self {
    self.kit.signal(&signal);
    assert_eq!(self.init.inbox.receive_all(), vec![Event::ReceivedSignal(signal.clone())], "{}", self.init.variant);
    self.init.aux.check_signal(&signal, self.init.variant);
    self
  }

  fn check(mut self, command: Command) -> Self {
    self.kit.run(command.clone());
    let expected = command.expected_response(self.kit.context_mut());
    assert_eq!(self.init.inbox.receive_all(), expected, "{}", self.init.variant);
    self.init.aux.check_command(&command, self.init.variant);
    self
  }
}

fn terminated() -> Signal {
  Signal::Terminated(Terminated::new(TestInbox::<()>::named("x").actor_ref()))
}

/// Handles `message` the way every immutable variant of the original does,
/// building the next behavior with `rebuild`.
fn on_command(
  monitor: &ActorRef<Event>,
  state: State,
  ctx: &mut dyn ActorContext<Command>,
  message: Command,
  rebuild: fn(ActorRef<Event>, State) -> Behavior<Command>,
) -> Behavior<Command> {
  match message {
    | Command::GetSelf => {
      monitor.tell(Event::SelfRef(ctx.self_ref()));
      Behaviors::same()
    },
    | Command::Miss => {
      monitor.tell(Event::Missed);
      Behaviors::unhandled()
    },
    | Command::Ignore => {
      monitor.tell(Event::Ignored);
      Behaviors::same()
    },
    | Command::Ping => {
      monitor.tell(Event::Pong);
      rebuild(monitor.clone(), state)
    },
    | Command::Swap => {
      monitor.tell(Event::Swapped);
      rebuild(monitor.clone(), state.next())
    },
    | Command::GetState(_) => {
      monitor.tell(Event::State(state));
      Behaviors::same()
    },
    | Command::Stop => Behaviors::stopped(),
  }
}

fn with_signal(monitor: ActorRef<Event>, state: State) -> Behavior<Command> {
  let signal_monitor = monitor.clone();
  Behaviors::receive_with_signal(
    move |ctx: &mut dyn ActorContext<Command>, message: Command| on_command(&monitor, state, ctx, message, with_signal),
    move |_ctx: &mut dyn ActorContext<Command>, signal: &Signal| {
      signal_monitor.tell(Event::ReceivedSignal(signal.clone()));
      Behaviors::same()
    },
  )
}

fn without_signal(monitor: ActorRef<Event>, state: State) -> Behavior<Command> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<Command>, message: Command| {
    on_command(&monitor, state, ctx, message, without_signal)
  })
}

// `mkFull`, `ReceiveBehaviorSpec.behv` and `ImmutableWithSignalScalaBehaviorSpec.behv`
// differ only in how Scala matches the message; fraktor has one way.
fn full(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  (with_signal(monitor, State::A), Aux::None)
}

fn receive(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  (with_signal(monitor, State::A), Aux::None)
}

fn immutable_with_signal(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  (with_signal(monitor, State::A), Aux::None)
}

fn immutable(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  (without_signal(monitor, State::A), Aux::None)
}

fn receive_message_with_same(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  let behavior = Behaviors::receive_message_with_same(move |message: Command| match message {
    | Command::Miss => monitor.tell(Event::Missed),
    | Command::Ignore => monitor.tell(Event::Ignored),
    | Command::Ping => monitor.tell(Event::Pong),
    | _ => {},
  });
  (behavior, Aux::None)
}

/// The original's `AbstractBehavior` with a mutable state.
struct Mutable {
  monitor: ActorRef<Event>,
  state: Mutex<State>,
}

// The original returns `this` where this returns `same`; both leave the actor
// with its current behavior.
impl ExtensibleBehavior<Command> for Mutable {
  fn receive(&self, ctx: &mut dyn ActorContext<Command>, message: Command) -> Result<Behavior<Command>, ActorError> {
    let mut state = self.state.lock().unwrap();
    match message {
      | Command::GetSelf => self.monitor.tell(Event::SelfRef(ctx.self_ref())),
      | Command::Miss => {
        self.monitor.tell(Event::Missed);
        return Ok(Behaviors::unhandled());
      },
      | Command::Ignore => self.monitor.tell(Event::Ignored),
      | Command::Ping => self.monitor.tell(Event::Pong),
      | Command::Swap => {
        self.monitor.tell(Event::Swapped);
        *state = state.next();
      },
      | Command::GetState(_) => self.monitor.tell(Event::State(*state)),
      | Command::Stop => return Ok(Behaviors::stopped()),
    }
    Ok(Behaviors::same())
  }

  fn receive_signal(
    &self,
    _ctx: &mut dyn ActorContext<Command>,
    _signal: &Signal,
  ) -> Result<Behavior<Command>, ActorError> {
    Ok(Behaviors::unhandled())
  }
}

fn mutable(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  let behavior = Behaviors::setup(move |_ctx: &mut dyn ActorContext<Command>| {
    Behavior::from_extensible(Arc::new(Mutable { monitor: monitor.clone(), state: Mutex::new(State::A) }))
  });
  (behavior, Aux::None)
}

fn deferred(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  let inbox = TestInbox::named("deferredListener");
  let listener = inbox.actor_ref().clone();
  let behavior = Behaviors::setup(move |_ctx: &mut dyn ActorContext<Command>| {
    listener.tell(Done);
    with_signal(monitor.clone(), State::A)
  });
  (behavior, Aux::Deferred(inbox))
}

struct Tap {
  listener: ActorRef<Tapped>,
}

impl BehaviorInterceptor<Command> for Tap {
  fn around_receive(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    message: Command,
    target: &ReceiveTarget<'_, Command>,
  ) -> Result<PartialReceive<Command>, ActorError> {
    self.listener.tell(Tapped::Command(message.clone()));
    target.apply(ctx, message)
  }

  fn around_signal(
    &self,
    ctx: &mut dyn ActorContext<Command>,
    signal: &Signal,
    target: &SignalTarget<'_, Command>,
  ) -> Result<Behavior<Command>, ActorError> {
    self.listener.tell(Tapped::Signal(signal.clone()));
    target.apply(ctx, signal)
  }
}

fn intercept(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  let inbox = TestInbox::named("tapListener");
  let listener = inbox.actor_ref().clone();
  let behavior = Behaviors::intercept(move || Tap { listener: listener.clone() }, with_signal(monitor, State::A));
  (behavior, Aux::SignalSiphon(inbox))
}

fn transform_messages(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  let inbox = TestInbox::named("transformMessagesListener");
  let listener = inbox.actor_ref().clone();
  let behavior = with_signal(monitor, State::A).transform_messages(move |cmd: Command| {
    listener.tell(cmd.clone());
    Some(cmd)
  });
  (behavior, Aux::Siphon(inbox))
}

fn restarter(monitor: ActorRef<Event>) -> (Behavior<Command>, Aux) {
  let behavior = Behaviors::supervise(with_signal(monitor, State::A)).on_failure_any(SupervisorStrategy::restart());
  (behavior, Aux::None)
}

// Lifecycle must "must react to PostStop".
#[test]
fn lifecycle_must_react_to_post_stop() {
  for_each_variant(Suite::Lifecycle, |init| {
    init.mk_ctx().check_signal(Signal::PostStop);
  });
}

// Lifecycle must "must react to PostStop after a message".
#[test]
fn lifecycle_must_react_to_post_stop_after_a_message() {
  for_each_variant(Suite::Lifecycle, |init| {
    init.mk_ctx().check(Command::GetSelf).check_signal(Signal::PostStop);
  });
}

// Lifecycle must "must react to PreRestart".
#[test]
fn lifecycle_must_react_to_pre_restart() {
  for_each_variant(Suite::Lifecycle, |init| {
    init.mk_ctx().check_signal(Signal::PreRestart);
  });
}

// Lifecycle must "must react to PreRestart after a message".
#[test]
fn lifecycle_must_react_to_pre_restart_after_a_message() {
  for_each_variant(Suite::Lifecycle, |init| {
    init.mk_ctx().check(Command::GetSelf).check_signal(Signal::PreRestart);
  });
}

// Lifecycle must "must react to Terminated".
#[test]
fn lifecycle_must_react_to_terminated() {
  for_each_variant(Suite::Lifecycle, |init| {
    init.mk_ctx().check_signal(terminated());
  });
}

// Lifecycle must "must react to Terminated after a message".
#[test]
fn lifecycle_must_react_to_terminated_after_a_message() {
  for_each_variant(Suite::Lifecycle, |init| {
    init.mk_ctx().check(Command::GetSelf).check_signal(terminated());
  });
}

// Lifecycle must "must react to a message after Terminated".
#[test]
fn lifecycle_must_react_to_a_message_after_terminated() {
  for_each_variant(Suite::Lifecycle, |init| {
    init.mk_ctx().check_signal(terminated()).check(Command::GetSelf);
  });
}

// Messages must "react to two messages".
#[test]
fn messages_must_react_to_two_messages() {
  for_each_variant(Suite::Messages, |init| {
    init.mk_ctx().check(Command::Ping).check(Command::Ping);
  });
}

// Messages must "react to a message after missing one".
#[test]
fn messages_must_react_to_a_message_after_missing_one() {
  for_each_variant(Suite::Messages, |init| {
    init.mk_ctx().check(Command::Miss).check(Command::Ping);
  });
}

// Messages must "must react to a message after ignoring one".
#[test]
fn messages_must_react_to_a_message_after_ignoring_one() {
  for_each_variant(Suite::Messages, |init| {
    init.mk_ctx().check(Command::Ignore).check(Command::Ping);
  });
}

// Unhandled must "must return Unhandled".
#[test]
fn unhandled_must_return_unhandled() {
  for_each_variant(Suite::Unhandled, |init| {
    let Setup { mut kit, .. } = init.mk_ctx();
    let current = kit.current_behavior().clone();
    let next =
      current.interpret_message(kit.context_mut(), Command::Miss).expect("interpret_message succeeds").into_behavior();
    assert!(next.is_unhandled(), "{}", init.variant);
    assert_eq!(init.inbox.receive_all(), vec![Event::Missed], "{}", init.variant);
    init.aux.check_command(&Command::Miss, init.variant);
  });
}

// Stopping must "must stop".
#[test]
fn stopping_must_stop() {
  for_each_variant(Suite::Stoppable, |init| {
    let Setup { mut kit, .. } = init.mk_ctx();
    kit.run(Command::Stop);
    assert!(!kit.current_behavior().is_alive(), "{}", init.variant);
    init.aux.check_command(&Command::Stop, init.variant);
  });
}

// Becoming must "must be in state A".
#[test]
fn becoming_must_be_in_state_a() {
  for_each_variant(Suite::Become, |init| {
    init.mk_ctx().check(Command::GetState(State::A));
  });
}

// Becoming must "must switch to state B".
#[test]
fn becoming_must_switch_to_state_b() {
  for_each_variant(Suite::Become, |init| {
    init.mk_ctx().check(Command::Swap).check(Command::GetState(State::B));
  });
}

// Becoming must "must switch back to state A".
#[test]
fn becoming_must_switch_back_to_state_a() {
  for_each_variant(Suite::Become, |init| {
    init.mk_ctx().check(Command::Swap).check(Command::Swap).check(Command::GetState(State::A));
  });
}

// Become with lifecycle must "react to PostStop after swap".
#[test]
fn become_with_lifecycle_must_react_to_post_stop_after_swap() {
  for_each_variant(Suite::BecomeWithLifecycle, |init| {
    init.mk_ctx().check(Command::Swap).check_signal(Signal::PostStop);
  });
}

// Become with lifecycle must "react to PostStop after a message after swap".
#[test]
fn become_with_lifecycle_must_react_to_post_stop_after_a_message_after_swap() {
  for_each_variant(Suite::BecomeWithLifecycle, |init| {
    init.mk_ctx().check(Command::Swap).check(Command::GetSelf).check_signal(Signal::PostStop);
  });
}

// Become with lifecycle must "react to PreRestart after swap".
#[test]
fn become_with_lifecycle_must_react_to_pre_restart_after_swap() {
  for_each_variant(Suite::BecomeWithLifecycle, |init| {
    init.mk_ctx().check(Command::Swap).check_signal(Signal::PreRestart);
  });
}

// Become with lifecycle must "react to PreRestart after a message after swap".
#[test]
fn become_with_lifecycle_must_react_to_pre_restart_after_a_message_after_swap() {
  for_each_variant(Suite::BecomeWithLifecycle, |init| {
    init.mk_ctx().check(Command::Swap).check(Command::GetSelf).check_signal(Signal::PreRestart);
  });
}

// Become with lifecycle must "react to Terminated after swap".
#[test]
fn become_with_lifecycle_must_react_to_terminated_after_swap() {
  for_each_variant(Suite::BecomeWithLifecycle, |init| {
    init.mk_ctx().check(Command::Swap).check_signal(terminated());
  });
}

// Become with lifecycle must "react to Terminated after a message after swap".
#[test]
fn become_with_lifecycle_must_react_to_terminated_after_a_message_after_swap() {
  for_each_variant(Suite::BecomeWithLifecycle, |init| {
    init.mk_ctx().check(Command::Swap).check(Command::GetSelf).check_signal(terminated());
  });
}

// Become with lifecycle must "react to a message after Terminated after swap".
#[test]
fn become_with_lifecycle_must_react_to_a_message_after_terminated_after_swap() {
  for_each_variant(Suite::BecomeWithLifecycle, |init| {
    init.mk_ctx().check(Command::Swap).check_signal(terminated()).check(Command::GetSelf);
  });
}

// Reuse must "must be reusable".
#[test]
fn reuse_must_be_reusable() {
  for_each_variant(Suite::Reuse, |init| {
    init.mk_ctx().check(Command::GetState(State::A)).check(Command::Swap).check(Command::GetState(State::B));
    init.mk_ctx().check(Command::GetState(State::A)).check(Command::Swap).check(Command::GetState(State::B));
  });
}
