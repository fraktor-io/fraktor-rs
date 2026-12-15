// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0,
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/ActorContextDelegateSpec.scala.

use std::{
  any::{Any, TypeId},
  convert::Infallible,
  error::Error,
  fmt,
  sync::Arc,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::{scheduler::Cancellable, supervision::ActorError};
use fraktor_actor_typed::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors, PartialReceive, SupervisorStrategy},
  context::{ActorContext, AskRequest, ChildBehavior, ErasedMessageAdapter, PipeToSelfRequest, ScheduleOncePayload},
  internal::supervision::SupervisorSignal,
  logging::ActorLogger,
  props::Props,
  timer::TimerScheduler,
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit,
  behavior_test_kit::{BehaviorTestKit, StubbedActorContext},
  FishingOutcome,
};

#[derive(Clone, Debug, PartialEq, Eq)]
enum PingPongCommand {
  Ping,
  Pong,
  UnPingable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BehaviorTag {
  PingTag,
  PongTag,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Event {
  ResponseFrom(BehaviorTag, PingPongCommand),
  ForwardTo(BehaviorTag),
}

fn ping(monitor: ActorRef<Event>) -> Behavior<PingPongCommand> {
  Behaviors::receive_partial(move |ctx: &mut dyn ActorContext<PingPongCommand>, msg| match msg {
    | PingPongCommand::Ping => {
      monitor.tell(Event::ResponseFrom(BehaviorTag::PingTag, PingPongCommand::Ping));
      PartialReceive::Handled(Behaviors::same())
    },
    | PingPongCommand::Pong => {
      monitor.tell(Event::ForwardTo(BehaviorTag::PongTag));
      PartialReceive::Handled(ctx.delegate(pong(monitor.clone()), PingPongCommand::Pong))
    },
    | unpingable @ PingPongCommand::UnPingable => PartialReceive::Unhandled(unpingable),
  })
}

fn pong(monitor: ActorRef<Event>) -> Behavior<PingPongCommand> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<PingPongCommand>, msg| match msg {
    | PingPongCommand::Ping => {
      monitor.tell(Event::ForwardTo(BehaviorTag::PingTag));
      ctx.delegate(ping(monitor.clone()), PingPongCommand::Ping)
    },
    | PingPongCommand::Pong => {
      monitor.tell(Event::ResponseFrom(BehaviorTag::PongTag, PingPongCommand::Pong));
      Behaviors::same()
    },
    | PingPongCommand::UnPingable => {
      monitor.tell(Event::ForwardTo(BehaviorTag::PingTag));
      ctx.delegate(ping(monitor.clone()), PingPongCommand::UnPingable)
    },
  })
}

// ActorContextDelegateSpec: "delegate message by given behavior and handle resulting Behavior.same properly"
#[test]
fn delegate_message_by_given_behavior_and_handle_resulting_behavior_same_properly() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-same");
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |_ctx| ping(monitor.clone()));
  let actor = kit.spawn(behavior);

  actor.tell(PingPongCommand::Pong);
  probe.expect_message(Event::ForwardTo(BehaviorTag::PongTag));
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PongTag, PingPongCommand::Pong));

  actor.tell(PingPongCommand::Pong);
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PongTag, PingPongCommand::Pong));

  actor.tell(PingPongCommand::Ping);
  probe.expect_message(Event::ForwardTo(BehaviorTag::PingTag));
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PingTag, PingPongCommand::Ping));
}

// ActorContextDelegateSpec: "publish unhandled message to eventStream as UnhandledMessage and switch to delegator behavior"
#[test]
fn publish_unhandled_message_to_event_stream_and_switch_to_delegator_behavior() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-unhandled");
  let dead_letters = kit.create_unhandled_message_probe();
  let probe = kit.create_test_probe::<Event>();
  let monitor = probe.actor_ref().clone();
  let behavior = Behaviors::setup(move |_ctx| pong(monitor.clone()));
  let actor = kit.spawn(behavior);

  actor.tell(PingPongCommand::UnPingable);
  probe.expect_message(Event::ForwardTo(BehaviorTag::PingTag));

  dead_letters.fish_for_message(dead_letters.remaining_or_default(), "unhandled UnPingable", |unhandled| {
    if unhandled.with_message::<PingPongCommand, _>(|cmd| *cmd == PingPongCommand::UnPingable).unwrap_or(false) {
      FishingOutcome::Complete
    } else {
      FishingOutcome::Fail(String::from("unexpected message"))
    }
  });

  actor.tell(PingPongCommand::Ping);
  probe.expect_message(Event::ResponseFrom(BehaviorTag::PingTag, PingPongCommand::Ping));
}

#[derive(Debug)]
struct DelegatedFailure;

impl fmt::Display for DelegatedFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("delegated failure")
  }
}

impl Error for DelegatedFailure {}

#[derive(Clone, Debug, PartialEq, Eq)]
enum FailingCommand {
  FailWhileInterpreting,
  FailWhileStarting,
  Probe,
}

fn failing_while_interpreting() -> Behavior<FailingCommand> {
  Behaviors::try_receive(|_ctx, _msg| Err(ActorError::from(DelegatedFailure)))
}

fn failing_while_starting() -> Behavior<FailingCommand> {
  Behaviors::try_setup(|_ctx| Err(ActorError::from(DelegatedFailure)))
}

fn fail_twice_then_probe_under_resume(kit: &ActorTestKit, caller: Behavior<FailingCommand>) {
  let actor = kit.spawn(Behaviors::supervise(caller).on_failure::<DelegatedFailure>(SupervisorStrategy::resume()));
  actor.tell(FailingCommand::FailWhileInterpreting);
  actor.tell(FailingCommand::FailWhileStarting);
  actor.tell(FailingCommand::Probe);
}

#[test]
fn delegate_preserves_the_typed_failure_of_the_delegator_for_the_outer_supervisor() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-typed-failure");
  let probe = kit.create_test_probe::<&'static str>();
  let monitor = probe.actor_ref().clone();
  let caller = Behaviors::receive(move |ctx: &mut dyn ActorContext<FailingCommand>, msg| match msg {
    | FailingCommand::FailWhileInterpreting => ctx.delegate(failing_while_interpreting(), msg),
    | FailingCommand::FailWhileStarting => ctx.delegate(failing_while_starting(), msg),
    | FailingCommand::Probe => {
      monitor.tell("resumed");
      Behaviors::same()
    },
  });

  fail_twice_then_probe_under_resume(&kit, caller);

  probe.expect_message("resumed");
}

#[test]
fn try_delegate_returns_the_typed_failure_of_the_delegator_to_the_caller() {
  let kit = ActorTestKit::new("ActorContextDelegateSpec-try-delegate");
  let probe = kit.create_test_probe::<&'static str>();
  let monitor = probe.actor_ref().clone();
  let caller = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<FailingCommand>, msg| match msg {
    | FailingCommand::FailWhileInterpreting => {
      let failure = ctx.try_delegate(failing_while_interpreting(), msg).expect_err("interpreting fails");
      assert!(failure.is::<DelegatedFailure>());
      Err(failure)
    },
    | FailingCommand::FailWhileStarting => {
      let failure = ctx.try_delegate(failing_while_starting(), msg).expect_err("starting fails");
      assert!(failure.is::<DelegatedFailure>());
      Err(failure)
    },
    | FailingCommand::Probe => {
      monitor.tell("resumed");
      Ok(Behaviors::same())
    },
  });

  fail_twice_then_probe_under_resume(&kit, caller);

  probe.expect_message("resumed");
}

#[derive(Debug, PartialEq, Eq)]
enum NonCloneCommand {
  Ping(u32),
  Pong(u32),
  DeclinedPartial(u32),
  DeclinedEmpty(u32),
  ConsumedUnhandled(u32),
}

fn non_clone_ping(monitor: ActorRef<String>) -> Behavior<NonCloneCommand> {
  Behaviors::receive_partial(move |ctx: &mut dyn ActorContext<NonCloneCommand>, msg| match msg {
    | NonCloneCommand::Ping(id) => {
      monitor.tell(format!("ping:{id}"));
      PartialReceive::Handled(Behaviors::same())
    },
    | NonCloneCommand::Pong(id) => {
      monitor.tell(format!("forward-pong:{id}"));
      PartialReceive::Handled(ctx.delegate(non_clone_pong(monitor.clone()), NonCloneCommand::Pong(id)))
    },
    | NonCloneCommand::DeclinedEmpty(id) => {
      monitor.tell(format!("forward-empty:{id}"));
      PartialReceive::Handled(ctx.delegate(Behaviors::empty(), NonCloneCommand::DeclinedEmpty(id)))
    },
    | declined @ NonCloneCommand::DeclinedPartial(_) => PartialReceive::Unhandled(declined),
    | NonCloneCommand::ConsumedUnhandled(id) => {
      monitor.tell(format!("forward-consumed:{id}"));
      PartialReceive::Handled(
        ctx.delegate(Behaviors::receive(|_ctx, _msg| Behaviors::unhandled()), NonCloneCommand::ConsumedUnhandled(id)),
      )
    },
  })
}

fn non_clone_pong(monitor: ActorRef<String>) -> Behavior<NonCloneCommand> {
  Behaviors::receive(move |ctx: &mut dyn ActorContext<NonCloneCommand>, msg| match msg {
    | NonCloneCommand::Ping(id) => {
      monitor.tell(format!("forward-ping:{id}"));
      ctx.delegate(non_clone_ping(monitor.clone()), NonCloneCommand::Ping(id))
    },
    | NonCloneCommand::Pong(id) => {
      monitor.tell(format!("pong:{id}"));
      Behaviors::same()
    },
    | NonCloneCommand::DeclinedPartial(id) => {
      monitor.tell(format!("forward-declined:{id}"));
      ctx.delegate(non_clone_ping(monitor.clone()), NonCloneCommand::DeclinedPartial(id))
    },
    | NonCloneCommand::DeclinedEmpty(id) => {
      monitor.tell(format!("forward-empty:{id}"));
      ctx.delegate(Behaviors::empty(), NonCloneCommand::DeclinedEmpty(id))
    },
    | NonCloneCommand::ConsumedUnhandled(id) => {
      monitor.tell(format!("forward-consumed:{id}"));
      ctx.delegate(Behaviors::receive(|_ctx, _msg| Behaviors::unhandled()), NonCloneCommand::ConsumedUnhandled(id))
    },
  })
}

#[test]
fn delegate_preserves_declined_non_clone_payload_and_switches_behavior() {
  let mut kit = ActorTestKit::new("ActorContextDelegateSpec-non-clone");
  let unhandled_probe = kit.create_unhandled_message_probe();
  let probe = kit.create_test_probe::<String>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |_ctx| non_clone_pong(monitor.clone())));

  actor.tell(NonCloneCommand::DeclinedPartial(3));
  probe.expect_message(String::from("forward-declined:3"));
  unhandled_probe.fish_for_message(
    unhandled_probe.remaining_or_default(),
    "declined non-clone partial payload",
    |unhandled| {
      if unhandled
        .with_message::<NonCloneCommand, _>(|cmd| *cmd == NonCloneCommand::DeclinedPartial(3))
        .unwrap_or(false)
      {
        FishingOutcome::Complete
      } else {
        FishingOutcome::Fail(String::from("unexpected partial unhandled payload"))
      }
    },
  );

  actor.tell(NonCloneCommand::Ping(4));
  probe.expect_message(String::from("ping:4"));

  actor.tell(NonCloneCommand::DeclinedEmpty(5));
  probe.expect_message(String::from("forward-empty:5"));
  unhandled_probe.fish_for_message(
    unhandled_probe.remaining_or_default(),
    "declined non-clone empty payload",
    |unhandled| {
      if unhandled.with_message::<NonCloneCommand, _>(|cmd| *cmd == NonCloneCommand::DeclinedEmpty(5)).unwrap_or(false)
      {
        FishingOutcome::Complete
      } else {
        FishingOutcome::Fail(String::from("unexpected empty unhandled payload"))
      }
    },
  );

  kit.shutdown_test_kit();
}

#[test]
fn try_delegate_preserves_declined_non_clone_payload() {
  let mut kit = ActorTestKit::new("ActorContextDelegateSpec-try-delegate-non-clone");
  let unhandled_probe = kit.create_unhandled_message_probe();
  let probe = kit.create_test_probe::<String>();
  let monitor = probe.actor_ref().clone();
  let caller = Behaviors::try_receive(move |ctx: &mut dyn ActorContext<NonCloneCommand>, msg| match msg {
    | NonCloneCommand::DeclinedPartial(id) => {
      monitor.tell(format!("try-forward-declined:{id}"));
      ctx.try_delegate(non_clone_ping(monitor.clone()), NonCloneCommand::DeclinedPartial(id))
    },
    | NonCloneCommand::Ping(id) => {
      monitor.tell(format!("caller-ping:{id}"));
      Ok(Behaviors::same())
    },
    | _ => Ok(Behaviors::same()),
  });
  let actor = kit.spawn(caller);

  actor.tell(NonCloneCommand::DeclinedPartial(7));
  probe.expect_message(String::from("try-forward-declined:7"));
  unhandled_probe.fish_for_message(
    unhandled_probe.remaining_or_default(),
    "try_delegate declined non-clone payload",
    |unhandled| {
      if unhandled
        .with_message::<NonCloneCommand, _>(|cmd| *cmd == NonCloneCommand::DeclinedPartial(7))
        .unwrap_or(false)
      {
        FishingOutcome::Complete
      } else {
        FishingOutcome::Fail(String::from("unexpected try_delegate unhandled payload"))
      }
    },
  );

  actor.tell(NonCloneCommand::Ping(8));
  probe.expect_message(String::from("ping:8"));

  kit.shutdown_test_kit();
}

#[test]
fn delegate_publishes_empty_unhandled_event_when_delegator_consumes_non_clone_message() {
  let mut kit = ActorTestKit::new("ActorContextDelegateSpec-consumed-non-clone");
  let unhandled_probe = kit.create_unhandled_message_probe();
  let probe = kit.create_test_probe::<String>();
  let monitor = probe.actor_ref().clone();
  let actor = kit.spawn(Behaviors::setup(move |_ctx| non_clone_pong(monitor.clone())));

  actor.tell(NonCloneCommand::ConsumedUnhandled(9));
  probe.expect_message(String::from("forward-consumed:9"));
  unhandled_probe.fish_for_message(
    unhandled_probe.remaining_or_default(),
    "consumed non-clone unhandled event",
    |unhandled| {
      if unhandled.recipient().path() == *actor.path() && unhandled.with_message::<NonCloneCommand, _>(|_| ()).is_none()
      {
        FishingOutcome::Complete
      } else {
        FishingOutcome::Fail(String::from("unexpected consumed unhandled event"))
      }
    },
  );

  kit.shutdown_test_kit();
}

fn consuming_delegator() -> Behavior<NonCloneCommand> {
  Behaviors::receive(|_ctx, _msg| Behaviors::unhandled())
}

#[test]
fn behavior_test_kit_counts_a_consumed_unhandled_delegation() {
  let mut kit = BehaviorTestKit::new(Behaviors::receive(|ctx: &mut dyn ActorContext<NonCloneCommand>, msg| {
    ctx.delegate(consuming_delegator(), msg)
  }));

  kit.run(NonCloneCommand::ConsumedUnhandled(1));

  assert!(kit.context().unhandled_messages().is_empty());
  assert_eq!(kit.context().consumed_unhandled_count(), 1);
  kit.context_mut().clear_unhandled();
  assert_eq!(kit.context().consumed_unhandled_count(), 0);
}

/// A context that implements only the required methods of `ActorContext`, so
/// it has no erased view (#510).
struct PlainContext {
  inner: StubbedActorContext<PingPongCommand>,
  consumed_unhandled: usize,
}

impl ActorContext<PingPongCommand> for PlainContext {
  fn self_ref(&self) -> ActorRef<PingPongCommand> {
    self.inner.self_ref()
  }

  fn current_behavior(&self) -> Behavior<PingPongCommand> {
    self.inner.current_behavior()
  }

  fn on_unhandled(&mut self, message: PingPongCommand) {
    self.inner.on_unhandled(message);
  }

  fn on_unhandled_empty(&mut self) {
    self.consumed_unhandled += 1;
  }

  fn send_to_dead_letters(&mut self, message: PingPongCommand) {
    self.inner.send_to_dead_letters(message);
  }

  fn children(&self) -> Vec<ActorRef<Infallible>> {
    self.inner.children()
  }

  fn child(&self, name: &str) -> Option<ActorRef<Infallible>> {
    self.inner.child(name)
  }

  fn spawn_child(
    &mut self,
    behavior: ChildBehavior,
    name: Option<&str>,
    props: Props,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.spawn_child(behavior, name, props)
  }

  fn stop_child(&mut self, child: &ActorRef<Infallible>) {
    self.inner.stop_child(child);
  }

  fn watch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.inner.watch_ref(other);
  }

  fn unwatch_ref(&mut self, other: &ActorRef<Infallible>) {
    self.inner.unwatch_ref(other);
  }

  fn watch_ref_with(&mut self, other: &ActorRef<Infallible>, message: PingPongCommand) {
    self.inner.watch_ref_with(other, message);
  }

  fn set_receive_timeout(&mut self, timeout: Duration, message: PingPongCommand) {
    self.inner.set_receive_timeout(timeout, message);
  }

  fn cancel_receive_timeout(&mut self) {
    ActorContext::cancel_receive_timeout(&mut self.inner);
  }

  fn log(&self) -> &dyn ActorLogger {
    self.inner.log()
  }

  fn set_logger_name(&mut self, name: &str) {
    self.inner.set_logger_name(name);
  }

  fn schedule_supervisor_signal(&mut self, delay: Duration, signal: SupervisorSignal) -> Arc<dyn Cancellable> {
    self.inner.schedule_supervisor_signal(delay, signal)
  }

  fn timer_scheduler(&mut self) -> TimerScheduler<PingPongCommand> {
    self.inner.timer_scheduler()
  }

  fn schedule_once_erased(
    &mut self,
    delay: Duration,
    target: &ActorRef<Infallible>,
    payload: Box<dyn ScheduleOncePayload>,
  ) -> Arc<dyn Cancellable> {
    self.inner.schedule_once_erased(delay, target, payload)
  }

  fn spawn_message_adapter_erased(
    &mut self,
    adapt: ErasedMessageAdapter<PingPongCommand>,
    name: Option<&str>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.spawn_message_adapter_erased(adapt, name)
  }

  fn message_adapter_erased(
    &mut self,
    message_type: TypeId,
    message_type_name: &'static str,
    adapt: ErasedMessageAdapter<PingPongCommand>,
  ) -> ActorRef<Box<dyn Any + Send>> {
    self.inner.message_adapter_erased(message_type, message_type_name, adapt)
  }

  fn ask_erased(&mut self, request: AskRequest<PingPongCommand>) {
    self.inner.ask_erased(request);
  }

  fn pipe_to_self_erased(&mut self, request: PipeToSelfRequest<PingPongCommand>) {
    self.inner.pipe_to_self_erased(request);
  }
}

#[test]
fn try_delegate_reports_a_consumed_unhandled_message_to_a_context_without_an_erased_view() {
  let mut plain = PlainContext { inner: StubbedActorContext::new("plain"), consumed_unhandled: 0 };
  let ctx: &mut dyn ActorContext<PingPongCommand> = &mut plain;
  assert!(ctx.as_erased_context().is_none());

  let next = ctx
    .try_delegate(Behaviors::receive(|_ctx, _msg| Behaviors::unhandled()), PingPongCommand::UnPingable)
    .expect("delegator runs");

  assert!(!next.is_unhandled());
  assert!(plain.inner.unhandled_messages().is_empty());
  assert_eq!(plain.consumed_unhandled, 1);
}
