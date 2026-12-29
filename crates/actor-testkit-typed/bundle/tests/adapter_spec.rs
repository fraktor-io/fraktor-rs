// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of Pekko v2.0.0
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/scaladsl/adapter/AdapterSpec.scala`.
//!
//! The original runs on a classic system and checks logs with
//! `LoggingTestKit` on `system.toTyped`. The port checks the same log
//! events with the classic `EventFilter` of the system's `FraktorSpec`.
//! `allow seamless access to untyped extensions` reads an extension of the
//! kernel through `to_classic`, since the port has no
//! `SerializationExtension`; the coordinator chose that reading.

use std::convert::Infallible;
use std::fmt;
use std::panic::panic_any;
use std::sync::Arc;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem as ClassicActorSystem;
use fraktor_actor_kernel::kernel::actor::error::InvalidMessageError;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext as ClassicActorContext;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::actor::Props as ClassicProps;
use fraktor_actor_kernel::kernel::actor::Terminated as ClassicTerminated;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::library_extension;
use fraktor_actor_typed_kernel::actor_ref::ActorRef;
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::adapter::scheduler::TypedSchedulerOps;
use fraktor_actor_typed_kernel::adapter::{
  classic::{ClassicActorContextOps, ClassicActorRefOps, ClassicActorSystemOps},
  typed::{TypedActorContextOps, TypedActorRefOps, TypedActorSystemOps},
  ClassicSchedulerOps, PropsAdapter,
};
use fraktor_actor_typed_kernel::behavior::{Behavior, Behaviors, Signal};
use fraktor_actor_typed_kernel::context::ActorContext;
use fraktor_actor_typed_kernel::props::Props;
use fraktor_actor_typed_kernel::scheduler::Scheduler;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit_typed::TestError;

/// `ThrowIt3` (`AdapterSpec.scala:131-134`), the failure `Classic1` is told
/// to throw. `ThrowIt1` and `ThrowIt2` serve only the supervision branches of
/// `Classic2`, which no case sends, so the port leaves them out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct ThrowIt3;

impl fmt::Display for ThrowIt3 {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("ThrowIt3")
  }
}

/// `Typed2Msg` (`AdapterSpec.scala:128-134`), without the `ThrowIt` cases
/// that no case sends to `typed2`.
#[derive(Clone, Debug)]
enum Typed2Msg {
  Ping(ActorRef<&'static str>),
  StopIt,
}

/// `Classic1` (`AdapterSpec.scala:44-49`): answers `ping` with `pong`, and
/// throws a `ThrowIt` it is sent.
struct Classic1;

impl Actor for Classic1 {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      let sender = context.sender();
      context.tell(&sender, "pong");
    } else if let Some(throw_it) = message.downcast_ref::<ThrowIt3>() {
      panic_any(*throw_it);
    }
    Ok(())
  }
}

fn classic1() -> ClassicProps {
  ClassicProps::new(|| Classic1)
}

/// `ClassicFailInConstructor` (`AdapterSpec.scala:51-58`).
struct ClassicFailInConstructor;

impl Actor for ClassicFailInConstructor {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&'static str>() == Some(&"ping") {
      let sender = context.sender();
      context.tell(&sender, "pong");
    }
    Ok(())
  }
}

fn classic_fail_in_constructor() -> ClassicProps {
  ClassicProps::new(|| -> ClassicFailInConstructor { panic_any(TestError::new("Exception in constructor")) })
}

/// `classic.Props.empty`: an actor that handles nothing.
struct ClassicEmpty;

impl Actor for ClassicEmpty {
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn classic_empty() -> ClassicProps {
  ClassicProps::new(|| ClassicEmpty)
}

fn self_classic<T: 'static>(context: &dyn ActorContext<T>) -> ClassicActorRef {
  context.self_ref().to_classic().expect("a typed actor of a running system has a classic reference")
}

/// `typed1` (`AdapterSpec.scala:68-112`).
fn typed1(reference: ClassicActorRef, probe: ActorRef<&'static str>) -> Behavior<&'static str> {
  let on_signal_probe = probe.clone();
  Behaviors::receive_with_signal(
    move |context, message: &'static str| {
      match message {
        | "send" => {
          let reply_to = self_classic(context);
          reference.tell("ping", reply_to);
        },
        | "pong" => probe.tell("ok"),
        | "actorOf" => {
          let child = context.actor_of(classic1()).expect("a running typed actor starts classic children");
          child.tell("ping", self_classic(context));
        },
        | "watch" => context.watch(&reference.to_typed::<Infallible>()),
        | "supervise-restart" => {
          // restart is the default
          let child = context.actor_of(classic1()).expect("a running typed actor starts classic children");
          context.watch(&child.to_typed::<Infallible>());
          child.to_typed::<ThrowIt3>().tell(ThrowIt3);
          child.tell("ping", self_classic(context));
        },
        | "supervise-start-fail" => {
          let child =
            context.actor_of(classic_fail_in_constructor()).expect("a running typed actor starts classic children");
          context.watch(&child.to_typed::<Infallible>());
        },
        | "stop-child" => {
          let child = context.actor_of(classic1()).expect("a running typed actor starts classic children");
          let typed_child = child.to_typed::<Infallible>();
          context.watch(&typed_child);
          context.stop(&typed_child);
        },
        | other => panic!("typed1 got an unexpected message {other}"),
      }
      Behaviors::same()
    },
    move |_, signal| match signal {
      // Pekko's `ChildFailed` is a `Terminated`, so `case Terminated(_)`
      // matches both.
      | Signal::Terminated(_) | Signal::ChildFailed(_) => {
        on_signal_probe.tell("terminated");
        Behaviors::same()
      },
      | _ => Behaviors::unhandled(),
    },
  )
}

/// `unhappyTyped` (`AdapterSpec.scala:114-120`).
fn unhappy_typed(msg: &'static str) -> Behavior<&'static str> {
  Behaviors::setup(move |context| {
    let child = context.spawn_anonymous(Behaviors::try_receive_message(move |_: &'static str| {
      Err(ActorError::from(TestError::new(msg)))
    }));
    child.tell("throw please");
    Behaviors::empty()
  })
}

/// `Classic2` (`AdapterSpec.scala:139-180`). No case sends the supervision
/// commands of the original (`supervise-stop`, `supervise-resume`,
/// `supervise-restart`), so the port leaves them and their strategy out.
struct Classic2 {
  reference: ActorRef<Typed2Msg>,
  probe: ActorRef<&'static str>,
}

impl Actor for Classic2 {
  fn receive(&mut self, context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<ClassicTerminated>().is_some() {
      self.probe.tell("terminated");
      return Ok(());
    }
    let Some(command) = message.downcast_ref::<&'static str>() else {
      return Ok(());
    };
    match *command {
      // implicit conversion
      | "send" => self.reference.tell(Typed2Msg::Ping(context.self_ref().to_typed())),
      | "pong" => self.probe.tell("ok"),
      | "spawn" => {
        let child = context.spawn_anonymous(typed2(), &Props::empty());
        child.tell(Typed2Msg::Ping(context.self_ref().to_typed()));
      },
      | "actorOf-props" => {
        // this is how Cluster Sharding can be used
        let child = context.actor_of(typed2_props(), "typed2").expect("a classic actor starts its children");
        child.tell(Typed2Msg::Ping(context.self_ref().to_typed()), context.self_ref());
      },
      | "watch" => context.watch_typed(&self.reference),
      | "stop-child" => {
        let child = context.spawn_anonymous(typed2(), &Props::empty());
        context.watch_typed(&child);
        context.stop_typed(&child);
      },
      | _ => {},
    }
    Ok(())
  }
}

fn classic2(reference: ActorRef<Typed2Msg>, probe: ActorRef<&'static str>) -> ClassicProps {
  ClassicProps::new(move || Classic2 { reference: reference.clone(), probe: probe.clone() })
}

/// `typed2` (`AdapterSpec.scala:189-201`).
fn typed2() -> Behavior<Typed2Msg> {
  Behaviors::receive_message(|message| match message {
    | Typed2Msg::Ping(reply_to) => {
      reply_to.tell("pong");
      Behaviors::same()
    },
    | Typed2Msg::StopIt => Behaviors::stopped(),
  })
}

/// `typed2Props` (`AdapterSpec.scala:203`).
fn typed2_props() -> ClassicProps {
  PropsAdapter::props(typed2(), &Props::empty())
}

fn new_spec() -> FraktorSpec {
  FraktorSpec::new("AdapterSpec")
}

fn new_probe(spec: &mut FraktorSpec) -> (TestProbe, ActorRef<&'static str>) {
  let probe = TestProbe::new(spec.system_mut());
  let typed = probe.ref_handle().to_typed();
  (probe, typed)
}

/// An extension of the kernel the test reaches through `to_classic`.
struct SeamlessExtension;

impl Extension for SeamlessExtension {}

/// The id of [`SeamlessExtension`].
struct SeamlessExtensionId;

impl ExtensionId for SeamlessExtensionId {
  type Ext = SeamlessExtension;

  fn create_extension(&self, _system: &mut ClassicActorSystem) -> Result<SeamlessExtension, ExtensionError> {
    Ok(SeamlessExtension)
  }
}

library_extension!(SeamlessExtensionId);

// "ActorSystem adaption" must "only happen once for a given actor system"
// (`AdapterSpec.scala:203-208`)
#[test]
fn actor_system_adaption_only_happens_once_for_a_given_actor_system() {
  let spec = new_spec();
  let first = spec.system().to_typed().expect("the system has a typed view");
  let second = spec.system().to_typed().expect("the system has a typed view");
  assert!(Arc::ptr_eq(&first, &second));
}

// "not crash if guardian is stopped" (`AdapterSpec.scala:218-228`)
#[test]
fn actor_system_adaption_does_not_crash_if_guardian_is_stopped() {
  for _ in 0..=10 {
    let system_n: ActorSystem<()> = ActorSystem::new(
      Behaviors::setup(|_| Behaviors::stopped()),
      "AdapterSpec-stopping-guardian",
      Arc::new(ChannelBoundary::new()),
    );
    system_n.to_classic().downgrade().run_until_idle();
    assert!(
      system_n.to_classic().when_terminated().is_completed(),
      "the classic system ends with its stopped guardian"
    );
  }
}

// "not crash if guardian is stopped very quickly" (`AdapterSpec.scala:230-245`)
#[test]
fn actor_system_adaption_does_not_crash_if_guardian_is_stopped_very_quickly() {
  #[derive(Clone, Copy)]
  struct Done;
  for _ in 0..=10 {
    let system_n: ActorSystem<Done> = ActorSystem::new(
      Behaviors::receive(|context, Done| {
        context.self_ref().tell(Done);
        Behaviors::stopped()
      }),
      "AdapterSpec-stopping-guardian-2",
      Arc::new(ChannelBoundary::new()),
    );
    system_n.to_classic().downgrade().run_until_idle();
    system_n.terminate();
    system_n.to_classic().downgrade().run_until_idle();
    assert!(system_n.to_classic().when_terminated().is_completed(), "the classic system shuts down");
  }
}

// "convert Scheduler" (`AdapterSpec.scala:237-241`)
#[test]
fn actor_system_adaption_converts_scheduler() {
  let mut spec = new_spec();
  let classic = spec.system().scheduler();
  let typed: Arc<dyn Scheduler> = classic.to_typed();
  let round_trip = TypedSchedulerOps::to_classic(typed.as_ref());
  assert!(Arc::ptr_eq(&round_trip, &spec.system().scheduler()));
  spec.terminate();
}

// "allow seamless access to untyped extensions" (`AdapterSpec.scala:243-245`)
#[test]
fn actor_system_adaption_allows_seamless_access_to_untyped_extensions() {
  let spec = new_spec();
  let classic = spec.system();
  let extension = classic.extension(&SeamlessExtensionId).expect("the library extension is loaded at startup");
  let adapted = classic
    .to_typed()
    .expect("the system has a typed view")
    .to_classic()
    .extension(&SeamlessExtensionId)
    .expect("the same registry is visible");
  assert!(Arc::ptr_eq(&extension, &adapted));
}

// "Adapted actors" must "send message from typed to classic" (`AdapterSpec.scala:260-266`)
#[test]
fn adapted_actors_send_message_from_typed_to_classic() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let classic_ref = spec.system_mut().actor_of(classic1());
  let typed_ref = spec.system_mut().spawn_anonymous(typed1(classic_ref, probe_ref), &Props::empty());
  typed_ref.tell("send");
  probe.expect_msg("ok");
  spec.terminate();
}

// "not send null message from typed to classic" (`AdapterSpec.scala:268-275`)
#[test]
fn adapted_actors_do_not_send_null_message_from_typed_to_classic() {
  let mut spec = new_spec();
  let (_probe, probe_ref) = new_probe(&mut spec);
  let classic_ref = spec.system_mut().actor_of(classic1());
  let typed_ref = spec.system_mut().spawn_anonymous(typed1(classic_ref, probe_ref), &Props::empty());
  let refused = typed_ref.try_tell(None);
  assert!(matches!(refused, Err(InvalidMessageError { .. })), "a missing message is refused: {refused:?}");
  spec.terminate();
}

// "send message from classic to typed" (`AdapterSpec.scala:277-283`)
#[test]
fn adapted_actors_send_message_from_classic_to_typed() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let typed_ref = spec.system_mut().spawn_anonymous(typed2(), &Props::empty());
  let classic_ref = spec.system_mut().actor_of(classic2(typed_ref, probe_ref));
  classic_ref.tell("send", classic_ref.no_sender());
  probe.expect_msg("ok");
  spec.terminate();
}

// "spawn typed child from classic parent" (`AdapterSpec.scala:285-291`)
#[test]
fn adapted_actors_spawn_typed_child_from_classic_parent() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let ign = spec.system_mut().spawn_anonymous(Behaviors::ignore::<Typed2Msg>(), &Props::empty());
  let classic_ref = spec.system_mut().actor_of(classic2(ign, probe_ref));
  classic_ref.tell("spawn", classic_ref.no_sender());
  probe.expect_msg("ok");
  spec.terminate();
}

// "actorOf typed child via Props from classic parent" (`AdapterSpec.scala:293-299`)
#[test]
fn adapted_actors_actor_of_typed_child_via_props_from_classic_parent() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let ign = spec.system_mut().spawn_anonymous(Behaviors::ignore::<Typed2Msg>(), &Props::empty());
  let classic_ref = spec.system_mut().actor_of(classic2(ign, probe_ref));
  classic_ref.tell("actorOf-props", classic_ref.no_sender());
  probe.expect_msg("ok");
  spec.terminate();
}

// "actorOf classic child from typed parent" (`AdapterSpec.scala:301-307`)
#[test]
fn adapted_actors_actor_of_classic_child_from_typed_parent() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let ignore = spec.system_mut().actor_of(classic_empty());
  let typed_ref = spec.system_mut().spawn_anonymous(typed1(ignore, probe_ref), &Props::empty());
  typed_ref.tell("actorOf");
  probe.expect_msg("ok");
  spec.terminate();
}

// "watch typed from classic" (`AdapterSpec.scala:309-316`)
#[test]
fn adapted_actors_watch_typed_from_classic() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let typed_ref = spec.system_mut().spawn_anonymous(typed2(), &Props::empty());
  let classic_ref = spec.system_mut().actor_of(classic2(typed_ref.clone(), probe_ref));
  classic_ref.tell("watch", classic_ref.no_sender());
  typed_ref.tell(Typed2Msg::StopIt);
  probe.expect_msg("terminated");
  spec.terminate();
}

// "watch classic from typed" (`AdapterSpec.scala:318-325`)
#[test]
fn adapted_actors_watch_classic_from_typed() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let classic_ref = spec.system_mut().actor_of(classic1());
  let typed_ref = spec.system_mut().spawn_anonymous(typed1(classic_ref.clone(), probe_ref), &Props::empty());
  typed_ref.tell("watch");
  classic_ref.tell(PoisonPill, classic_ref.no_sender());
  probe.expect_msg("terminated");
  spec.terminate();
}

// "supervise classic child from typed parent" (`AdapterSpec.scala:327-340`)
#[test]
fn adapted_actors_supervise_classic_child_from_typed_parent() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let ignore = spec.system_mut().actor_of(classic_empty());
  let typed_ref = spec.system_mut().spawn_anonymous(typed1(ignore, probe_ref), &Props::empty());
  // only stop supervisorStrategy
  let filter = EventFilter::of::<ThrowIt3>().with_occurrences(1);
  spec.intercept(&filter, |_| {
    typed_ref.tell("supervise-restart");
    probe.expect_msg("ok");
  });
  spec.terminate();
}

// "supervise classic child that throws in constructor from typed parent"
// (`AdapterSpec.scala:342-353`)
#[test]
fn adapted_actors_supervise_classic_child_that_throws_in_constructor_from_typed_parent() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let ignore = spec.system_mut().actor_of(classic_empty());
  let typed_ref = spec.system_mut().spawn_anonymous(typed1(ignore, probe_ref), &Props::empty());
  let filter = EventFilter::typed("ActorInitializationException").with_occurrences(1);
  spec.intercept(&filter, |_| {
    typed_ref.tell("supervise-start-fail");
    probe.expect_msg("terminated");
  });
  spec.terminate();
}

// "stop typed child from classic parent" (`AdapterSpec.scala:355-361`)
#[test]
fn adapted_actors_stop_typed_child_from_classic_parent() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let ignore = spec.system_mut().spawn_anonymous(Behaviors::ignore::<Typed2Msg>(), &Props::empty());
  let classic_ref = spec.system_mut().actor_of(classic2(ignore, probe_ref));
  classic_ref.tell("stop-child", classic_ref.no_sender());
  probe.expect_msg("terminated");
  spec.terminate();
}

// "stop classic child from typed parent" (`AdapterSpec.scala:363-369`)
#[test]
fn adapted_actors_stop_classic_child_from_typed_parent() {
  let mut spec = new_spec();
  let (mut probe, probe_ref) = new_probe(&mut spec);
  let ignore = spec.system_mut().actor_of(classic_empty());
  let typed_ref = spec.system_mut().spawn_anonymous(typed1(ignore, probe_ref), &Props::empty());
  typed_ref.tell("stop-child");
  probe.expect_msg("terminated");
  spec.terminate();
}

// "log exception if not by handled typed supervisor" (`AdapterSpec.scala:371-379`)
#[test]
fn adapted_actors_log_exception_if_not_handled_by_typed_supervisor() {
  let mut spec = new_spec();
  let throw_msg = "sad panda";
  let filter = EventFilter::error().with_message(throw_msg).with_occurrences(1);
  spec.intercept(&filter, |spec| {
    spec.system_mut().spawn_anonymous(unhappy_typed(throw_msg), &Props::empty());
  });
  spec.terminate();
}
