// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ported from Pekko's `WatchSpec` (v2.0.0,
//! `actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala`).
//!
//! The original wraps each watcher in `Behaviors.supervise(..)
//! .onFailure[Throwable](SupervisorStrategy.stop)`, which is what a typed
//! parent does to a failing child anyway; the port spawns the watcher as it
//! is, and the test kit's guardian stops it when it fails.
//!
//! `CustomTerminationMessage` and `CustomTerminationMessage2` are two values
//! of one enum here, so a second `watch_with` that compared the messages by
//! type alone would take them for the same message (#1468); Pekko compares
//! them with `!=` (`DeathWatch.scala:126-131`).
//!
//! The three "fail when" cases expect the text of the original's
//! `IllegalStateException` in the log through `LoggingTestKit`, and check
//! that the watcher stops, as the original's `expectStopped()` does. The text
//! names the registered and the new message by the type of the actor's
//! messages, as `toString` names a case object (#1574).
//!
//! All twelve cases of `WatchSpec` are ported here. The last cases use a message
//! type without `PartialEq`, as Pekko's `watchWith` takes any message (#2604).

use core::{any::type_name, convert::Infallible};
use std::{io, panic::panic_any, sync::Arc};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, setup::ActorSystemSetup, supervision::FailureDescriptions},
  message::Message as SharedMessage,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors, ChildFailed, DeathPactError, Signal, SupervisorStrategy, Terminated},
};
use fraktor_testkit_typed::{
  actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, test_probe::TestProbe, TestError,
};

const SYSTEM_NAME: &str = "WatchSpec";

const NOT_OVERWRITTEN: &str = "termination message was not overwritten";

#[derive(Clone, Copy, Debug, PartialEq)]
struct Stop;

fn terminator_behavior() -> Behavior<Stop> {
  Behaviors::receive(|_, Stop| Behaviors::stopped())
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum CustomTerminationMessage {
  CustomTerminationMessage,
  CustomTerminationMessage2,
}

#[derive(Clone, Debug, PartialEq)]
enum Message {
  Custom(CustomTerminationMessage),
  StartWatching(ActorRef<Stop>),
  StartWatchingWith(ActorRef<Stop>, CustomTerminationMessage),
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Done;

/// The original's `WatchSetup`, with `receivedTerminationSignal` as a probe.
struct WatchSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watch_probe: TestProbe<Done>,
  received_termination_signal: TestProbe<ActorRef<Infallible>>,
  watcher: ActorRef<ActorRef<Stop>>,
}

impl WatchSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let watch_probe = kit.create_test_probe::<Done>();
    let received_termination_signal = kit.create_test_probe::<ActorRef<Infallible>>();
    let done = watch_probe.actor_ref().clone();
    let signalled = received_termination_signal.actor_ref().clone();
    let watcher = kit.spawn(Behaviors::receive_with_signal(
      move |context, watchee: ActorRef<Stop>| {
        context.watch(&watchee);
        done.tell(Done);
        Behaviors::same()
      },
      move |_, signal| match signal {
        | Signal::Terminated(terminated) => {
          signalled.tell(terminated.actor_ref().clone());
          Behaviors::stopped()
        },
        | _ => Behaviors::unhandled(),
      },
    ));
    Self { kit, terminator, watch_probe, received_termination_signal, watcher }
  }
}

/// The original's `WatchWithSetup`, with `receivedTerminationSignal` as a
/// probe.
struct WatchWithSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watch_probe: TestProbe<Done>,
  received_termination_signal: TestProbe<Message>,
  watcher: ActorRef<Message>,
}

impl WatchWithSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let watch_probe = kit.create_test_probe::<Done>();
    let received_termination_signal = kit.create_test_probe::<Message>();
    let done = watch_probe.actor_ref().clone();
    let signalled = received_termination_signal.actor_ref().clone();
    let watcher = kit.spawn(Behaviors::receive(move |context, message: Message| match message {
      | Message::StartWatchingWith(watchee, message) => {
        context.watch_with(&watchee, Message::Custom(message));
        done.tell(Done);
        Behaviors::same()
      },
      | message => {
        signalled.tell(message);
        Behaviors::stopped()
      },
    }));
    Self { kit, terminator, watch_probe, received_termination_signal, watcher }
  }
}

/// The watcher of the "redefinition" cases: it unwatches before each
/// `watch_with`, and `with_watch` adds the plain `StartWatching` of "allow
/// watch message definition after watch using unwatch".
fn unwatching_watcher(kit: &ActorTestKit, done: ActorRef<Done>, signalled: ActorRef<Message>) -> ActorRef<Message> {
  kit.spawn(Behaviors::receive(move |context, message: Message| match message {
    | Message::StartWatching(watchee) => {
      context.watch(&watchee);
      Behaviors::same()
    },
    | Message::StartWatchingWith(watchee, message) => {
      context.unwatch(&watchee);
      context.watch_with(&watchee, Message::Custom(message));
      done.tell(Done);
      Behaviors::same()
    },
    | message => {
      signalled.tell(message);
      Behaviors::stopped()
    },
  }))
}

/// The original's `ErrorTestSetup`.
struct ErrorTestSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  watcher: ActorRef<Message>,
  stop_probe: TestProbe<Done>,
}

impl ErrorTestSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let stop_probe = kit.create_test_probe::<Done>();
    let watcher = kit.spawn(Behaviors::receive_with_signal(
      |context, message: Message| match message {
        | Message::StartWatchingWith(watchee, message) => {
          context.watch_with(&watchee, Message::Custom(message));
          Behaviors::same()
        },
        | Message::StartWatching(watchee) => {
          context.watch(&watchee);
          Behaviors::same()
        },
        | Message::Custom(_) => Behaviors::stopped(),
      },
      |_, signal| match signal {
        | Signal::PostStop => Behaviors::stopped(),
        | _ => Behaviors::unhandled(),
      },
    ));
    Self { kit, terminator, watcher, stop_probe }
  }

  fn expect_stopped(&self) {
    self.stop_probe.expect_terminated(&self.watcher);
  }

  /// Expects the failure whose text renders the registered and the new
  /// message as `from` and `to`, while `code` runs.
  fn expect_not_overwritten(&self, from: &str, to: &str, code: impl FnOnce()) {
    let expected = format!("{NOT_OVERWRITTEN} from [{from}] to [{to}]");
    LoggingTestKit::error(expected).expect(self.kit.system(), code);
  }
}

fn some_message() -> String {
  format!("Some({})", type_name::<Message>())
}

use CustomTerminationMessage::{CustomTerminationMessage as Custom1, CustomTerminationMessage2 as Custom2};

// "get notified of graceful actor termination"
#[test]
fn get_notified_of_graceful_actor_termination() {
  let setup = WatchSetup::new();
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  let termination = setup.received_termination_signal.receive_message();
  assert_eq!(termination, setup.terminator);
  drop(setup.kit);
}

#[derive(Clone, Debug, PartialEq)]
enum ChildFailureObservation {
  ChildHasFailed(ChildFailed),
  HasTerminated(Terminated),
}

fn spawn_parent_watching_child(
  kit: &ActorTestKit,
  parent_name: &str,
  child_behavior: Behavior<String>,
  observed: ActorRef<ChildFailureObservation>,
) -> ActorRef<String> {
  kit.spawn_named(
    Behaviors::setup::<String, _>(move |context| {
      let child = context.spawn(child_behavior.clone(), "child");
      context.watch(&child);
      let observed = observed.clone();
      Behaviors::receive_with_signal(
        move |_, message: String| {
          child.tell(message);
          Behaviors::same()
        },
        move |_, signal| match signal {
          | Signal::ChildFailed(failed) => {
            observed.tell(ChildFailureObservation::ChildHasFailed(failed.clone()));
            Behaviors::same()
          },
          | Signal::Terminated(terminated) => {
            observed.tell(ChildFailureObservation::HasTerminated(terminated.clone()));
            Behaviors::same()
          },
          | _ => Behaviors::unhandled(),
        },
      )
    }),
    parent_name,
  )
}

fn child_failure_kit() -> ActorTestKit {
  let descriptions = FailureDescriptions::empty().with::<Arc<TestError>>();
  ActorTestKit::with_setup(SYSTEM_NAME, ActorSystemSetup::empty().with_setup(descriptions))
}

fn assert_child_failed_boom(observation: ChildFailureObservation, expected: &Arc<TestError>) {
  match observation {
    | ChildFailureObservation::ChildHasFailed(failed) => {
      let cause = failed.cause();
      assert_eq!(cause.message(), Some("boom"));
      assert_eq!(cause.with_ref::<Arc<TestError>, _>(|actual| Arc::ptr_eq(actual, expected)).unwrap(), Some(true));
    },
    | ChildFailureObservation::HasTerminated(terminated) => {
      panic!("expected ChildFailed, got plain Terminated({terminated:?})")
    },
  }
}

// "notify a parent of child termination because of failure"
#[test]
fn notify_a_parent_of_child_termination_because_of_failure() {
  let kit = child_failure_kit();
  let probe = kit.create_test_probe::<ChildFailureObservation>();
  let expected = Arc::new(TestError::new("boom"));
  let thrown = Arc::clone(&expected);
  let child = Behaviors::receive::<String, _>(move |_, _| panic_any(Arc::clone(&thrown)));
  let parent = spawn_parent_watching_child(&kit, "supervised-child-parent", child, probe.actor_ref().clone());
  LoggingTestKit::error_cause::<Arc<TestError>>().expect(kit.system(), || parent.tell(String::from("boom")));
  assert_child_failed_boom(probe.receive_message(), &expected);
}

// "notify a parent of child termination because of failure with a supervisor"
#[test]
fn notify_a_parent_of_child_termination_because_of_failure_with_a_supervisor() {
  let kit = child_failure_kit();
  let probe = kit.create_test_probe::<ChildFailureObservation>();
  let expected = Arc::new(TestError::new("boom"));
  let thrown = Arc::clone(&expected);
  let child = Behaviors::supervise(Behaviors::receive::<String, _>(move |_, _| {
    panic_any(Arc::clone(&thrown));
  }))
  .on_failure_any(SupervisorStrategy::stop());
  let parent = spawn_parent_watching_child(&kit, "parent", child, probe.actor_ref().clone());
  LoggingTestKit::error_cause::<Arc<TestError>>().expect(kit.system(), || parent.tell(String::from("boom")));
  assert_child_failed_boom(probe.receive_message(), &expected);
}

// "fail the actor itself with DeathPact if it does not accept Terminated"
#[test]
fn fail_the_actor_itself_with_death_pact_if_it_does_not_accept_terminated() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let probe = kit.create_test_probe::<Terminated>();
  let observed = probe.actor_ref().clone();
  let grosso_bosso = kit.spawn_named(
    Behaviors::setup::<String, _>(move |context| {
      let middle_management = context.spawn(
        Behaviors::setup::<String, _>(|context| {
          let joe = context.spawn(Behaviors::receive::<String, _>(|_, _| panic_any(TestError::new("boom"))), "joe");
          context.watch(&joe);
          Behaviors::receive(move |_, message: String| {
            joe.tell(message);
            Behaviors::same()
          })
        }),
        "middle-management",
      );
      context.watch(&middle_management);
      let observed = observed.clone();
      Behaviors::receive_with_signal(
        move |_, message: String| {
          middle_management.tell(message);
          Behaviors::same()
        },
        move |_, signal| match signal.terminated() {
          | Some(terminated) => {
            observed.tell(terminated.clone());
            Behaviors::stopped()
          },
          | None => Behaviors::unhandled(),
        },
      )
    }),
    "grosso-bosso",
  );
  LoggingTestKit::error_cause::<TestError>().expect(kit.system(), || {
    LoggingTestKit::error_cause::<DeathPactError>().expect(kit.system(), || grosso_bosso.tell(String::from("boom")));
  });
  let _failed = probe.receive_message();
}

// "allow idempotent invocations of watch"
#[test]
fn allow_idempotent_invocations_of_watch() {
  let setup = WatchSetup::new();
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(Done);
  // shouldn't fail when watched twice
  setup.watcher.tell(setup.terminator.clone());
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  let termination = setup.received_termination_signal.receive_message();
  assert_eq!(termination, setup.terminator);
  drop(setup.kit);
}

// "get notified of actor termination with a custom message"
#[test]
fn get_notified_of_actor_termination_with_a_custom_message() {
  let setup = WatchWithSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  setup.received_termination_signal.expect_message(Message::Custom(Custom1));
  drop(setup.kit);
}

// "allow idempotent invocations of watchWith with matching msgs"
#[test]
fn allow_idempotent_invocations_of_watch_with_with_matching_msgs() {
  let setup = WatchWithSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(Done);
  // shouldn't fail when watchWith'd twice
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.watch_probe.expect_message(Done);
  setup.terminator.tell(Stop);
  setup.received_termination_signal.expect_message(Message::Custom(Custom1));
  drop(setup.kit);
}

// "allow watch message definition after watch using unwatch"
#[test]
fn allow_watch_message_definition_after_watch_using_unwatch() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let terminator = kit.spawn(terminator_behavior());
  let received_termination_signal = kit.create_test_probe::<Message>();
  let watch_probe = kit.create_test_probe::<Done>();
  let watcher =
    unwatching_watcher(&kit, watch_probe.actor_ref().clone(), received_termination_signal.actor_ref().clone());

  watcher.tell(Message::StartWatching(terminator.clone()));
  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom1));
  watch_probe.expect_message(Done);
  terminator.tell(Stop);
  received_termination_signal.expect_message(Message::Custom(Custom1));
}

// "allow watch message redefinition using unwatch"
#[test]
fn allow_watch_message_redefinition_using_unwatch() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let terminator = kit.spawn(terminator_behavior());
  let received_termination_signal = kit.create_test_probe::<Message>();
  let watch_probe = kit.create_test_probe::<Done>();
  let watcher =
    unwatching_watcher(&kit, watch_probe.actor_ref().clone(), received_termination_signal.actor_ref().clone());

  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom1));
  watcher.tell(Message::StartWatchingWith(terminator.clone(), Custom2));
  watch_probe.expect_message(Done);
  watch_probe.expect_message(Done);
  terminator.tell(Stop);
  received_termination_signal.expect_message(Message::Custom(Custom2));
}

// "fail when watch is used after watchWith on same subject"
#[test]
fn fail_when_watch_is_used_after_watch_with_on_same_subject() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.expect_not_overwritten(&some_message(), "None", || {
    setup.watcher.tell(Message::StartWatching(setup.terminator.clone()));
  });
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

// "fail when watchWitch is used after watchWith with different termination
// message"
#[test]
fn fail_when_watch_with_is_used_after_watch_with_with_different_termination_message() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  setup.expect_not_overwritten(&some_message(), &some_message(), || {
    setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom2));
  });
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

// `watch_with_debug` renders the values, as Pekko prints a message with a
// `toString` of its own.
#[test]
fn watch_with_debug_renders_the_values_of_both_messages() {
  let kit = ActorTestKit::new(SYSTEM_NAME);
  let terminator = kit.spawn(terminator_behavior());
  let stopped = kit.create_test_probe::<Done>();
  let watchee = terminator;
  let watcher = kit.spawn(Behaviors::receive(move |context, message: CustomTerminationMessage| {
    context.watch_with_debug(&watchee, message);
    Behaviors::same()
  }));
  watcher.tell(Custom1);
  watcher.tell(Custom1);
  let text = format!("{NOT_OVERWRITTEN} from [Some(CustomTerminationMessage)] to [Some(CustomTerminationMessage2)]");
  LoggingTestKit::error(text).expect(kit.system(), || watcher.tell(Custom2));
  stopped.expect_terminated(&watcher);
}

// "fail when watchWith is used after watch on same subject"
#[test]
fn fail_when_watch_with_is_used_after_watch_on_same_subject() {
  let setup = ErrorTestSetup::new();
  setup.watcher.tell(Message::StartWatching(setup.terminator.clone()));
  setup.expect_not_overwritten("None", &some_message(), || {
    setup.watcher.tell(Message::StartWatchingWith(setup.terminator.clone(), Custom1));
  });
  // supervisor should have stopped the actor
  setup.expect_stopped();
  drop(setup.kit);
}

/// The messages of an actor whose type has no `PartialEq`, because `io::Error`
/// has none.
enum DiskMessage {
  Gone(io::Error),
  StartWatching(ActorRef<Stop>),
  StartWatchingWith(ActorRef<Stop>, &'static str),
  Unwatch(ActorRef<Stop>),
}

/// Watches as the watcher of [`WatchWithSetup`] does, and tells the text of the
/// error it gets.
fn disk_watcher(signalled: ActorRef<String>) -> Behavior<DiskMessage> {
  Behaviors::receive(move |context, message| match message {
    | DiskMessage::StartWatchingWith(watchee, text) => {
      context.watch_with_any(&watchee, DiskMessage::Gone(io::Error::other(text)));
      Behaviors::same()
    },
    | DiskMessage::StartWatching(watchee) => {
      context.watch(&watchee);
      Behaviors::same()
    },
    | DiskMessage::Unwatch(watchee) => {
      context.unwatch(&watchee);
      Behaviors::same()
    },
    | DiskMessage::Gone(error) => {
      signalled.tell(error.to_string());
      Behaviors::stopped()
    },
  })
}

struct DiskSetup {
  kit: ActorTestKit,
  terminator: ActorRef<Stop>,
  signalled: TestProbe<String>,
  watcher: ActorRef<DiskMessage>,
}

impl DiskSetup {
  fn new() -> Self {
    let kit = ActorTestKit::new(SYSTEM_NAME);
    let terminator = kit.spawn(terminator_behavior());
    let signalled = kit.create_test_probe::<String>();
    let watcher = kit.spawn(disk_watcher(signalled.actor_ref().clone()));
    Self { kit, terminator, signalled, watcher }
  }

  /// Sends `message`, on which the watcher must stop with exactly the text of
  /// `checkWatchingSame` (`DeathWatch.scala:126-132`).
  fn fails_with(self, message: DiskMessage, from: &str, to: &str) {
    let (watcher, target) = (classic(&self.watcher), classic(&self.terminator));
    let expected = format!(
      "Watch({watcher}, {target}) {NOT_OVERWRITTEN} from [{from}] to [{to}]. If this was intended, unwatch first \
       before using `watch` / `watchWith` with another message."
    );
    LoggingTestKit::error(expected).expect(self.kit.system(), || self.watcher.tell(message));
    self.signalled.expect_terminated(&self.watcher);
  }
}

fn classic<T: 'static>(typed: &ActorRef<T>) -> ClassicActorRef {
  typed.to_classic().expect("an actor of the test kit has a classic reference")
}

fn some_disk_message() -> String {
  format!("Some({})", type_name::<DiskMessage>())
}

#[test]
fn get_notified_with_a_message_whose_type_has_no_equality() {
  let setup = DiskSetup::new();
  setup.watcher.tell(DiskMessage::StartWatchingWith(setup.terminator.clone(), "disk"));
  setup.terminator.tell(Stop);
  assert_eq!(setup.signalled.receive_message(), "disk");
}

// An object of a class without `equals` is equal only to itself, so another
// one fails the watcher although it holds the same.
#[test]
fn fail_when_watch_with_any_gets_another_message() {
  let setup = DiskSetup::new();
  setup.watcher.tell(DiskMessage::StartWatchingWith(setup.terminator.clone(), "disk"));
  let again = DiskMessage::StartWatchingWith(setup.terminator.clone(), "disk");
  setup.fails_with(again, &some_disk_message(), &some_disk_message());
}

#[test]
fn fail_when_watch_is_used_after_watch_with_any() {
  let setup = DiskSetup::new();
  setup.watcher.tell(DiskMessage::StartWatchingWith(setup.terminator.clone(), "disk"));
  let plain = DiskMessage::StartWatching(setup.terminator.clone());
  setup.fails_with(plain, &some_disk_message(), "None");
}

#[test]
fn allow_redefinition_of_a_message_whose_type_has_no_equality_using_unwatch() {
  let setup = DiskSetup::new();
  setup.watcher.tell(DiskMessage::StartWatchingWith(setup.terminator.clone(), "first"));
  setup.watcher.tell(DiskMessage::Unwatch(setup.terminator.clone()));
  setup.watcher.tell(DiskMessage::StartWatchingWith(setup.terminator.clone(), "second"));
  setup.terminator.tell(Stop);
  assert_eq!(setup.signalled.receive_message(), "second");
}

// The behavior of another message type hands the kernel the message of the
// behavior inside it.
#[test]
fn watch_with_any_below_a_transformer_names_and_delivers_the_inner_message() {
  let DiskSetup { kit, terminator, signalled, .. } = DiskSetup::new();
  let below = || {
    let inner = disk_watcher(signalled.actor_ref().clone());
    kit.spawn(inner.transform_messages(|(message,): (DiskMessage,)| Some(message)))
  };
  let (failing, notified) = (below(), below());
  failing.tell((DiskMessage::StartWatchingWith(terminator.clone(), "disk"),));
  let text = format!("{NOT_OVERWRITTEN} from [{0}] to [{0}]", some_disk_message());
  LoggingTestKit::error(text).expect(kit.system(), || {
    failing.tell((DiskMessage::StartWatchingWith(terminator.clone(), "disk"),));
  });
  signalled.expect_terminated(&failing);
  notified.tell((DiskMessage::StartWatchingWith(terminator.clone(), "disk"),));
  terminator.tell(Stop);
  assert_eq!(signalled.receive_message(), "disk");
}

/// Asks a watcher of shared messages to register `notice` for `target`.
struct WatchWithShared {
  target: ActorRef<Stop>,
  notice: SharedMessage,
}

/// A watcher whose message type is the shared message of the kernel. Clones of
/// one are handles of one object, as references are on the JVM.
fn shared_watcher(signalled: ActorRef<String>) -> Behavior<SharedMessage> {
  Behaviors::receive(move |context, message: SharedMessage| {
    if let Some(WatchWithShared { target, notice }) = message.downcast_ref() {
      context.watch_with_any(target, notice.clone());
      return Behaviors::same();
    }
    signalled.tell(message.downcast_ref::<io::Error>().expect("the registered message").to_string());
    Behaviors::stopped()
  })
}

/// Registers one object twice, which changes nothing, and then another object
/// that holds the same, which fails the watcher. A second watcher shows that
/// the object registered twice arrives once.
fn shared_message_is_the_same_only_as_itself(spawn: fn(&ActorTestKit, Behavior<SharedMessage>) -> Watch) {
  let DiskSetup { kit, terminator, signalled, .. } = DiskSetup::new();
  let gone = || SharedMessage::new(io::Error::other("disk"));
  let request = |notice: &SharedMessage| WatchWithShared { target: terminator.clone(), notice: notice.clone() };
  let start = || spawn(&kit, shared_watcher(signalled.actor_ref().clone()));
  let (same, other) = (gone(), gone());
  let (failing, notified) = (start(), start());
  for watch in [&failing, &notified] {
    watch(request(&same));
    watch(request(&same));
  }
  let text = format!("{NOT_OVERWRITTEN} from [Some({0})] to [Some({0})]", type_name::<io::Error>());
  LoggingTestKit::error(text).expect(kit.system(), || failing(request(&other)));
  terminator.tell(Stop);
  assert_eq!(signalled.receive_message(), "disk");
  signalled.expect_no_message();
}

/// Sends a request to one watcher.
type Watch = Box<dyn Fn(WatchWithShared)>;

// `ActorContextAdapter.scala:118-121` hands the message to the classic
// context, which compares it with `!=` (`DeathWatch.scala:126-132`): the same
// object is equal to itself (#2604).
#[test]
fn allow_idempotent_invocations_of_watch_with_any_with_one_shared_message() {
  shared_message_is_the_same_only_as_itself(|kit, watcher| {
    let requests = kit.create_test_probe::<ActorRef<WatchWithShared>>();
    let ready = requests.actor_ref().clone();
    drop(kit.spawn(Behaviors::setup(move |context| {
      ready.tell(context.message_adapter(SharedMessage::new::<WatchWithShared>));
      watcher.clone()
    })));
    let watcher = requests.receive_message();
    Box::new(move |request| watcher.tell(request))
  });
}

// The behavior of another message type keeps the identity as well.
#[test]
fn allow_idempotent_invocations_of_watch_with_any_with_one_shared_message_below_a_transformer() {
  shared_message_is_the_same_only_as_itself(|kit, watcher| {
    let watcher = kit.spawn(watcher.transform_messages(|(message,): (SharedMessage,)| Some(message)));
    Box::new(move |request| watcher.tell((SharedMessage::new(request),)))
  });
}
