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

// The classic side of the watchWith cases of Pekko v2.0.0
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/WatchSpec.scala
// (:206-214, :241-250, :282-307, :336-370). The classic DeathWatchSpec has no
// case for a second watchWith, but the classic context runs the same
// `checkWatchingSame` (actor/dungeon/DeathWatch.scala:53-62, :126-131): the
// previous and the new termination message are compared with `!=`, so two
// values of one type count as different messages (#1468). A message whose type
// has no equality is the same only as itself (#2604).
//
// The original throws `IllegalStateException` in the watcher; the port
// panics there, and the watcher's supervisor sees a failure, as the default
// strategy restarts it. A restart keeps the registration, so stopping the
// watched actor afterwards shows which message stayed registered.

use core::any::type_name;
use std::io;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, PoisonPill, Props, Terminated};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::event_filter::EventFilter;
use fraktor_testkit::fraktorspec::FraktorSpec;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
const SYSTEM_NAME: &str = "WatchWithRedefinitionTest";
const NOT_OVERWRITTEN: &str = "termination message was not overwritten";

#[derive(Clone, Debug)]
enum Command {
  StartWatching,
  StartWatchingWith(String),
  StartWatchingWithAny(Message),
  Unwatch,
}

/// A termination message whose type has no `PartialEq`, because `io::Error` has
/// none.
struct DiskGone(io::Error);

impl DiskGone {
  fn new(text: &str) -> Self {
    Self(io::Error::other(text.to_owned()))
  }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Done;

/// What the watcher was told when the watched actor stopped.
#[derive(Clone, Debug, PartialEq)]
enum Notice {
  Terminated,
  Custom(String),
}

struct Watcher {
  target: ActorRef,
  report: ActorRef,
}

impl Actor for Watcher {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(command) = message.downcast_ref::<Command>() {
      match command {
        | Command::StartWatching => {
          context.watch(&self.target)?;
        },
        | Command::StartWatchingWith(notice) => {
          context.watch_with(&self.target, notice.clone())?;
        },
        | Command::StartWatchingWithAny(notice) => {
          context.watch_with_any(&self.target, notice.clone())?;
        },
        | Command::Unwatch => {
          context.unwatch(&self.target);
        },
      }
      self.report.tell(Done, context.self_ref());
      return Ok(());
    }
    let notice = if message.is::<Terminated>() {
      Notice::Terminated
    } else if let Some(DiskGone(error)) = message.downcast_ref::<DiskGone>() {
      Notice::Custom(error.to_string())
    } else {
      Notice::Custom(message.downcast_ref::<String>().cloned().expect("a custom termination message"))
    };
    self.report.tell(notice, context.self_ref());
    Ok(())
  }
}

struct Setup {
  spec: FraktorSpec,
  target: ActorRef,
  watcher: ActorRef,
}

impl Setup {
  fn new() -> Self {
    let mut spec = FraktorSpec::new(SYSTEM_NAME);
    let target = spec.system_mut().actor_of(Props::empty());
    let report = spec.test_actor();
    let watcher = spec.system_mut().actor_of(Props::new({
      let target = target.clone();
      move || Watcher { target: target.clone(), report: report.clone() }
    }));
    Self { spec, target, watcher }
  }

  fn command(&mut self, command: Command) {
    self.watcher.tell(command, self.spec.test_actor());
    assert_eq!(self.spec.expect_msg_type::<Done>(), Done);
  }

  /// Sends `command`, on which the watcher must fail with the text of the
  /// original's `IllegalStateException`. The failed command answers no
  /// `Done`.
  fn failing_command(&mut self, command: Command) {
    self.failing_command_with(command, EventFilter::error().pattern(NOT_OVERWRITTEN));
  }

  /// Sends `command`, on which the watcher must fail with exactly the text of
  /// `checkWatchingSame` (`DeathWatch.scala:126-132`) for `previous` and
  /// `requested`.
  fn not_overwritten(&mut self, command: Command, previous: &str, requested: &str) {
    let text = format!(
      "Watch({}, {}) {NOT_OVERWRITTEN} from [{previous}] to [{requested}]. If this was intended, unwatch first \
       before using `watch` / `watchWith` with another message.",
      self.watcher, self.target
    );
    self.failing_command_with(command, EventFilter::error().with_message(&text));
  }

  fn failing_command_with(&mut self, command: Command, filter: EventFilter) {
    let filter = filter.with_occurrences(1);
    let watcher = self.watcher.clone();
    self.spec.intercept(&filter, |spec| watcher.tell(command, spec.test_actor()));
  }

  fn expect_notice_on_stop(mut self, expected: Notice) {
    self.target.tell(PoisonPill, self.spec.test_actor());
    assert_eq!(self.spec.expect_msg_type::<Notice>(), expected);
    self.spec.terminate();
  }
}

fn first() -> Command {
  Command::StartWatchingWith(String::from("first"))
}

fn second() -> Command {
  Command::StartWatchingWith(String::from("second"))
}

// WatchSpec "allow idempotent invocations of watch".
#[test]
fn allow_idempotent_invocations_of_watch() {
  let mut setup = Setup::new();
  setup.command(Command::StartWatching);
  setup.command(Command::StartWatching);
  setup.expect_notice_on_stop(Notice::Terminated);
}

// WatchSpec "allow idempotent invocations of watchWith with matching msgs":
// an equal value of the same type is the same message.
#[test]
fn allow_idempotent_invocations_of_watch_with_with_matching_msgs() {
  let mut setup = Setup::new();
  setup.command(first());
  setup.command(first());
  setup.expect_notice_on_stop(Notice::Custom(String::from("first")));
}

// WatchSpec "allow watch message redefinition using unwatch".
#[test]
fn allow_watch_message_redefinition_using_unwatch() {
  let mut setup = Setup::new();
  setup.command(first());
  setup.command(Command::Unwatch);
  setup.command(second());
  setup.expect_notice_on_stop(Notice::Custom(String::from("second")));
}

// WatchSpec "fail when watchWitch is used after watchWith with different
// termination message": another value of the same type is another message
// (#1468), and the first one stays registered.
#[test]
fn fail_when_watch_with_is_used_after_watch_with_with_different_termination_message() {
  let mut setup = Setup::new();
  setup.command(first());
  setup.failing_command(second());
  setup.expect_notice_on_stop(Notice::Custom(String::from("first")));
}

// WatchSpec "fail when watch is used after watchWith on same subject".
#[test]
fn fail_when_watch_is_used_after_watch_with_on_same_subject() {
  let mut setup = Setup::new();
  setup.command(first());
  setup.failing_command(Command::StartWatching);
  setup.expect_notice_on_stop(Notice::Custom(String::from("first")));
}

// WatchSpec "fail when watchWith is used after watch on same subject".
#[test]
fn fail_when_watch_with_is_used_after_watch_on_same_subject() {
  let mut setup = Setup::new();
  setup.command(Command::StartWatching);
  setup.failing_command(first());
  setup.expect_notice_on_stop(Notice::Terminated);
}

/// Registers a new object of a type without `PartialEq`.
fn disk_gone(text: &str) -> Command {
  Command::StartWatchingWithAny(Message::new(DiskGone::new(text)))
}

fn some_disk_gone() -> String {
  format!("Some({})", type_name::<DiskGone>())
}

// `watchWith(subject, msg: Any)` takes a message of any class
// (`DeathWatch.scala:52-66`), so also one without an equality (#2604).
#[test]
fn get_notified_with_a_message_whose_type_has_no_equality() {
  let mut setup = Setup::new();
  setup.command(disk_gone("disk"));
  setup.expect_notice_on_stop(Notice::Custom(String::from("disk")));
}

// An object of a class without `equals` is equal only to itself, so another
// one fails the watcher although it holds the same (#2604).
#[test]
fn fail_when_watch_with_gets_another_object_whose_type_has_no_equality() {
  let mut setup = Setup::new();
  setup.command(disk_gone("disk"));
  setup.not_overwritten(disk_gone("disk"), &some_disk_gone(), &some_disk_gone());
  setup.expect_notice_on_stop(Notice::Custom(String::from("disk")));
}

// The same object is equal to itself (#2604).
#[test]
fn allow_idempotent_invocations_of_watch_with_with_one_object_whose_type_has_no_equality() {
  let mut setup = Setup::new();
  let same = disk_gone("disk");
  setup.command(same.clone());
  setup.command(same);
  setup.expect_notice_on_stop(Notice::Custom(String::from("disk")));
}

#[test]
fn fail_when_a_message_without_equality_meets_another_registration() {
  let mut setup = Setup::new();
  setup.command(disk_gone("disk"));
  setup.not_overwritten(Command::StartWatching, &some_disk_gone(), "None");
  setup.not_overwritten(second(), &some_disk_gone(), "Some(second)");
  setup.command(Command::Unwatch);
  setup.command(Command::StartWatching);
  setup.not_overwritten(disk_gone("disk"), "None", &some_disk_gone());
  setup.expect_notice_on_stop(Notice::Terminated);
}
