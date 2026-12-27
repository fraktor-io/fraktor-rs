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
// values of one type count as different messages (#1468).
//
// The original throws `IllegalStateException` in the watcher; the port
// panics there, and the watcher's supervisor sees a failure, as the default
// strategy restarts it. A restart keeps the registration, so stopping the
// watched actor afterwards shows which message stayed registered.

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
  Unwatch,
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
        | Command::Unwatch => {
          context.unwatch(&self.target);
        },
      }
      self.report.tell(Done, context.self_ref());
      return Ok(());
    }
    let notice = if message.is::<Terminated>() {
      Notice::Terminated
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
    let filter = EventFilter::error().pattern(NOT_OVERWRITTEN).with_occurrences(1);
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
