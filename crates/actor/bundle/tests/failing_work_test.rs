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

//! #4056: a task that fails on a dispatcher is logged once by `TaskInvocation.run`. When the
//! log handler throws on that, the throw ends the thread of the pool, and the handler of
//! uncaught failures logs it (`AbstractDispatcher.scala:58-64`, `ActorSystem.scala:875-880`).

use std::any;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;

use crate::support::{Allowed, InPlace, LogLine, Notifier, Question, SystemLog, Work};
use crate::support::{DISPATCHER, DISPATCHER_CLASS, INVOCATION, SYSTEM_CLASS};

const EVERYTHING: Allowed = Allowed { errors: true, warnings: true, infos: true };
const NOTHING: Allowed = Allowed { errors: false, warnings: false, infos: false };

const TEXT: &str = "the log handler failed";

/// The line of the thread whose name begins with `pool`, without the number of the thread.
fn uncaught(pool: &str) -> LogLine {
  LogLine {
    level: LogLevel::Error,
    source: SystemLog::source(),
    class: SYSTEM_CLASS,
    message: format!("Uncaught error from thread [SystemLog-{pool}-N]"),
    cause: Some((any::type_name::<&'static str>().to_owned(), Some(TEXT.to_owned()))),
  }
}

/// The question for the line of an uncaught error.
fn question() -> Question {
  Question { level: LogLevel::Error, source: SystemLog::source(), class: None }
}

fn without_the_number(mut line: LogLine) -> LogLine {
  if let Some((start, number)) = line.message.rsplit_once('-') {
    assert!(number.trim_end_matches(']').parse::<usize>().is_ok(), "{}", line.message);
    line.message = format!("{start}-N]");
  }
  line
}

#[test]
fn a_throw_of_the_log_handler_ends_the_thread_and_the_system_logs_it_once() {
  let log = SystemLog::start(EVERYTHING, false);
  for (work, pool, text) in [
    (Work::ThreadPoolTask, "pool", "the task failed"),
    (Work::ForkJoinTask, "fork-join", "the task failed"),
    (Work::PinnedTask, "pinned", "the task failed"),
    (Work::AffinityTask, "affinity", "the task failed"),
    (Work::RepeatingRound, "pool", "the round failed"),
    (Work::BreakerListener, "pool", "the listener failed"),
  ] {
    log.fail_work(work, true);

    let lines = <[LogLine; 2]>::try_from(log.take_lines()).unwrap_or_else(|lines| panic!("{work:?}: {lines:?}"));
    let [invocation, ended] = lines;
    assert_eq!((invocation.source.as_str(), invocation.class), (INVOCATION, DISPATCHER_CLASS), "{work:?}");
    assert_eq!(invocation.message, text, "{work:?}");
    assert_eq!(without_the_number(ended), uncaught(pool), "{work:?}");
    assert_eq!(log.take_asked(), [question()], "{work:?}");
  }
}

#[test]
fn the_end_of_a_thread_asks_the_filter_and_the_failure_of_its_task_does_not() {
  let log = SystemLog::start(NOTHING, false);
  for work in [Work::ThreadPoolTask, Work::ForkJoinTask, Work::PinnedTask, Work::AffinityTask] {
    log.fail_work(work, true);

    let sources: Vec<_> = log.take_lines().into_iter().map(|line| line.source).collect();
    assert_eq!(sources, [INVOCATION], "{work:?}");
    assert_eq!(log.take_asked(), [question()], "{work:?}");
  }
}

/// `CircuitBreaker.scala:674-723`, `:786-795`, `:814-853`.
#[test]
fn a_listener_that_the_executor_does_not_take_is_logged_by_the_task_that_notifies() {
  let log = SystemLog::start(EVERYTHING, false);
  for (by, source) in [
    (Notifier::Fail, None),
    (Notifier::Succeed, None),
    (Notifier::RefusedCall, None),
    (Notifier::ResetTimer, Some(INVOCATION)),
    (Notifier::UntimedCall, Some(DISPATCHER)),
    (Notifier::TimedCall, None),
  ] {
    let deed = log.refuse_listener(by);

    let sources: Vec<_> = log.take_lines().into_iter().map(|line| line.source).collect();
    assert_eq!(sources, source.into_iter().collect::<Vec<_>>(), "{by:?}");
    let is_by_hand = matches!(by, Notifier::Fail | Notifier::Succeed | Notifier::RefusedCall);
    assert_eq!((deed.offered, deed.is_told), (1, is_by_hand), "{by:?}");
  }
}

/// `ExecutionContext.parasitic` has a reporter of its own, and the caller hears of nothing either
/// (`LightArrayRevolverScheduler.scala:223-227`, `CircuitBreaker.scala:786-795`).
#[test]
fn work_that_fails_on_the_thread_of_its_caller_is_not_in_the_log() {
  let log = SystemLog::start(EVERYTHING, false);
  for (work, rounds, offered) in [(InPlace::Round, 1, 0), (InPlace::Listener, 0, 2)] {
    let deed = log.fail_in_place(work);

    assert_eq!((deed.rounds, deed.offered, deed.is_told), (rounds, offered, false), "{work:?}");
    assert_eq!((log.take_lines(), log.take_asked()), (Vec::new(), Vec::new()), "{work:?}");
  }
}
