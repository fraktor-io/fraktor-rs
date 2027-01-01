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

use super::*;
use crate::kernel::tests::dilated;

#[cfg(test)]
use std::{sync::mpsc, thread};

use crate::kernel::actor::actor_system::WeakActorSystem;
use crate::kernel::actor::logging::{LogEvent, LogLevel};
use crate::kernel::event::EventClass;

use crate::kernel::actor::supervision::RestartWindow;
use core::any::Any;
#[derive(Default)]
struct ProviderTrace {
  messages: Mutex<Vec<Option<String>>>,
  /// The messages of the causes.
  causes: Mutex<Vec<Option<String>>>,
  on_first: Option<Box<dyn Fn() + Send + Sync>>,
}

impl EventSink for ProviderTrace {
  fn publish(&self, event: &dyn LogEvent) {
    if event.log_source() != "LocalActorRefProvider" {
      return;
    }
    self.causes.lock().unwrap().push(event.cause_message().map(String::from));
    let first = {
      let mut messages = self.messages.lock().unwrap();
      messages.push(event.message().map(String::from));
      messages.len() == 1
    };
    if first {
      if let Some(on_first) = &self.on_first {
        on_first();
      }
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

fn failure(child: &ActorRef, message: &str, payload: Option<ErrorCause>) -> Box<Failure> {
  Box::new(Failure {
    child: child.clone(),
    kind: FailureKind::MessageHandling,
    cause_name: "EscalationProbe",
    cause_type: "EscalationProbe",
    message: Some(message.to_string()),
    causes: DropBoth::new(payload, None),
    original_actor: Some(child.path()),
    initialization_path: None,
    escalation: true,
  })
}

/// An event stream for errors, whose level the log of the provider asks. An executor of a test has none.
pub(super) fn error_stream(executor: &Executor, handle: &Arc<Executor>) -> EventStream {
  let stream = EventStream::new(
    WeakActorSystem::new(
      "DeathWatch".to_string(),
      Arc::downgrade(handle),
      Arc::downgrade(&executor.boundary),
      executor.dead_letters_weak(),
      executor.scheduler_weak(),
      executor.default_task_executor_weak(),
    ),
    false,
  );
  stream.set_log_level(LogLevel::Error);
  stream
}

/// Has the executor write its errors to `trace`.
fn trace_errors(executor: &Executor, trace: &Arc<ProviderTrace>) {
  executor.set_event_stream(error_stream(executor, &Arc::new(Executor { shared: executor.shared.clone() })));
  executor.set_event_sink(Arc::<ProviderTrace>::clone(trace));
}

fn drain_shutdown(executor: &Executor) {
  Executor::lend(executor, |executor| executor.run_until_idle());
}

/// A failure of `/system` ends the system normally. A failure of `/` that comes
/// before the end keeps the termination open for good, and the first one alone is
/// logged (`ActorRefProvider.scala:483-488`).
#[test]
fn non_user_guardian_failure_system_then_root_leaves_the_termination_open() {
  let executor = death_watch_executor();
  let trace = Arc::new(ProviderTrace::default());
  trace_errors(&executor, &trace);
  let system_child = executor
    .try_spawn_child_from_weak(
      &executor.system_guardian,
      Props::new(|| Guardian),
      Some("stopping"),
      SupervisorStrategy::default_strategy(),
    )
    .unwrap();
  let root_child = executor
    .try_spawn_child_from_weak(
      &executor.root_guardian,
      Props::new(|| Guardian),
      Some("root-child"),
      SupervisorStrategy::default_strategy(),
    )
    .unwrap();
  executor.run_until_idle();
  let completions = Arc::new(AtomicUsize::new(0));
  let count = completions.clone();
  assert!(executor
    .register_system_termination(move || {
      count.fetch_add(1, Ordering::Relaxed);
    })
    .is_ok());
  let future = executor.termination_future();

  executor.send_system_message(
    &executor.root_guardian,
    SystemMessage::failed(failure(&executor.system_guardian, "system first", None)),
  );
  // Process `/` handling `/system`'s failure before `/system` finishes stopping.
  let root_turn = ManualExecutor::pop(&executor.manual).expect("/ has a Failed run queued");
  run_popped_task(&executor, root_turn);
  assert!(!executor.bubble_walker.has_failed());
  assert!(!executor.guardian_is_down(&executor.root_guardian));
  assert!(!executor.is_actor_terminated(&system_child));
  assert!(future.result().is_none());

  let mut root_failure = failure(&executor.root_guardian, "root cause", None);
  root_failure.original_actor = Some(root_child.path());
  executor.send_system_message(&executor.root_guardian_parent, SystemMessage::failed(root_failure));
  assert!(executor.bubble_walker.has_failed());
  executor.send_system_message(
    &executor.root_guardian_parent,
    SystemMessage::failed(failure(&executor.root_guardian, "too late", None)),
  );
  drain_shutdown(&executor);
  let late = executor.termination_future();
  assert!(future.result().is_none() && late.result().is_none());
  assert_eq!(completions.load(Ordering::Relaxed), 0);
  assert!(!executor.is_terminated());
  assert!(executor.is_actor_terminated(&system_child));
  assert!(executor.is_actor_terminated(&root_child));
  let messages = trace.messages.lock().unwrap();
  assert_eq!(messages.len(), 2);
  assert_eq!(messages[0].as_deref(), Some("guardian failed, shutting down system"));
  assert!(messages[1].as_deref().is_some_and(|text| text.contains("failed, shutting down!")));
  assert!(trace.causes.lock().unwrap()[1].as_deref().is_some_and(|cause| cause.ends_with("root cause")));
}

fn assert_reentry_is_claimed(under_system: bool) {
  let executor = death_watch_executor();
  let (parent, failed_child) = if under_system {
    (executor.root_guardian.clone(), executor.system_guardian.clone())
  } else {
    (executor.root_guardian_parent.clone(), executor.root_guardian.clone())
  };
  let shared = Arc::downgrade(&executor.shared);
  let nested_parent = parent.clone();
  let nested_child = failed_child.clone();
  let trace = Arc::new(ProviderTrace {
    on_first: Some(Box::new(move || {
      let tables = shared.upgrade().unwrap();
      tables.send_system_message(&nested_parent, SystemMessage::failed(failure(&nested_child, "reentry", None)));
    })),
    ..ProviderTrace::default()
  });
  trace_errors(&executor, &trace);

  executor.send_system_message(&parent, SystemMessage::failed(failure(&failed_child, "selected", None)));
  drain_shutdown(&executor);
  assert_eq!(trace.messages.lock().unwrap().len(), 1, "the upper failure was already claimed before publishing");
  assert_eq!(executor.termination_future().is_completed(), under_system);
}

#[test]
fn non_user_guardian_failure_system_blocks_notification_reentry() {
  assert_reentry_is_claimed(true);
}

#[test]
fn non_user_guardian_failure_root_blocks_notification_reentry() {
  assert_reentry_is_claimed(false);
}

#[test]
fn non_user_guardian_failure_root_blocks_a_second_thread_during_notification() {
  let executor = death_watch_executor();
  let (entered, receipt) = mpsc::sync_channel(0);
  let (release, pause) = mpsc::sync_channel(1);
  let pause = Mutex::new(pause);
  let trace = Arc::new(ProviderTrace {
    on_first: Some(Box::new(move || {
      entered.send(()).unwrap();
      pause.lock().unwrap().recv_timeout(dilated(Duration::from_secs(10))).unwrap();
    })),
    ..ProviderTrace::default()
  });
  trace_errors(&executor, &trace);
  let selected = executor.shared.clone();
  let thread = thread::spawn(move || {
    selected.send_system_message(
      &selected.root_guardian_parent,
      SystemMessage::failed(failure(&selected.root_guardian, "first root", None)),
    );
  });
  receipt.recv_timeout(dilated(Duration::from_secs(10))).unwrap();
  executor.send_system_message(
    &executor.root_guardian_parent,
    SystemMessage::failed(failure(&executor.root_guardian, "second root", None)),
  );
  release.send(()).unwrap();
  thread.join().unwrap();
  drain_shutdown(&executor);
  let causes = trace.causes.lock().unwrap();
  assert!(matches!(&causes[..], [Some(cause)] if cause.ends_with("first root")), "{causes:?}");
  assert!(!executor.termination_future().is_completed());
}

fn post_restart_events(executor: &Executor, handle: &Arc<Executor>) -> Arc<Mutex<Vec<Error>>> {
  let stream = error_stream(executor, handle);
  let errors = Arc::new(Mutex::new(Vec::new()));
  let collected = errors.clone();
  let listener = executor.function_ref("restartError", move |_: Option<&ActorRef>, message: Message| {
    if let Some(event) = message.downcast_ref::<Error>() {
      collected.lock().unwrap().push(event.clone());
    }
  });
  assert!(stream.subscribe(Some(listener), EventClass::of::<Error>()));
  executor.set_event_stream(stream);
  errors
}

#[test]
fn non_user_guardian_failure_root_post_restart_retains_its_origin_and_value() {
  let executor = death_watch_executor();
  let handle = Arc::new(Executor { shared: executor.shared.clone() });
  let errors = post_restart_events(&executor, &handle);
  let guardian = &executor.root_guardian;
  let origin = guardian.path().with_child("failed-restart");
  let original = failure(guardian, "original failure", None);
  let token = Arc::new(29_u32);
  let mut restart_failed = failure(guardian, "restart failed", Some(ErrorCause::from_payload(Box::new(token.clone()))));
  restart_failed.kind = FailureKind::PostRestart;
  restart_failed.cause_name = POST_RESTART_CAUSE;
  let restart = Box::new((origin.clone(), RestartCause::of(&original)));
  restart_failed.causes = DropBoth::new(restart_failed.cause_payload().cloned(), Some(restart));

  executor.send_system_message(&executor.root_guardian_parent, SystemMessage::failed(restart_failed));
  drain_shutdown(&executor);
  let errors = errors.lock().unwrap();
  let provider = errors.iter().find(|error| error.log_source() == "LocalActorRefProvider").unwrap();
  assert_eq!(provider.with_cause_ref::<Arc<u32>, _>(|observed| Arc::ptr_eq(observed, &token)), Ok(Some(true)),);
  assert_eq!(provider.cause_name(), Some(POST_RESTART_CAUSE));
  assert!(provider.cause_message().is_some_and(|text| text.contains(&origin.to_string())));
}

/// The first of the end and the failure of `/` decides (`ActorRefProvider.scala:462-493`).
#[test]
fn non_user_guardian_failure_after_the_end_of_the_root_changes_nothing() {
  let executor = death_watch_executor();
  let trace = Arc::new(ProviderTrace::default());
  trace_errors(&executor, &trace);
  let future = executor.termination_future();
  executor.send_system_message(
    &executor.root_guardian_parent,
    SystemMessage::DeathWatchNotification {
      actor: executor.root_guardian.clone(),
      existence_confirmed: true,
      address_terminated: false,
    },
  );
  assert!(executor.bubble_walker.has_ended());

  executor.send_system_message(
    &executor.root_guardian_parent,
    SystemMessage::failed(failure(&executor.root_guardian, "after the end", None)),
  );
  assert!(!executor.bubble_walker.has_failed() && trace.messages.lock().unwrap().is_empty());
  drain_shutdown(&executor);
  assert!(future.is_completed());
}

/// A system that is closed by force ends `/` as well, but not one that has failed.
#[test]
fn non_user_guardian_failure_before_a_close_by_force_leaves_the_termination_open() {
  for root_fails in [false, true] {
    let executor = death_watch_executor();
    let runs = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&runs);
    let callback = move || {
      count.fetch_add(1, Ordering::Relaxed);
    };
    assert!(executor.register_system_termination(callback).is_ok());
    if root_fails {
      executor.send_system_message(
        &executor.root_guardian_parent,
        SystemMessage::failed(failure(&executor.root_guardian, "before the close", None)),
      );
      executor.force_release();
    } else {
      end_now(&executor);
    }

    assert!(executor.is_terminated());
    assert_eq!(executor.termination_future().is_completed(), !root_fails, "/ fails: {root_fails}");
    assert_eq!(runs.load(Ordering::Relaxed), usize::from(!root_fails), "/ fails: {root_fails}");
    assert_eq!(Arc::strong_count(&runs), 1, "the callback is gone");
    assert!(executor.end_is_over(), "nothing more comes");
  }
}

#[test]
fn non_user_guardian_failure_escalation_stops_only_after_the_upper_notification() {
  for under_system in [true, false] {
    let executor = death_watch_executor();
    let guardian = if under_system { &executor.system_guardian } else { &executor.root_guardian };
    let strategy =
      SupervisorStrategy::all_for_one(3, RestartWindow::Unbounded).with_decider(|_, _| Directive::Escalate);
    let child =
      executor.try_spawn_child_from_weak(guardian, Props::new(|| Guardian), Some("failed"), strategy).unwrap();
    let sibling = executor
      .try_spawn_child_from_weak(
        guardian,
        Props::new(|| Guardian),
        Some("sibling"),
        SupervisorStrategy::default_strategy(),
      )
      .unwrap();
    let other_branch = executor.try_spawn_user(Props::new(|| Guardian), Some("other")).unwrap();
    executor.run_until_idle();
    // What the upper notification finds: whether a Resume, a Recreate or a
    // Terminate has reached a queue, and whether the sibling or the other
    // branch has stopped (a Terminate the stop takes in the same task never
    // waits in a queue). The callback runs inside the system, so it records
    // and the test asserts after the drain.
    let shared = Arc::downgrade(&executor.shared);
    let stopped_later = [sibling.clone(), other_branch.clone()];
    let at_notice = Arc::new(Mutex::new(None::<(bool, [bool; 2])>));
    let seen = Arc::clone(&at_notice);
    let trace = Arc::new(ProviderTrace {
      on_first: Some(Box::new(move || {
        let Some(shared) = shared.upgrade() else {
          return;
        };
        let executor = Executor { shared };
        let early = take_observation(&executor).unwrap_or_default();
        let sent_early = early.iter().any(|(_, message)| {
          matches!(message, SystemMessage::Resume { .. } | SystemMessage::Recreate { .. } | SystemMessage::Terminate)
        });
        let stopped = stopped_later.each_ref().map(|actor| executor.is_actor_terminated(actor));
        arm_observation(&executor);
        *seen.lock().unwrap() = Some((sent_early, stopped));
      })),
      ..ProviderTrace::default()
    });
    trace_errors(&executor, &trace);
    arm_observation(&executor);
    child.tell(Kill, executor.dead_letters());
    Executor::lend(&executor, observed_drain);
    let sends = take_observation(&executor).unwrap();
    assert_eq!(
      *at_notice.lock().unwrap(),
      Some((false, [false, false])),
      "the stop began before the upper notification"
    );
    assert!(sends
      .iter()
      .all(|(_, message)| !matches!(message, SystemMessage::Resume { .. } | SystemMessage::Recreate { .. })));
    assert_eq!(trace.messages.lock().unwrap().len(), 1);
    // The stop closes each mailbox in the task that sends its Terminate, so
    // the Terminate never waits in a queue; the end state shows the stop.
    for actor in [child, sibling, other_branch] {
      assert!(executor.is_actor_terminated(&actor));
    }
  }
}
