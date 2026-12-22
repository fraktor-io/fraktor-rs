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

// Tests of the switch outside the original SwitchSpec (design of #186,
// docs/design/issue-186-util-specs.md §2.3 and §3): the no-argument forms
// (the original's cases never call them), the start-on construction, the
// revert on panic (the original catches every `Throwable`; the port's drop
// guard reverts on unwind as well as on `Err`), and S5, the property that a
// change from another thread does not complete while `locked` is held. The
// S5 test cannot fail on a correct implementation, but whether it catches a
// broken one depends on timing, as the design records. The reentry tests
// check that an action, a `fold` branch, or the code of `locked` may call a
// locking operation of the same switch and return, as the original's
// reentrant monitor lets it (#1282). These are not ports of Pekko cases and
// are not counted in the ledger.

use core::convert::Infallible;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::{
  panic::{self, AssertUnwindSafe},
  sync::{mpsc, Arc},
  time::Duration,
};

use fraktor_actor_kernel::kernel::sync::switch::Switch;
// The switch names the caller's context through the execution host this
// crate defines; the binary links it only when it names the crate.
use fraktor_actor as _;

use std::thread;
#[test]
fn switch_no_argument_forms_change_state_once() {
  let s = Switch::new(false);
  assert!(s.switch_on());
  assert!(!s.switch_on());
  assert!(s.is_on());
  assert!(s.switch_off());
  assert!(!s.switch_off());
  assert!(s.is_off());
}

#[test]
fn switch_starts_on_when_asked() {
  let s = Switch::new(true);
  assert!(s.is_on());
  assert!(!s.is_off());
}

#[test]
fn switch_reverts_when_action_panics() {
  let s = Switch::new(false);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    let _ = s.switch_on_with(|| -> Result<(), Infallible> { panic!("action failed") });
  }));
  assert!(outcome.is_err(), "the panic itself propagates");
  assert!(s.is_off(), "the drop guard reverted the state during unwind");
  // The lock was released as well: a later change goes through.
  assert!(s.switch_on());
  assert!(s.is_on());
}

#[test]
fn switch_reverts_when_action_inside_locked_panics() {
  let s = Switch::new(false);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    s.locked(|held| {
      let _ = held.switch_on_with(|| -> Result<(), Infallible> { panic!("action failed") });
    });
  }));
  assert!(outcome.is_err());
  assert!(s.is_off());
  assert!(s.switch_on());
}

#[test]
fn switch_change_from_other_thread_does_not_complete_while_locked_is_held() {
  let s = Switch::new(false);
  let s = &s;
  let (held_tx, held_rx) = mpsc::channel::<()>();
  let (release_tx, release_rx) = mpsc::channel::<()>();
  let (done_tx, done_rx) = mpsc::channel::<bool>();

  thread::scope(|scope| {
    let holder = scope.spawn(move || {
      s.locked(move |_held| {
        held_tx.send(()).expect("report that the lock is held");
        release_rx.recv().expect("wait for the release signal");
      });
    });
    held_rx.recv().expect("the holder took the lock");

    let switch_ref = &s;
    let changer = scope.spawn(move || {
      let changed = switch_ref.switch_off();
      done_tx.send(changed).expect("report completion");
    });

    // While the lock is held, the other thread's change must not complete.
    // A correct implementation never completes here; catching a broken one
    // depends on the changer being scheduled within the window. The result
    // is recorded first and asserted only after both threads are joined,
    // so a broken implementation fails this test instead of leaving the
    // holder waiting for a release that never comes.
    let early = done_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_millis(300))).ok();
    let completed_while_held = early.is_some();

    release_tx.send(()).expect("release the holder");
    holder.join().expect("the holder finishes");
    // The switch was off the whole time, so the change reports false once
    // it finally runs (or already reported, if it wrongly completed).
    let changed = match early {
      | Some(value) => value,
      | None => done_rx.recv().expect("the changer completes"),
    };
    changer.join().expect("the changer finishes");

    assert!(!completed_while_held, "the change completed while `locked` was held");
    assert!(!changed, "the change reports false: the switch was off");
  });
}

const PATIENCE: Duration = Duration::from_secs(5);

// Runs `body` on a thread of its own and returns its value, failing the
// test instead of hanging it when `body` never returns. A thread that never
// returns is left behind.
fn returns<T: Send + 'static>(start_on: bool, body: impl FnOnce(&Switch) -> T + Send + 'static) -> (T, Arc<Switch>) {
  let s = Arc::new(Switch::new(start_on));
  let (done_tx, done_rx) = mpsc::channel();
  let inner = Arc::clone(&s);
  thread::spawn(move || done_tx.send(body(&inner)).expect("report the value"));
  let value = done_rx
    .recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE))
    .expect("the operation entered the switch again and returned");
  (value, s)
}

#[test]
fn switch_on_with_action_switches_the_same_switch_off() {
  let ((changed, inner), s) = returns(false, |s| {
    let mut inner = None;
    let changed = s.switch_on_with(|| {
      inner = Some((s.is_on(), s.switch_off()));
      Ok::<(), Infallible>(())
    });
    (changed, inner)
  });
  assert_eq!(inner, Some((true, true)), "the action saw the switch on and switched it off");
  assert_eq!(changed, Ok(true));
  assert!(s.is_off());
}

#[test]
fn switch_off_with_action_switches_the_same_switch_on() {
  let (changed, s) = returns(true, |s| {
    s.switch_off_with(|| {
      assert_eq!(s.switch_on_with(|| Ok::<(), Infallible>(())), Ok(true));
      Ok::<(), Infallible>(())
    })
  });
  assert_eq!(changed, Ok(true));
  assert!(s.is_on());
}

#[test]
fn failing_action_after_a_nested_change_leaves_the_state_it_started_from() {
  let (changed, s) = returns(false, |s| {
    s.switch_on_with(|| {
      assert!(s.switch_off());
      Err::<(), &str>("action failed")
    })
  });
  assert_eq!(changed, Err("action failed"));
  assert!(s.is_off());
  assert!(s.switch_on(), "the monitor is free afterwards");
}

#[test]
fn while_forms_let_the_action_change_the_same_switch() {
  let ((on, off, on_yield, off_yield), s) = returns(true, |s| {
    let on = s.while_on(|| assert!(s.switch_off()));
    let off = s.while_off(|| assert!(s.switch_on()));
    let on_yield = s.while_on_yield(|| s.switch_off());
    let off_yield = s.while_off_yield(|| s.switch_on());
    (on, off, on_yield, off_yield)
  });
  assert!(on && off);
  assert_eq!((on_yield, off_yield), (Some(true), Some(true)));
  assert!(s.is_on());
}

#[test]
fn fold_branches_may_change_the_same_switch() {
  let ((first, second), s) = returns(true, |s| {
    let first = s.fold(|| s.switch_off(), || s.switch_on());
    let second = s.fold(|| s.switch_off(), || s.switch_on());
    (first, second)
  });
  assert!(first && second, "each branch switched the switch to the other state");
  assert!(s.is_on());
}

#[test]
fn locked_code_may_call_the_switch_itself() {
  let (changed, s) = returns(false, |s| s.locked(|_held| s.switch_on_with(|| Ok::<(), Infallible>(()))));
  assert_eq!(changed, Ok(true));
  assert!(s.is_on());
}

#[test]
fn change_from_other_thread_waits_for_a_running_action_that_shows_the_new_state() {
  let s = Arc::new(Switch::new(false));
  let (acting_tx, acting_rx) = mpsc::channel::<()>();
  let (finish_tx, finish_rx) = mpsc::channel::<()>();
  let (done_tx, done_rx) = mpsc::channel::<bool>();

  let actor = Arc::clone(&s);
  let holder = thread::spawn(move || {
    actor.switch_on_with(|| {
      acting_tx.send(()).expect("report that the action runs");
      finish_rx.recv().expect("wait for the finish signal");
      Ok::<(), Infallible>(())
    })
  });
  acting_rx.recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE)).expect("the action runs");
  assert!(s.is_on(), "another thread reads the flipped state while the action runs");

  let changer_switch = Arc::clone(&s);
  let changer = thread::spawn(move || done_tx.send(changer_switch.switch_off()).expect("report completion"));
  let early = done_rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_millis(300))).ok();

  finish_tx.send(()).expect("let the action finish");
  assert_eq!(holder.join().expect("the holder finishes"), Ok(true));
  let changed = match early {
    | Some(value) => value,
    | None => done_rx.recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE)).expect("the changer completes"),
  };
  changer.join().expect("the changer finishes");

  assert!(early.is_none(), "the change completed while the action was running");
  assert!(changed, "the change ran after the action and switched the switch off");
  assert!(s.is_off());
}
