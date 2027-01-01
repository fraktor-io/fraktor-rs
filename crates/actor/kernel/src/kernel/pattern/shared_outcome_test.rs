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

use alloc::sync::Arc;
use alloc::task::Wake;
use alloc::vec::Vec;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::{Poll, Waker};
use std::sync::Mutex;

use super::{shared_outcome, unshare};
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::tests::in_a_child_process;

#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }
}

/// A value that cannot be cloned without being noticed.
#[derive(Debug)]
struct CountsClones(Arc<AtomicUsize>);

impl Clone for CountsClones {
  fn clone(&self) -> Self {
    self.0.fetch_add(1, Ordering::Relaxed);
    Self(Arc::clone(&self.0))
  }
}

#[test]
fn everyone_gets_the_first_result() {
  let (completer, first) = shared_outcome();
  let seen = Arc::new(Mutex::new(Vec::new()));
  let second = first.clone();
  for handle in [first, second.clone()] {
    let seen = Arc::clone(&seen);
    handle.on_complete(move |result| seen.lock().unwrap().push(*result));
  }
  assert_eq!(completer.try_complete(1), Ok(()));
  assert_eq!(completer.try_complete(2), Err(2));
  assert_eq!(*seen.lock().unwrap(), [1, 1]);
  assert_eq!(second.poll(Waker::noop()).map(|result| *result), Poll::Ready(1));
}

#[test]
fn a_callback_after_the_result_runs_at_once() {
  let (completer, handle) = shared_outcome();
  assert_eq!(completer.try_complete(7), Ok(()));
  let seen = Arc::new(Mutex::new(None));
  let kept = Arc::clone(&seen);
  handle.on_complete(move |result| *kept.lock().unwrap() = Some(*result));
  assert_eq!(*seen.lock().unwrap(), Some(7));
}

#[test]
fn the_last_one_that_waits_gets_the_result_without_a_clone() {
  for completes_first in [false, true] {
    let clones = Arc::new(AtomicUsize::new(0));
    let (completer, handle) = shared_outcome();
    let value = CountsClones(Arc::clone(&clones));
    if completes_first {
      completer.try_complete(value).expect("the first result");
      handle.on_complete(|result| drop(unshare(result)));
    } else {
      handle.on_complete(|result| drop(unshare(result)));
      completer.try_complete(value).expect("the first result");
    }
    assert_eq!(clones.load(Ordering::Relaxed), 0, "completes first: {completes_first}");
  }
}

#[test]
fn a_result_wakes_each_waiting_handle_once() {
  let (completer, first) = shared_outcome();
  let second = first.clone();
  let wakes = Arc::<Wakes>::default();
  let waker = Waker::from(Arc::clone(&wakes));
  for handle in [&first, &first, &second] {
    assert!(handle.poll(&waker).is_pending());
  }
  completer.try_complete(()).expect("the first result");
  assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
}

#[test]
fn a_handle_takes_its_waker_and_the_result_along() {
  let (completer, handle) = shared_outcome::<()>();
  let wakes = Arc::<Wakes>::default();
  assert!(handle.poll(&Waker::from(Arc::clone(&wakes))).is_pending());
  assert!(completer.is_awaited());
  drop(handle);
  assert_eq!(Arc::strong_count(&wakes), 1, "the waker goes with its handle");
  assert!(!completer.is_awaited());

  let result = Arc::new(());
  let (completer, handle) = shared_outcome();
  completer.try_complete(Arc::clone(&result)).expect("the first result");
  drop(handle);
  assert_eq!(Arc::strong_count(&result), 1, "the result goes with the last handle");
}

#[test]
fn a_completer_that_goes_without_a_result_lets_go_of_everyone() {
  let (completer, handle) = shared_outcome::<()>();
  let wakes = Arc::<Wakes>::default();
  let held = Arc::new(());
  assert!(handle.poll(&Waker::from(Arc::clone(&wakes))).is_pending());
  let kept = Arc::clone(&held);
  handle.clone().on_complete(move |_| drop(kept));
  drop(completer);
  assert_eq!((Arc::strong_count(&wakes), Arc::strong_count(&held)), (1, 1));
  assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
  assert!(handle.poll(Waker::noop()).is_pending());
}

#[test]
fn a_panic_of_one_callback_stops_neither_the_others_nor_the_caller() {
  let (completer, handle) = shared_outcome();
  let ran = Arc::new(AtomicUsize::new(0));
  let counts = Arc::clone(&ran);
  handle.clone().on_complete(|_| panic!("the first callback"));
  handle.on_complete(move |_| {
    counts.fetch_add(1, Ordering::Relaxed);
  });
  assert_eq!(completer.try_complete(()), Ok(()));
  assert_eq!(ran.load(Ordering::Relaxed), 1);
}

/// The result may be the failure that a user's code has thrown. Pekko leaves it to the garbage
/// collector, which fails nobody.
#[test]
fn a_result_that_nobody_awaits_may_panic_as_it_is_dropped() {
  struct Loud(Arc<AtomicUsize>);
  impl Drop for Loud {
    fn drop(&mut self) {
      self.0.fetch_add(1, Ordering::Relaxed);
      panic!("the result broke");
    }
  }

  let drops = Arc::new(AtomicUsize::new(0));
  let (completer, handle) = shared_outcome();
  drop(handle);
  let completed = catch_unwind(|| completer.try_complete(Loud(Arc::clone(&drops))).is_ok());
  assert!(completed.is_ok_and(|taken| taken), "the panic of the drop stays inside");
  assert_eq!(drops.load(Ordering::Relaxed), 1);
}

/// What waits for a result may be code of the user that panics as it goes (#4089).
#[test]
fn a_completer_that_goes_without_a_result_keeps_the_panics_of_the_callbacks_inside() {
  let name = "a_completer_that_goes_without_a_result_keeps_the_panics_of_the_callbacks_inside";
  in_a_child_process(module_path!(), name, |bombs| {
    bombs.go_with(2, || {
      let (completer, handle) = shared_outcome::<()>();
      for waiting in [handle.clone(), handle] {
        let held = bombs.bomb();
        waiting.on_complete(move |_| held.touch());
      }
      completer
    });
  });
}
