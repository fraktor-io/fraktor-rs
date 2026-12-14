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

use alloc::{sync::Arc, vec::Vec};
use core::{
  future::{ready, Future},
  pin::Pin,
  task::{Context, Poll, Waker},
};

use spin::Mutex;

use super::PipeToSelfRequest;
use crate::context::{PipedAdaptation, PipedRun};

/// Stays pending with its waker kept outside, and holds `_held` until it is
/// dropped.
struct KeepsItsWaker {
  waker: Arc<Mutex<Option<Waker>>>,
  _held: Arc<()>,
}

impl Future for KeepsItsWaker {
  type Output = Result<u32, ()>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let previous = self.waker.lock().replace(context.waker().clone());
    drop(previous);
    Poll::Pending
  }
}

type Delivered = Arc<Mutex<Vec<u32>>>;

fn piped(
  request: PipeToSelfRequest<u32>,
  delivered: &Delivered,
  runs: &Arc<Mutex<Vec<PipedRun>>>,
  keeps: bool,
  deferred: bool,
) -> Option<super::PipeHandle> {
  let (delivering, scheduling) = (Arc::clone(delivered), Arc::clone(runs));
  let schedule = move |run| scheduling.lock().push(run);
  let deliver = move |adapt: PipedAdaptation<u32>| delivering.lock().push(adapt());
  if deferred {
    request.defer(schedule, deliver, |_| keeps)
  } else {
    request.pipe(schedule, deliver, |_| keeps)
  }
}

#[test]
fn a_pending_future_nobody_keeps_is_handed_back_and_released_without_another_poll() {
  let held = Arc::new(());
  let released = Arc::downgrade(&held);
  let waker = Arc::new(Mutex::new(None));
  let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
  let request = PipeToSelfRequest::new(KeepsItsWaker { waker: Arc::clone(&waker), _held: held }, |result| {
    result.unwrap_or_default()
  });

  let unkept = piped(request, &delivered, &runs, false, false).expect("the pipe nobody keeps hands its handle back");
  unkept.release();
  assert!(released.upgrade().is_none(), "the released future was kept");
  waker.lock().take().expect("the future registered its waker").wake();
  assert!(runs.lock().is_empty() && delivered.lock().is_empty(), "a wake after the release handed a run over");
}

#[test]
fn a_ready_future_nobody_keeps_still_delivers_its_result() {
  for deferred in [false, true] {
    let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
    let request = PipeToSelfRequest::new(ready(Ok::<u32, ()>(7)), |result| result.unwrap_or_default());

    let unkept =
      piped(request, &delivered, &runs, false, deferred).expect("the pipe nobody keeps hands its handle back");
    unkept.release();
    assert_eq!(*delivered.lock(), Vec::from([7]), "deferred: {deferred}");
  }
}

#[test]
fn a_kept_deferred_pipe_hands_its_first_poll_over_instead_of_polling_here() {
  let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
  let request = PipeToSelfRequest::new(ready(Ok::<u32, ()>(7)), |result| result.unwrap_or_default());

  assert!(piped(request, &delivered, &runs, true, true).is_none());
  assert!(delivered.lock().is_empty(), "the deferred pipe polled on the caller's stack");
  let run = runs.lock().pop().expect("the first poll was not handed over");
  run.run();
  assert_eq!(*delivered.lock(), Vec::from([7]));
}

#[test]
fn a_kept_pipe_hands_no_handle_back() {
  let (delivered, runs): (Delivered, _) = (Arc::default(), Arc::new(Mutex::new(Vec::new())));
  let request = PipeToSelfRequest::new(ready(Ok::<u32, ()>(7)), |result| result.unwrap_or_default());
  assert!(piped(request, &delivered, &runs, true, false).is_none());
}
