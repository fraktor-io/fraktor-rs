// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use alloc::{sync::Arc, task::Wake};
use core::{
  future::Future,
  pin::pin,
  sync::atomic::{AtomicUsize, Ordering},
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;

use super::FlushCompletion;

/// A waker that looks at the completion again, as the task it wakes may do at once.
struct Reader {
  completion: FlushCompletion,
  woken: AtomicUsize,
}

impl Wake for Reader {
  fn wake(self: Arc<Self>) {
    assert_eq!(self.completion.outcome(), Some(Ok(())));
    self.woken.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn the_first_outcome_counts() {
  let completion = FlushCompletion::new();
  assert_eq!(completion.outcome(), None);
  completion.complete(Ok(()));
  completion.complete(Err(ActorError::message("too late")));
  assert_eq!(completion.outcome(), Some(Ok(())));
}

#[test]
fn each_waiting_task_is_woken_once_and_outside_the_lock() {
  let completion = FlushCompletion::new();
  let reader = Arc::new(Reader { completion: completion.clone(), woken: AtomicUsize::new(0) });
  let waker = Waker::from(Arc::clone(&reader));
  let mut context = Context::from_waker(&waker);
  let mut waiting = pin!(completion.clone());
  assert_eq!(waiting.as_mut().poll(&mut context), Poll::Pending);
  assert_eq!(waiting.as_mut().poll(&mut context), Poll::Pending);

  completion.complete(Ok(()));
  completion.complete(Ok(()));
  assert_eq!(reader.woken.load(Ordering::SeqCst), 1);
  assert_eq!(waiting.poll(&mut context), Poll::Ready(Ok(())));
}
