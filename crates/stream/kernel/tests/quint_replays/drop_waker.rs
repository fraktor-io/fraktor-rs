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

//! A waker whose drop runs code of the test.

use std::{
  mem::ManuallyDrop,
  sync::{Arc, Mutex},
  task::{RawWaker, RawWakerVTable, Waker},
};

type Code = Mutex<Option<Box<dyn FnOnce() + Send>>>;

static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, drop_waker, |_| {}, drop_waker);

/// A waker that runs `code` when the first one of it and its clones drops. A poll drops its own clone after it has
/// looked at the handle, so that `code` runs before the poll reads what it saw.
pub(crate) fn waker_with_drop(code: impl FnOnce() + Send + 'static) -> Waker {
  let code: Arc<Code> = Arc::new(Mutex::new(Some(Box::new(code))));
  // SAFETY: the data is an `Arc<Code>`, which is `Send` and `Sync`. Each waker owns one count of it: `clone` adds
  // one, and `drop_waker` gives one back.
  unsafe { Waker::from_raw(RawWaker::new(Arc::into_raw(code).cast(), &VTABLE)) }
}

fn clone(data: *const ()) -> RawWaker {
  // SAFETY: `data` comes from `waker_with_drop`, and the waker that is cloned keeps its count.
  let code = ManuallyDrop::new(unsafe { Arc::from_raw(data.cast::<Code>()) });
  RawWaker::new(Arc::into_raw(Arc::clone(&code)).cast(), &VTABLE)
}

fn drop_waker(data: *const ()) {
  // SAFETY: `data` comes from `waker_with_drop`, and the waker that goes gives its count back here.
  let code = unsafe { Arc::from_raw(data.cast::<Code>()) };
  let first = code.lock().expect("code").take();
  if let Some(code) = first {
    code();
  }
}
