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

//! A reader that has got the cell of a [`CloneSlot`] keeps its value, whoever takes the slot (#3842).

use alloc::string::String;
use std::{
  sync::{
    mpsc::{channel, Receiver, Sender},
    Mutex,
  },
  thread,
};

use super::CloneSlot;
use crate::kernel::sync::Arc;

type Pause = (Sender<()>, Receiver<()>);

/// Its first clone says that it runs, and goes on when it is told to.
struct Paused(Arc<Mutex<Option<Pause>>>);

impl Clone for Paused {
  fn clone(&self) -> Self {
    let pause = self.0.lock().expect("pause").take();
    if let Some((started, go_on)) = pause {
      started.send(()).expect("the test waits");
      go_on.recv().expect("the test goes on");
    }
    Self(Arc::clone(&self.0))
  }
}

/// This is the gap in `SinkValue::value`: it shares the slot under the lock and reads behind it.
#[test]
fn a_take_leaves_the_value_to_a_reader_that_was_first() {
  let mut slot = CloneSlot::new(String::from("element"));
  let reader = slot.share();
  assert_eq!(slot.take(), "element");
  assert_eq!(reader.read(), "element");
}

#[test]
fn a_take_during_a_clone_leaves_the_value_to_every_reader_that_was_first() {
  let ((started, has_started), (go_on, told)) = (channel(), channel());
  let pause = Arc::new(Mutex::new(Some((started, told))));
  let mut slot = CloneSlot::new(Paused(Arc::clone(&pause)));
  let (cloning, waiting) = (slot.share(), slot.share());
  thread::scope(|scope| {
    scope.spawn(move || cloning.read());
    has_started.recv().expect("the clone runs");
    scope.spawn(move || slot.take());
    scope.spawn(move || waiting.read());
    go_on.send(()).expect("the clone waits");
  });
  assert_eq!(Arc::strong_count(&pause), 1, "nobody keeps the element");
}

/// Nobody clones a value that has no reader left.
#[test]
fn a_take_after_the_reads_moves_the_value() {
  let value = String::from("element");
  let address = value.as_ptr();
  let mut slot = CloneSlot::new(value);
  drop(slot.share().read());
  let taken = slot.take();
  assert_eq!(taken.as_ptr(), address);
}

/// The last owner of a slot gets the value itself, or nothing while a reader keeps it.
#[test]
fn only_a_reader_keeps_the_value_from_the_last_owner() {
  assert_eq!(CloneSlot::new(1).into_sole(), Some(1));

  let mut read = CloneSlot::new(2);
  assert_eq!(read.share().read(), 2);
  assert_eq!(read.into_sole(), Some(2));

  let mut shared = CloneSlot::new(3);
  let reader = shared.share();
  assert_eq!((shared.into_sole(), reader.read()), (None, 3));
}
