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

//! Collections of user values whose destructors panic (#4091). A second panic while the first one unwinds
//! would abort the process. So every case runs in a child process.
//!
//! Pekko leaves such values to the garbage collector, which fails nobody.

use std::collections::BTreeMap;
use std::env;
use std::error::Error;
use std::fmt;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

// Links the execution host.
use fraktor_actor as _;
use fraktor_stream_kernel::kernel::{
  buffer::{FixedSizeBuffer, ResizableMultiReaderRingBuffer, RingCursor, StreamBuffer},
  dsl::Source,
  error::StreamError,
  operators::value_presented::IterableSource,
  stage::{InHandler, StageContext, StageLogic},
};

const IN_CHILD: &str = "FRAKTOR_COLLECTION_DROP_CHILD";
const VALUES: usize = 3;

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// A value of the user. Its drop counts itself and panics, also while another panic unwinds.
#[derive(Clone, Debug)]
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    panic!("the drop of value {} panics (expected)", self.0.fetch_add(1, Ordering::SeqCst));
  }
}

/// Lets go of the collection that `fill` makes of [`VALUES`] values. Each of them goes, and no panic gets out.
fn lets_every_value_go<C>(fill: impl FnOnce(Vec<Bomb>) -> C) {
  let drops = Arc::new(AtomicUsize::new(0));
  let collection = fill((0..VALUES).map(|_| Bomb(drops.clone())).collect());
  assert_eq!(drops.load(Ordering::SeqCst), 0, "the collection holds every value");
  drop(collection);
  assert_eq!(drops.load(Ordering::SeqCst), VALUES);
}

#[test]
fn an_iterable_source_drops_every_element() {
  in_a_child_process("an_iterable_source_drops_every_element", || lets_every_value_go(IterableSource::new));
}

/// A failure that owns a value of the user.
#[derive(Debug)]
struct Failure(Bomb);

impl fmt::Display for Failure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "failed after {} drops", self.0 .0.load(Ordering::SeqCst))
  }
}

impl Error for Failure {}

#[test]
fn a_source_that_fails_behind_its_elements_drops_every_element_and_the_failure() {
  in_a_child_process("a_source_that_fails_behind_its_elements_drops_every_element_and_the_failure", || {
    lets_every_value_go(|mut values| {
      let failure = Failure(values.pop().expect("a value for the failure"));
      Source::from_vec_then_fail(values, StreamError::from_error(failure))
    });
  });
}

/// A handler that owns a value of the user.
struct Owner {
  _value: Bomb,
}

impl InHandler for Owner {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

#[test]
fn a_stage_that_never_ran_drops_the_handler_of_every_port() {
  in_a_child_process("a_stage_that_never_ran_drops_the_handler_of_every_port", || {
    lets_every_value_go(|values| {
      let mut logic = StageLogic::new((0..VALUES).collect(), Vec::new());
      for (port, value) in values.into_iter().enumerate() {
        logic.set_in_handler(port, Box::new(Owner { _value: value }));
      }
      logic
    });
  });
}

#[test]
fn a_callback_that_never_started_drops_every_event() {
  in_a_child_process("a_callback_that_never_started_drops_every_event", || {
    lets_every_value_go(|values| {
      let mut logic = StageLogic::new(Vec::new(), Vec::new());
      let callback = logic.async_callback(|_, _: Bomb| Ok(()));
      values.into_iter().for_each(|value| callback.invoke(value));
      (logic, callback)
    });
  });
}

#[test]
fn a_fixed_size_buffer_drops_every_element() {
  in_a_child_process("a_fixed_size_buffer_drops_every_element", || {
    lets_every_value_go(|values| {
      let mut buffer = FixedSizeBuffer::new(VALUES).expect("a capacity");
      values.into_iter().for_each(|value| buffer.enqueue(value).expect("room"));
      buffer
    });
  });
}

/// A reader of a ring buffer, of which the ring here has none.
struct Reader(u64);

impl RingCursor for Reader {
  fn cursor(&self) -> u64 {
    self.0
  }

  fn set_cursor(&mut self, index: u64) {
    self.0 = index;
  }
}

#[test]
fn a_ring_buffer_drops_every_element() {
  in_a_child_process("a_ring_buffer_drops_every_element", || {
    lets_every_value_go(|values| {
      let mut ring = ResizableMultiReaderRingBuffer::new(4, 4).expect("powers of two");
      let mut readers = BTreeMap::<u8, Reader>::new();
      for value in values {
        assert!(ring.write(value, &mut readers), "room");
      }
      ring
    });
  });
}
