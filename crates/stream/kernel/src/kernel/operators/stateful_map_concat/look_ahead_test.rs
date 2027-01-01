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

//! An iterator that has ended stays at its end.

use alloc::{boxed::Box, string::ToString, sync::Arc, vec};
use core::{
  iter,
  sync::atomic::{AtomicUsize, Ordering},
};

use super::LookAhead;
use crate::kernel::error::StreamError;

/// Returns each item in turn, so an item behind a `None` comes back after the end.
fn unfused<const N: usize>(items: [Option<Result<u32, StreamError>>; N]) -> LookAhead<u32> {
  let mut items = items.into_iter();
  LookAhead::new(Box::new(iter::from_fn(move || items.next().flatten())))
}

#[test]
fn has_next_stays_false_behind_the_end() {
  let mut elements = unfused([Some(Ok(1)), None, Some(Ok(2))]);
  assert!(elements.has_next().expect("the first element"));
  assert_eq!(elements.next().expect("the first element"), 1);
  let answers = vec![elements.has_next().expect("the end"), elements.has_next().expect("still the end")];
  assert_eq!(answers, [false, false]);
}

#[test]
fn next_stays_empty_behind_the_end() {
  let mut elements = unfused([None, Some(Ok(2))]);
  for _ in 0..2 {
    let error = elements.next().expect_err("no element is left");
    assert_eq!(error.to_string(), "next on empty iterator");
  }
}

#[test]
fn an_error_does_not_end_the_elements() {
  let mut elements = unfused([Some(Err(StreamError::from_message("TEST"))), Some(Ok(2)), None]);
  assert!(elements.has_next().expect("an element that is an error"));
  assert_eq!(elements.next().expect_err("the error").to_string(), "TEST");
  assert!(elements.has_next().expect("the element behind the error"));
  assert_eq!(elements.next().expect("the element behind the error"), 2);
}

/// Counts its drop, and panics in it.
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("a destructor of the user");
  }
}

/// The owner of the elements may go at any time. Two panics in one go would end the process.
#[test]
fn the_iterator_and_the_element_computed_ahead_go_one_by_one() {
  let drops = Arc::new(AtomicUsize::new(0));
  let (held, given) = (Bomb(drops.clone()), drops.clone());
  let mut elements = LookAhead::new(Box::new(iter::from_fn(move || {
    let _held = &held;
    Some(Ok(Bomb(given.clone())))
  })));
  assert!(elements.has_next().expect("an element"));
  drop(elements);
  assert_eq!(drops.load(Ordering::SeqCst), 2);
}
