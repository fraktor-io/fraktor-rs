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

use std::sync::{Arc, Barrier, Mutex, MutexGuard, PoisonError};
use std::thread;

use tracing_core::metadata::Level;

use super::{callsite, table, RuntimeCallsite, MAX_SHAPE_BYTES};

mod runtime_callsite_mbt_test;

const THREADS: usize = 8;

/// Keeps the tests of this process apart, since they share one table, and
/// empties it for the caller.
fn own_table() -> MutexGuard<'static, ()> {
  static TURN: Mutex<()> = Mutex::new(());
  let turn = TURN.lock().unwrap_or_else(PoisonError::into_inner);
  table().lock().unwrap_or_else(PoisonError::into_inner).clear();
  turn
}

fn shapes_of(target: &str) -> usize {
  table().lock().unwrap_or_else(PoisonError::into_inner).keys().filter(|shape| shape.target == target).count()
}

#[test]
fn threads_asking_for_one_shape_at_once_share_one_callsite() {
  let _turn = own_table();
  const TARGET: &str = "tracing_callsites_test::one_shape";
  let barrier = Arc::new(Barrier::new(THREADS));
  let handles: Vec<_> = (0..THREADS)
    .map(|_| {
      let barrier = Arc::clone(&barrier);
      thread::spawn(move || {
        barrier.wait();
        callsite(Level::INFO, TARGET, &["message", "key"]).map(|made| made as *const RuntimeCallsite as usize)
      })
    })
    .collect();
  let made: Vec<usize> =
    handles.into_iter().map(|handle| handle.join().expect("no panic").expect("the table has room")).collect();

  assert!(made.windows(2).all(|pair| pair[0] == pair[1]), "{made:?}");
  assert_eq!(shapes_of(TARGET), 1);
}

#[test]
fn another_level_or_field_list_is_another_shape() {
  let _turn = own_table();
  const TARGET: &str = "tracing_callsites_test::shapes";
  let info = callsite(Level::INFO, TARGET, &["message"]).expect("the table has room");
  let debug = callsite(Level::DEBUG, TARGET, &["message"]).expect("the table has room");
  let more = callsite(Level::INFO, TARGET, &["message", "key"]).expect("the table has room");
  let again = callsite(Level::INFO, TARGET, &["message"]).expect("the table has room");

  assert!(core::ptr::eq(info, again));
  assert!(!core::ptr::eq(info, debug));
  assert!(!core::ptr::eq(info, more));
  assert_eq!(shapes_of(TARGET), 3);
}

#[test]
fn a_shape_with_names_past_the_byte_limit_is_not_leaked() {
  let _turn = own_table();
  let target = "t".repeat(MAX_SHAPE_BYTES - "message".len() + 1);
  let fitting = &target[1..];

  assert!(callsite(Level::INFO, &target, &["message"]).is_none());
  assert_eq!(shapes_of(&target), 0);
  assert!(callsite(Level::INFO, fitting, &["message"]).is_some());
  assert_eq!(shapes_of(fitting), 1);
}
