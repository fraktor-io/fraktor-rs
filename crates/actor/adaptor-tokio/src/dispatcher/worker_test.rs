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

use std::{
  panic::resume_unwind,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use super::contain;

/// Panics when it is dropped, with a payload that does so one time less.
struct Panics(u32);

impl Drop for Panics {
  fn drop(&mut self) {
    if let Some(left) = self.0.checked_sub(1) {
      resume_unwind(Box::new(Panics(left)));
    }
  }
}

/// Counts its drops.
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

#[test]
fn a_payload_whose_drop_panics_again_and_again_is_contained() {
  for depth in 0..4 {
    contain(|| drop(Panics(depth)));
  }
}

#[test]
fn a_text_payload_is_contained() {
  contain(|| resume_unwind(Box::new("text")));
  contain(|| resume_unwind(Box::new(String::from("text"))));
}

#[test]
fn a_payload_is_dropped_once() {
  let drops = Arc::new(AtomicUsize::new(0));
  let payload = Counted(Arc::clone(&drops));

  contain(|| resume_unwind(Box::new(payload)));

  assert_eq!(drops.load(Ordering::SeqCst), 1);
}

#[test]
fn a_payload_whose_drop_panics_with_a_payload_that_panics_too_is_contained() {
  contain(|| resume_unwind(Box::new(Panics(2))));
}
