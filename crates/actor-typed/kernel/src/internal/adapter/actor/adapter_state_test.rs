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

use alloc::boxed::Box;
use alloc::sync::Arc;
use core::any::Any;
use core::mem::size_of;
use core::sync::atomic::{AtomicUsize, Ordering};

use super::ActorAdapterState;
use crate::behavior::Behaviors;
use crate::internal::adapter::actor::ActorAdapter;

#[test]
fn adapter_state_stays_one_pointer_wide_until_cold_context_is_touched() {
  assert_eq!(size_of::<ActorAdapterState<u64>>(), size_of::<usize>());
  assert!(
    size_of::<ActorAdapter<u64>>() <= 64,
    "ActorAdapter<u64> grew to {} bytes (expected <= 64 bytes)",
    size_of::<ActorAdapter<u64>>()
  );
}

/// Counts its drop, which panics.
struct Held(Arc<AtomicUsize>);

impl Drop for Held {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::Relaxed);
    panic!("the drop of a value panics (expected)");
  }
}

/// A second panic while the first one unwinds would abort the process (#3899).
#[test]
fn cold_state_drops_each_value_of_the_user_on_its_own() {
  let dropped = Arc::new(AtomicUsize::new(0));
  let mut state = ActorAdapterState::<u64>::new();
  let cold = state.ensure_cold_mut();
  for depth in 0..2 {
    let held = Held(Arc::clone(&dropped));
    cold.nested_on_failure.push((depth, Box::new(held) as Box<dyn Any + Send>));
  }
  let (in_behavior, in_callback) = (Held(Arc::clone(&dropped)), Held(Arc::clone(&dropped)));
  cold.on_failure.0 = Some(Behaviors::receive_message(move |_| {
    let _kept = &in_behavior;
    Behaviors::same()
  }));
  cold.post_stop_callback.0 = Some(Arc::new(move || {
    let _kept = &in_callback;
  }));

  drop(state);
  assert_eq!(dropped.load(Ordering::Relaxed), 4, "every value goes once");
}
