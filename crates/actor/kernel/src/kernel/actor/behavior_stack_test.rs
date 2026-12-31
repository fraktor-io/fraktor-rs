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
use core::sync::atomic::{AtomicUsize, Ordering};

use super::*;

struct Panicking(Arc<AtomicUsize>);

impl Drop for Panicking {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::SeqCst);
    panic!("the drop of a frame panics (expected)");
  }
}

fn push_panicking(stack: &mut BehaviorStack, dropped: &Arc<AtomicUsize>) {
  let held = Panicking(Arc::clone(dropped));
  stack.push(Box::new(move |_, _| {
    let _kept = &held;
    Ok(())
  }));
}

/// The slot of a running frame is empty. It does not hide the frames below it, which would go
/// together then and abort the process.
#[test]
fn a_stack_whose_head_runs_still_drops_each_frame_alone() {
  let (mut stack, dropped) = (BehaviorStack::new(), Arc::new(AtomicUsize::new(0)));
  push_panicking(&mut stack, &dropped);
  push_panicking(&mut stack, &dropped);
  stack.push(Box::new(|_, _| Ok(())));
  let running = stack.take_running();

  drop(stack);

  assert_eq!(dropped.load(Ordering::SeqCst), 2, "each frame below the running one goes");
  assert!(matches!(running, Running::Frame { index: 2, .. }), "the running frame is with its caller");
}
