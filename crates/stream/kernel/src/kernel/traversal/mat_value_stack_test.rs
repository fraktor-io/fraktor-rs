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

use alloc::string::String;
use std::{
  env,
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use super::MatValueStack;
use crate::kernel::{sync::Arc, traversal::MatValue};

const IN_CHILD: &str = "FRAKTOR_MAT_VALUE_STACK_CHILD";
const NAME: &str = "kernel::traversal::mat_value_stack::tests::a_stack_that_is_given_up_drops_every_value";

/// A materialized value of the user. Its drop counts itself and panics, also while another panic unwinds.
struct Bomb(Arc<AtomicUsize>);

impl Drop for Bomb {
  fn drop(&mut self) {
    panic!("the drop of value {} panics (expected)", self.0.fetch_add(1, Ordering::SeqCst));
  }
}

// A second panic while the first one unwinds would abort the process, so the case runs in a child process.
#[test]
fn a_stack_that_is_given_up_drops_every_value() {
  if env::var_os(IN_CHILD).is_none() {
    let child = Command::new(env::current_exe().expect("the path of this test binary"))
      .args(["--exact", NAME, "--nocapture"])
      .env(IN_CHILD, "1")
      .output()
      .expect("the test binary runs again");
    let (stdout, stderr) = (String::from_utf8_lossy(&child.stdout), String::from_utf8_lossy(&child.stderr));
    assert!(child.status.success() && stdout.contains("1 passed"), "{}:\n{stdout}\n{stderr}", child.status);
    return;
  }
  let drops = Arc::new(AtomicUsize::new(0));
  let mut stack = MatValueStack::default();
  for _ in 0..3 {
    stack.push_atomic(MatValue::new(Bomb(drops.clone()))).expect("room on the stack");
  }
  drop(stack);
  assert_eq!(drops.load(Ordering::SeqCst), 3);
}
