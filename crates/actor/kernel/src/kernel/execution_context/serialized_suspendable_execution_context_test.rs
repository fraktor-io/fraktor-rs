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

//! Runs a context on an underlying context that runs each task inside
//! `execute`, and on one that records the reported panics.

use alloc::{boxed::Box, string::String, vec::Vec};
use core::{
  any::{self, Any},
  num::NonZeroUsize,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{panic::panic_any, sync::Mutex};

use super::SerializedSuspendableExecutionContext;
use crate::kernel::{actor::scheduler::TaskExecutor, sync::Arc};

/// Runs each task inside `execute`, recording how deep the calls nest.
#[derive(Default)]
struct InlineContext {
  depth: AtomicUsize,
  deepest: AtomicUsize,
  submissions: AtomicUsize,
  causes: Mutex<Vec<(Option<String>, &'static str)>>,
}

impl TaskExecutor for InlineContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    self.submissions.fetch_add(1, Ordering::SeqCst);
    let depth = self.depth.fetch_add(1, Ordering::SeqCst) + 1;
    self.deepest.fetch_max(depth, Ordering::SeqCst);
    task();
    self.depth.fetch_sub(1, Ordering::SeqCst);
  }

  fn report_failure_with_cause(
    &self,
    message: Option<&str>,
    cause_type: &'static str,
    _cause: Option<Box<dyn Any + Send>>,
  ) {
    self.causes.lock().expect("causes lock").push((message.map(String::from), cause_type));
  }
}

fn serialized(throughput: usize, context: &Arc<InlineContext>) -> SerializedSuspendableExecutionContext {
  let throughput = NonZeroUsize::new(throughput).expect("a positive throughput");
  SerializedSuspendableExecutionContext::new(throughput, context.clone())
}

#[test]
fn an_inline_context_runs_sweeps_one_after_another() {
  let context = Arc::new(InlineContext::default());
  let sec = serialized(1, &context);
  let ran = Arc::new(AtomicUsize::new(0));
  sec.suspend();
  for _ in 0..1000 {
    let ran = ran.clone();
    sec.execute(Box::new(move || {
      ran.fetch_add(1, Ordering::SeqCst);
    }));
  }
  sec.resume();
  assert_eq!(ran.load(Ordering::SeqCst), 1000);
  assert!(sec.is_empty());
  assert_eq!(context.submissions.load(Ordering::SeqCst), 1000, "one submission per sweep of one task");
  assert_eq!(context.deepest.load(Ordering::SeqCst), 1, "no sweep runs inside another");
}

#[test]
fn a_panic_is_reported_under_the_type_of_its_payload() {
  let context = Arc::new(InlineContext::default());
  let sec = serialized(3, &context);
  sec.suspend();
  sec.execute(Box::new(|| panic!("text")));
  sec.execute(Box::new(|| panic!("{}", String::from("formatted"))));
  sec.execute(Box::new(|| panic_any(7_u32)));
  sec.resume();
  let causes = context.causes.lock().expect("causes lock").clone();
  assert_eq!(
    causes,
    [
      (Some(String::from("text")), any::type_name::<&str>()),
      (Some(String::from("formatted")), any::type_name::<String>()),
      (None, any::type_name::<Box<dyn Any + Send>>()),
    ]
  );
  assert_eq!(context.submissions.load(Ordering::SeqCst), 1, "the sweep goes on after each panic");
}
