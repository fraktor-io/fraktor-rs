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

//! Closure-backed [`SchedulerTask`] wrapper.

use alloc::boxed::Box;

use super::SchedulerTask;

/// Adapts a closure into a [`SchedulerTask`], with optional cancellation
/// callback and run-on-close semantics.
pub struct FnSchedulerTask<F>
where
  F: Fn() + Send + Sync,
{
  run_fn: F,
  on_cancel: Option<Box<dyn Fn() + Send + Sync>>,
  run_on_close: bool,
}

impl<F> FnSchedulerTask<F>
where
  F: Fn() + Send + Sync,
{
  /// Creates a task that runs `run_fn` with no cancellation callback.
  pub fn new(run_fn: F) -> Self {
    Self { run_fn, on_cancel: None, run_on_close: false }
  }

  /// Creates a task that invokes `on_cancel` if cancelled before execution.
  pub fn with_on_cancel<C>(run_fn: F, on_cancel: C) -> Self
  where
    C: Fn() + Send + Sync + 'static,
  {
    Self { run_fn, on_cancel: Some(Box::new(on_cancel)), run_on_close: false }
  }

  /// Creates a task that runs synchronously when the scheduler closes.
  pub fn run_on_close(run_fn: F) -> Self {
    Self { run_fn, on_cancel: None, run_on_close: true }
  }
}

impl<F> SchedulerTask for FnSchedulerTask<F>
where
  F: Fn() + Send + Sync,
{
  fn run(&self) {
    (self.run_fn)();
  }

  fn cancelled(&self) {
    if let Some(ref on_cancel) = self.on_cancel {
      on_cancel();
    }
  }

  fn runs_on_close(&self) -> bool {
    self.run_on_close
  }
}
