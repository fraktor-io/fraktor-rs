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

//! The execution host of a build with the Tokio adaptor.

use core::any::Any;
use core::fmt::Display;
use core::time::Duration;

use fraktor_actor_adaptor_std::StdExecutionHost;
use fraktor_actor_adaptor_tokio::TokioSpawner;
use fraktor_actor_port::{CompletionSignal, ExecutionHost, UniqueContextId, WakeSignal};

#[cfg(test)]
#[path = "tokio_execution_host_test.rs"]
mod tests;

/// The host of the standard library, which also knows the threads that Tokio
/// runs tasks on.
///
/// It hands everything else on to [`StdExecutionHost`], which knows no runtime.
pub(crate) struct TokioExecutionHost;

impl ExecutionHost for TokioExecutionHost {
  fn caller_may_block(&self) -> Option<bool> {
    TokioSpawner::caller_may_block()
  }

  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn Any + Send>> {
    StdExecutionHost.catch(body)
  }

  fn resume(&self, payload: Box<dyn Any + Send>) -> ! {
    StdExecutionHost.resume(payload)
  }

  #[inline]
  fn context_id(&self) -> Option<usize> {
    StdExecutionHost.context_id()
  }

  fn unique_context_id(&self) -> Option<UniqueContextId> {
    StdExecutionHost.unique_context_id()
  }

  fn is_context_live(&self, context_id: usize) -> Option<bool> {
    StdExecutionHost.is_context_live(context_id)
  }

  fn wait_time(&self) -> Option<Duration> {
    StdExecutionHost.wait_time()
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    StdExecutionHost.new_wait_signal()
  }

  fn new_completion_signal(&self) -> Option<Box<dyn CompletionSignal>> {
    StdExecutionHost.new_completion_signal()
  }

  fn write_standard_out(&self, line: &str) {
    StdExecutionHost.write_standard_out(line);
  }

  fn write_standard_err(&self, line: &str) {
    StdExecutionHost.write_standard_err(line);
  }

  fn random_u64(&self) -> u64 {
    StdExecutionHost.random_u64()
  }

  fn wall_clock_millis(&self) -> Option<i64> {
    StdExecutionHost.wall_clock_millis()
  }

  fn current_thread_name(&self) -> Option<String> {
    StdExecutionHost.current_thread_name()
  }

  fn capture_stack_trace(&self) -> Option<Box<dyn Display + Send + Sync>> {
    StdExecutionHost.capture_stack_trace()
  }

  fn utc_offset_seconds(&self, epoch_millis: i64) -> Option<i32> {
    StdExecutionHost.utc_offset_seconds(epoch_millis)
  }
}
