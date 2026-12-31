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

//! The execution host of a single-threaded WebAssembly build.

#[cfg(not(target_arch = "wasm32"))]
use std::hash::{BuildHasher, RandomState};
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};

#[cfg(target_arch = "wasm32")]
use fraktor_actor_port::UniqueContextId;
use fraktor_actor_port::{ExecutionHost, PanicPayload};

#[cfg(target_arch = "wasm32")]
#[link(wasm_import_module = "env")]
extern "C" {
  fn host_random_u64() -> u64;
}

/// The execution host of a single-threaded WebAssembly build: one execution
/// context, no blocking, and randomness drawn from the `env.host_random_u64`
/// Wasm import (or the standard library's per-process random hash keys on
/// native targets).
///
/// This crate does not define the link symbol of the execution host: the
/// `fraktor-actor` bundle defines it once when built with the `wasm` feature
/// (#999, #1712).
pub struct WasmExecutionHost;

impl ExecutionHost for WasmExecutionHost {
  fn caller_may_block(&self) -> Option<bool> {
    Some(false)
  }

  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(1)
  }

  /// A native build, such as a replay test, may have many threads, and this host cannot tell them
  /// apart.
  #[cfg(target_arch = "wasm32")]
  fn unique_context_id(&self) -> Option<UniqueContextId> {
    // SAFETY: a Wasm instance without shared memory has one execution context, and this crate does not
    // build with the `atomics` target feature.
    Some(unsafe { UniqueContextId::new(1) })
  }

  #[cfg(target_arch = "wasm32")]
  fn random_u64(&self) -> u64 {
    // SAFETY: the host import takes no arguments and touches no module memory.
    unsafe { host_random_u64() }
  }

  /// Native builds, such as the replay tests, draw from the standard
  /// library's per-process random hash keys.
  #[cfg(not(target_arch = "wasm32"))]
  fn random_u64(&self) -> u64 {
    RandomState::new().hash_one(0_u8)
  }
}
