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

//! Actor core for fraktor-rs.

#![cfg_attr(not(feature = "std"), no_std)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

extern crate alloc;
// The kernel's unit tests run on a host with std even when the crate is built
// without it (#967, design §9.1). With the feature, std is already linked.
#[cfg(all(test, not(feature = "std")))]
extern crate std;

// Without `std` the crate names nothing of the kernel, which refers to the execution
// host that this crate defines.
#[cfg(not(feature = "std"))]
extern crate fraktor_actor_kernel as _;

#[cfg(feature = "std")]
pub mod adaptor;

#[cfg(any(feature = "std", feature = "wasm", feature = "embassy"))]
use fraktor_actor_port::define_execution_host;

/// The execution host of a build without the standard library, Wasm, or Embassy adaptor.
///
/// The final binary links exactly one host (`fraktor_actor_port::ExecutionHost`).
/// A build on the standard library, Wasm, or Embassy adaptor links that adaptor's
/// host; this one links a host that catches nothing and names no execution
/// context. The kernel then tells contexts apart by the one the boundary names
/// (`ShardBoundary::reentry_context_id`): a call back into the system from
/// `receive` reuses the permit when the boundary names the context that
/// holds it, and is refused when the boundary names none (#689).
#[cfg(not(any(feature = "std", feature = "wasm", feature = "embassy")))]
mod no_std_host {
  use alloc::boxed::Box;
  use core::any::Any;
  use fraktor_actor_port::define_execution_host;

  use fraktor_actor_port::ExecutionHost;

  /// Runs work without catching panics, which unwind or abort as the target
  /// decides, and names no execution context.
  pub(super) struct NoopExecutionHost;

  impl ExecutionHost for NoopExecutionHost {
    fn catch(&self, body: &mut dyn FnMut()) -> Result<(), Box<dyn Any + Send>> {
      body();
      Ok(())
    }

    /// Raises a panic for the value a catcher kept. Without the standard
    /// library the value itself cannot be raised, so the panic names where it
    /// came from.
    fn resume(&self, _payload: Box<dyn Any + Send>) -> ! {
      panic!("a termination callback panicked")
    }

    fn context_id(&self) -> Option<usize> {
      None
    }

    /// Panics: this stand-in host has no source of randomness, and an actor
    /// system draws its uid from one when it is created. A build without the
    /// standard library gets one from the adaptor of its platform.
    fn random_u64(&self) -> u64 {
      panic!(
        "the execution host has no source of randomness to draw the actor system's uid from: build with the `std` \
         feature (fraktor-actor-adaptor-std provides it); an adaptor for a target without std is still to come"
      )
    }
  }

  define_execution_host!(NoopExecutionHost);
}

// The final binary links exactly one execution host
// (`fraktor_actor_port::ExecutionHost`), and this crate alone defines it, with
// the host of the build its features select (design §2.8, #999). A build on
// the standard library links the adaptor's host. An ask reserves its deadline on
// the scheduler of the asked system (#2475), so no host has to bring a deadline
// timer. `links` in Cargo.toml makes Cargo refuse a second crate that would
// define the host too.
#[cfg(feature = "std")]
extern crate fraktor_actor_adaptor_std as _;

#[cfg(all(feature = "std", not(feature = "tokio")))]
define_execution_host!(fraktor_actor_adaptor_std::StdExecutionHost);

// With the Tokio adaptor the host also tells the threads that poll tasks from
// others, for every boundary (#3601).
#[cfg(feature = "tokio")]
define_execution_host!(adaptor::TokioExecutionHost);

// A single-threaded Wasm build without `std` links the Wasm adaptor's host
// (#1712). When both `std` and `wasm` are active (for example under
// `--all-features`), `std` keeps its host, whose wait signals `blocking-api`
// needs.
#[cfg(all(feature = "wasm", not(feature = "std"), not(feature = "embassy")))]
extern crate fraktor_actor_adaptor_wasm as _;

#[cfg(all(feature = "wasm", not(feature = "std"), not(feature = "embassy")))]
define_execution_host!(fraktor_actor_adaptor_wasm::WasmExecutionHost);

// An Embassy `no_std` build links the Embassy adaptor's execution host (#2063).
// When `std` is also active (for example under `--all-features` or dev-dependency
// unification), `std` keeps `StdExecutionHost`, whose wait signals
// `blocking-api` needs.
#[cfg(all(feature = "embassy", not(feature = "std"), not(feature = "wasm")))]
extern crate fraktor_actor_adaptor_embassy as _;

#[cfg(all(feature = "embassy", not(feature = "std"), not(feature = "wasm")))]
define_execution_host!(fraktor_actor_adaptor_embassy::EmbassyExecutionHost);

#[cfg(all(feature = "embassy", feature = "wasm", not(feature = "std")))]
compile_error!(
  "fraktor-actor features `embassy` and `wasm` are mutually exclusive without `std`: enable only one execution host feature"
);
