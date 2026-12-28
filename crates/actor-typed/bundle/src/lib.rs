// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! User-facing bundle of typed actors.
//!
//! It links [`fraktor_actor`], which defines the execution host of the binary and
//! holds the runtimes, with the typed layer in [`fraktor_actor_typed_kernel`].
//! With the feature `std`, which is on by default, `TypedActorBundle` starts typed
//! actor systems.
//!
//! Without `std` the crate exports no type. It then links the host that the
//! feature `wasm` or `embassy` selects, and the application gives its own shard
//! boundary to
//! [`ActorSystem::with_setup`](fraktor_actor_typed_kernel::actor_system::ActorSystem::with_setup).

#![cfg_attr(not(feature = "std"), no_std)]
#![deny(
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]
#![cfg_attr(not(test), deny(clippy::redundant_clone, clippy::unwrap_used))]

// Without `std` nothing here names these crates, and rustc would leave the
// execution host that `fraktor-actor` defines out of the binary.
extern crate fraktor_actor as _;
extern crate fraktor_actor_typed_kernel as _;

#[cfg(feature = "std")]
mod typed_actor_bundle;

#[cfg(feature = "std")]
pub use typed_actor_bundle::TypedActorBundle;
