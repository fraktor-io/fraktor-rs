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
//! The crate exports no type. An application links it with
//! `use fraktor_actor_typed as _;` and starts its systems with
//! [`ActorSystem::create`](fraktor_actor_typed_kernel::actor_system::ActorSystem::create).
//! With the feature `std`, which is on by default, those systems run on threads of
//! their own.
//!
//! Without `std` the crate links the host that the feature `wasm` or `embassy`
//! selects, and no default runtime. The application then gives its own shard boundary
//! to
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

// Nothing here names these crates, and rustc would leave the execution host and the
// default runtime that `fraktor-actor` defines out of the binary.
extern crate fraktor_actor as _;
extern crate fraktor_actor_typed_kernel as _;
