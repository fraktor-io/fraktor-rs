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

//! Pure value objects and side-effect-free judgments of cluster sharding (#884).
//!
//! - [`allocation`]: where a new shard goes, and which shards a rebalance round moves.
//! - [`coordinator`]: the state of the shard coordinator and the events that change it.
//! - [`entity`]: the states of an entity in a shard and the transitions between them.
//!
//! This crate depends on no other crate. Regions, shards and application versions are type parameters, and the
//! actors that own the state apply what this crate decides.

#![no_std]
#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

extern crate alloc;

pub mod allocation;
pub mod coordinator;
pub mod entity;
