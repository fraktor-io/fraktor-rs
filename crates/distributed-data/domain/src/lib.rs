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

//! Pure replicated data types and side-effect-free judgments of distributed data (#884).
//!
//! This crate depends on no other crate. A caller supplies the key of a node, the wall clock and the
//! [`VersionCounter`](version_vector::VersionCounter) of its process, and the replicator applies what
//! this crate decides. An operation changes a value in place, and a merge answers whether it changed
//! anything.

#![no_std]

extern crate alloc;

mod join_map;
pub mod lww_register;
mod majority;
pub mod pruning_state;
pub mod version_vector;

pub use majority::majority_size;
