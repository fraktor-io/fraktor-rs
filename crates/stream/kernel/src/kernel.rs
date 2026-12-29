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

//! Stream kernel modules: sync, error, shape, attributes, stage, interpreter, boundary,
//! materializer, dsl.

pub mod actor_interop;
pub mod async_map;
pub mod async_time;
pub mod attributes;
pub mod boundary;
pub mod buffer;
pub mod compression;
pub mod dsl;
pub mod error;
pub mod flow_control;
pub mod framing;
pub mod fusing;
pub mod graph_ops;
pub mod hub;
pub mod interpreter;
pub mod io;
pub mod materializer;
pub mod operators;
pub mod shape;
pub mod stage;
pub mod stage_actor;
pub mod stream_ref;
pub mod substream;
pub mod supervision;
pub mod sync;
pub mod traversal;

#[cfg(test)]
mod tests;
