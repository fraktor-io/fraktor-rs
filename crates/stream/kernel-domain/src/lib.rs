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

//! Pure value objects and side-effect-free judgments of the stream kernel (#1884).
//!
//! This crate depends on no other crate and builds without `std`, so the whole
//! crate can be translated to Lean 4 with Charon and Aeneas.

#![no_std]
#![deny(missing_docs, clippy::missing_errors_doc, clippy::missing_panics_doc, clippy::missing_safety_doc)]

extern crate alloc;

pub mod actor_interop;
pub mod async_slots;
pub mod async_time;
pub mod attributes;
pub mod boundary;
pub mod buffer;
pub mod buffering;
pub mod byte_string_parser;
pub mod compression;
pub mod converters;
pub mod file_io;
pub mod framing;
pub mod graph_ops;
pub mod hub;
pub mod interpreter;
pub mod lifecycle;
pub mod port;
pub mod substream;
pub mod supervision;
pub mod tcp;
pub mod termination_signal;
pub mod tls;
pub mod traversal;
