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

//! Pure value objects and side-effect-free judgments of the Artery remote kernel (#2404).
//!
//! This crate depends on no other crate and builds without `std` or `alloc`, so the
//! whole crate can be translated to Lean 4 with Charon and Aeneas.

#![no_std]

pub mod allow_list;
pub mod artery_codec_stage;
pub mod artery_control_stage;
pub mod artery_handshake_stage;
pub mod association_state;
pub mod compression_table;
pub mod envelope_header;
pub mod failure_detector;
pub mod flush;
pub mod framing;
pub mod handshake;
pub mod instrument_metadata;
pub mod logging_remote_instrument;
pub mod message_dispatch;
pub mod outbound_stream;
mod path_hash;
pub mod quarantine;
pub mod remote_daemon;
pub mod remote_deployer;
pub mod remote_deployment;
pub mod remote_provider;
pub mod remote_watcher;
mod resolved_reference;
mod restart_window;
pub mod settings;
pub mod shutdown;
pub mod system_message;
pub mod throwable;
pub mod timer;
pub mod tls;
pub mod wire_codec;

pub use path_hash::PathHash;
pub use resolved_reference::ResolvedReference;
pub use restart_window::RestartWindow;
