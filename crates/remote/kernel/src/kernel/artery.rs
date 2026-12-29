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

//! Artery settings and core utilities (`org.apache.pekko.remote.artery`).

pub mod artery_settings;
pub mod codec_stages;
pub mod control_stages;
pub mod handshake_stages;
mod immutable_long_map;
pub mod inbound;
pub mod lru_bounded_cache;
pub mod message_dispatcher;
pub mod outbound;
mod restart_counter;
pub mod send_queue;
mod system_uid;
pub mod tcp;
pub mod transport;

pub use immutable_long_map::ImmutableLongMap;
pub use restart_counter::RestartCounter;
pub use system_uid::SystemUid;
