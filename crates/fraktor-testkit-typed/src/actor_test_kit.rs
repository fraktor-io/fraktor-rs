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

//! The test kit that runs typed actors in a real system.

#[expect(clippy::module_inception, reason = "type-file-name requires the child file to share its module name")]
mod actor_test_kit;
mod event_stream_bridge;
mod test_kit_command;

pub use actor_test_kit::ActorTestKit;
pub(crate) use event_stream_bridge::EventStreamBridge;
pub use test_kit_command::TestKitCommand;
