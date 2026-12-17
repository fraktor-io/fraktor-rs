// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Artery flush duplication across inbound lanes and shutdown flush draining
//! (`Codecs.scala:797-857`, `FlushOnShutdown.scala:30-101`).

mod duplicate_flush_stage;
mod flush_item;
mod flush_on_shutdown_coordinator;
mod flush_shutdown_state;

pub use duplicate_flush_stage::DuplicateFlushStage;
pub use flush_item::FlushItem;
pub use flush_on_shutdown_coordinator::FlushOnShutdownCoordinator;
pub use flush_shutdown_state::FlushShutdownState;
