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

//! Ordered `mapAsync` (`MapAsync`, `Ops.scala:1321-1490`): the stage, its read-only status
//! view, and the holder of one in-flight element.

mod holder;
mod map_async_stage;
mod map_async_status;

use holder::MapAsyncHolder;
pub use map_async_stage::MapAsyncStage;
pub use map_async_status::MapAsyncStatus;
