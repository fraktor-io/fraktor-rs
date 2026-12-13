// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The reason a coordinated shutdown was started.

use core::any::Any;
use core::fmt::Debug;

/// The reason a coordinated shutdown was started.
///
/// Mirrors `CoordinatedShutdown.Reason`
/// (`actor/src/main/scala/org/apache/pekko/actor/CoordinatedShutdown.scala:116`).
/// The settings look up reason-specific overrides by the reason's concrete
/// type, as the original looks them up by the reason's class name.
pub trait Reason: Any + Send + Sync + Debug {}
