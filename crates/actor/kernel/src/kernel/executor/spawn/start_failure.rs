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
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Why starting an attached child failed.

use fraktor_actor_port::PanicPayload;

use crate::kernel::actor::actor_system::RejectedExecutionException;
use crate::kernel::actor::error::ConfigurationException;

/// What `RepointableActorRef.point` throws to the parent that starts a child.
pub(in super::super) enum StartFailure {
  /// The dispatcher's executor refused the child's first run.
  Rejected(RejectedExecutionException),
  /// A routee of an attached pool was refused, before the head started.
  Configuration(ConfigurationException),
  /// Starting the child, or routing what it held, threw this payload.
  Thrown(PanicPayload),
}
