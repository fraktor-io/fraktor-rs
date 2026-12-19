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

//! What Dave asks HAL to do in the typed `ActorContext::ask_with_status` example.

/// A request about the pod bay doors.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DoorRequest {
  /// Ask whether the doors are open. HAL answers with a success.
  CheckStatus,
  /// Ask HAL to open the doors. HAL answers with an error message.
  Open,
}
