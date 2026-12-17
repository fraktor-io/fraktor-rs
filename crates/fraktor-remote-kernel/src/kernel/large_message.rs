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

//! Large-message stream routing (`streamId = 3`) and lane isolation
//! (`ArteryTransport.scala:1035-1037`, `Association.scala:122-125,479-508`,
//! `ArterySettings.scala:74-78,233-245`).

mod large_message_error;
mod large_message_router;
mod stream_lane_decision;

pub use large_message_error::LargeMessageError;
pub use large_message_router::LargeMessageRouter;
pub use stream_lane_decision::StreamLaneDecision;
