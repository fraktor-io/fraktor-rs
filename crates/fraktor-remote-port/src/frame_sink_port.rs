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

//! Where the framing stage delivers complete frames (`TcpFraming.scala:111-131`).

/// Receives each complete frame the TCP framing stage cuts from a connection.
pub trait FrameSinkPort {
  /// Delivers one frame of `stream_id` (`1` control, `2` ordinary, `3` large).
  fn on_frame(&mut self, stream_id: u8, frame: &[u8]);
}
