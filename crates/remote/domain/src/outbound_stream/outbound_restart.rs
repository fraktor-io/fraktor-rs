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

//! How an outbound stream starts again (`Association.scala:972-988`, `1055-1080`).

/// How an outbound stream starts again after its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutboundRestart {
  /// The stream stays down.
  Never,
  /// The next message starts the stream (`lazyRestart`).
  Lazy,
  /// As [`Lazy`](Self::Lazy), while the restart counter allows it. Otherwise the system terminates.
  Counted,
}
