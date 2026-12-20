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

//! Sans-IO TCP connection stage (`impl/io/TcpStages.scala`, `scaladsl/Tcp.scala`).

mod stage_signal;
mod tcp_connection_handle;
mod tcp_connection_stage;

use stage_signal::TcpStageSignal;
pub use tcp_connection_handle::TcpConnectionHandle;
pub use tcp_connection_stage::TcpConnectionStage;
