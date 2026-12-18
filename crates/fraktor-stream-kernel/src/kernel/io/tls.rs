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

//! Sans-IO TLS graph stage (`impl/io/TlsGraphStage.scala`, `SslTlsOptions.scala`).

mod tls_closing;
mod tls_inbound;
mod tls_stage;
mod tls_stage_core;

pub use tls_closing::TlsClosing;
pub use tls_inbound::TlsInbound;
pub use tls_stage::TlsStage;
use tls_stage_core::TlsStageCore;
