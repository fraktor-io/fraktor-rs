// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Where one DNS message ends and the next one begins on a TCP connection.
//!
//! RFC 1035 section 4.2.2 puts the length of each message before it. The functions are those of
//! `org.apache.pekko.io.dns.internal.TcpDnsClient`.

mod frame_step;
mod length_prefix;

pub use frame_step::FrameStep;
pub use length_prefix::LengthPrefix;
