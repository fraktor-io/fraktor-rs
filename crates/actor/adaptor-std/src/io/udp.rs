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

//! UDP on the sockets of the operating system.

mod open_datagram;
mod opening;
mod std_datagram_channel;
mod std_udp_transport;

use open_datagram::OpenDatagram;
pub(super) use opening::open;
use std_datagram_channel::StdDatagramChannel;
pub use std_udp_transport::StdUdpTransport;
