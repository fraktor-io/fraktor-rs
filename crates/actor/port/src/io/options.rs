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

//! Socket options as values. The host applies them.

mod inet_socket_option;
mod option_phase;
mod socket_buffer_size;
mod socket_option;
mod socket_options;
mod tcp_socket_option;

pub use inet_socket_option::InetSocketOption;
pub use option_phase::OptionPhase;
pub use socket_buffer_size::SocketBufferSize;
pub use socket_option::SocketOption;
pub use socket_options::SocketOptions;
pub use tcp_socket_option::TcpSocketOption;
