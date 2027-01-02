// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/io/InetSocketOptionSpec.scala`.
//!
//! The case of the socket option APIs. The other three (`:33`, `:46` and `:59`) read `SO_REUSEPORT` back
//! from a socket of the operating system, and come with the transport that opens one.

use fraktor_actor_port::io::{
  options::{InetSocketOption, SocketOption},
  udp::UdpSocketOption,
};

// Inet.SO.ReusePort: be available through the Java TCP and UDP socket option APIs
#[test]
fn be_available_through_the_tcp_and_udp_socket_option_apis() {
  assert_eq!(
    SocketOption::from(InetSocketOption::ReusePort(true)),
    SocketOption::Inet(InetSocketOption::ReusePort(true))
  );
  assert_eq!(
    UdpSocketOption::from(InetSocketOption::ReusePort(false)),
    UdpSocketOption::Inet(InetSocketOption::ReusePort(false))
  );
}
