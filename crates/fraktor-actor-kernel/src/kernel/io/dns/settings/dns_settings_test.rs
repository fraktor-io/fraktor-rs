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
// Copyright 2017 The Netty Project
//
// The Netty Project licenses this file to you under the Apache License,
// version 2.0 (the "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for [`DnsSettings`](super::DnsSettings).

use core::net::{IpAddr, SocketAddr};

use super::DnsSettings;

// The original's `object DnsSettings` has no fields; the port keeps that shape
// so a value can be built and matched as a unit, and the parser stays
// unchanged. A struct that gained a field would break the fieldless pattern.
#[test]
fn the_fieldless_type_is_a_buildable_value_and_keeps_the_parser() {
  let settings = DnsSettings;
  let DnsSettings = settings;
  assert_eq!(
    DnsSettings::parse_nameserver_address("8.8.8.8"),
    Ok(SocketAddr::new("8.8.8.8".parse::<IpAddr>().unwrap(), 53))
  );
}
