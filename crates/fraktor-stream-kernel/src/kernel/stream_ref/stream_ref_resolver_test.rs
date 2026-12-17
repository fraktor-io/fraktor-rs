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

use fraktor_actor_kernel::kernel::actor::{
  actor_path::{ActorPath, RootActorPath},
  address::AddressFromUriString,
};

use crate::kernel::stream_ref::StreamRefResolver;

#[test]
fn round_trip_keeps_the_uid_fragment() {
  let resolver = StreamRefResolver::new(RootActorPath::new(AddressFromUriString::apply("pekko://sys@host1:2552")));
  let local = ActorPath::from_string("pekko://sys/user/partner#42").expect("path");
  let serialized = resolver.to_serialization_format(&local);
  assert_eq!(serialized, "pekko://sys@host1:2552/user/partner#42");
  let expected = ActorPath::from_string("pekko://sys@host1:2552/user/partner#42").expect("path");
  assert_eq!(resolver.resolve(&serialized), Some(expected));
  assert_eq!(resolver.resolve("not a path"), None);
}
