// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pekko v2.0.0:
//! `coordination/src/test/java/org/apache/pekko/coordination/lease/javadsl/LeaseProviderTest.java`
//!
//! It runs with the configuration of `LeaseProviderSpec`, as the original does (`:28`).

use std::sync::Arc;

use fraktor_coordination::lease::Lease;

use crate::{
  host::TestSystem,
  lease_provider_spec::{provider, setup},
};

/// Asserts the names of a lease, and one property of its section.
fn assert_settings(lease: &dyn Lease, lease_name: &str, owner_name: &str, property: (&str, &str)) {
  let settings = lease.settings();
  assert_eq!((settings.lease_name(), settings.owner_name()), (lease_name, owner_name));
  assert_eq!(settings.lease_config().property(property.0), Some(property.1));
}

// LeaseProviderTest: loadLeaseImpl (lines 37-51)
#[test]
fn load_lease_impl() {
  let system = TestSystem::new(setup(&Arc::default()));

  let lease_a = provider(&system).get_lease("a", "lease-a", "owner1").expect("lease a");
  assert_settings(lease_a.as_ref(), "a", "owner1", ("key1", "value1"));

  let lease_b = provider(&system).get_lease("b", "lease-b", "owner2").expect("lease b");
  assert_settings(lease_b.as_ref(), "b", "owner2", ("key2", "value2"));
}
