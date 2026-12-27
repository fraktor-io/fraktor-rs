// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::{CompressionSettings, PendingLookups, TableKind};
use crate::kernel::artery::artery_settings::{AdvertisementValues, CompressionValues};

#[test]
fn each_kind_retains_every_distinct_origin_until_its_tick() {
  let settings = CompressionSettings::new(CompressionValues::default()).expect("valid compression settings");
  let mut pending = PendingLookups::default();
  for uid in 0..100 {
    pending.record(uid, TableKind::ActorRef, settings);
    pending.record(uid, TableKind::ActorRef, settings);
    pending.record(u64::MAX - uid, TableKind::Manifest, settings);
  }
  assert_eq!(pending.actor_refs, (0..100).collect());
  assert_eq!(pending.manifests, (0..100).map(|uid| u64::MAX - uid).collect());
  pending.expire(TableKind::Manifest);
  assert!(pending.manifests.is_empty());
  assert_eq!(pending.actor_refs.len(), 100);
  pending.expire(TableKind::ActorRef);
  assert!(pending.actor_refs.is_empty());
}

#[test]
fn a_disabled_kind_never_records_an_origin_or_expires_another_kind() {
  let settings = CompressionSettings::new(CompressionValues {
    actor_refs: AdvertisementValues { max: None, ..AdvertisementValues::default() },
    ..CompressionValues::default()
  })
  .expect("actor reference compression disabled");
  let mut pending = PendingLookups::default();
  pending.record(42, TableKind::ActorRef, settings);
  pending.record(42, TableKind::Manifest, settings);
  assert!(pending.actor_refs.is_empty());
  pending.expire(TableKind::ActorRef);
  assert!(pending.manifests.contains(&42));
}
