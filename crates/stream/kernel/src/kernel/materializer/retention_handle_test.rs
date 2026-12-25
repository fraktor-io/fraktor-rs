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

use alloc::sync::Arc as StdArc;

use super::RetentionHandle;
use crate::kernel::{materializer::RetainedRegistry, sync::Arc};

#[test]
fn a_boundary_released_between_two_registries_is_reported_to_the_move() {
  let (source, target) = (Arc::new(RetainedRegistry::new()), Arc::new(RetainedRegistry::new()));
  let handle = RetentionHandle::new(1, Arc::downgrade(&source));
  assert!(!handle.relocate(Arc::downgrade(&target)), "a retained boundary stays in its new registry");

  handle.release();

  assert!(handle.relocate(Arc::downgrade(&source)), "the move must remove a boundary that ended meanwhile");
}

#[test]
fn release_follows_the_boundary_into_its_new_registry() {
  let target = Arc::new(RetainedRegistry::new());
  let resource = StdArc::new(());
  let Ok(handle) = RetainedRegistry::try_retain_with_hooks(&target, resource.clone(), None, None) else {
    panic!("an open registry retains");
  };
  let moved = RetentionHandle::new(handle.id, Arc::downgrade(&Arc::new(RetainedRegistry::new())));
  assert!(!moved.relocate(Arc::downgrade(&target)));

  moved.release();

  assert_eq!(target.len(), 0);
  assert_eq!(StdArc::strong_count(&resource), 1);
}
