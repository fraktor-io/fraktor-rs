// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::GraphFragment;
use crate::kernel::{
  graph_ops::GraphDsl,
  sync::{Arc, LockCell},
};

fn observing_fragment(seen: &Arc<LockCell<Option<bool>>>) -> GraphFragment<(), ()> {
  let seen = seen.clone();
  GraphFragment::new(move |_builder, attributes| {
    let is_async = attributes.is_async();
    seen.with(|slot| *slot = Some(is_async));
    Ok(((), ()))
  })
}

#[test]
fn nested_fragment_inherits_the_enclosing_attributes() {
  let seen = Arc::new(LockCell::new(None));
  let inner = observing_fragment(&seen);
  let outer =
    GraphFragment::new(move |builder, attributes| inner.add_with_attributes(builder, attributes)).async_boundary();

  outer.add_to(&mut GraphDsl::new()).unwrap();

  assert_eq!(seen.with(|slot| *slot), Some(true));
}

#[test]
fn a_fragment_installed_on_its_own_inherits_nothing() {
  let seen = Arc::new(LockCell::new(None));

  observing_fragment(&seen).add_to(&mut GraphDsl::new()).unwrap();

  assert_eq!(seen.with(|slot| *slot), Some(false));
}
