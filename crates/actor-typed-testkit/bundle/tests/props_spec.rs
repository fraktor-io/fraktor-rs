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

// Ported from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f),
// actor-typed-tests/src/test/scala/org/apache/pekko/actor/typed/PropsSpec.scala.

use fraktor_actor_typed_kernel::props::{DispatcherSelector, Props};

fn dispatcher_first() -> Props {
  Props::empty().with_dispatcher_from_config("pool").with_dispatcher_default()
}

// "A Props" must "get first dispatcher".
#[test]
fn a_props_must_get_first_dispatcher() {
  let props = dispatcher_first();
  assert_eq!(props.first_dispatcher(), Some(&DispatcherSelector::default_dispatcher()));
  assert_eq!(props.first_dispatcher_or_default(), DispatcherSelector::default_dispatcher());
}

// "A Props" must "yield all configs of some type".
#[test]
fn a_props_must_yield_all_configs_of_some_type() {
  let props = dispatcher_first();
  assert_eq!(
    props.all_dispatchers(),
    vec![DispatcherSelector::default_dispatcher(), DispatcherSelector::from_config("pool")]
  );
}
