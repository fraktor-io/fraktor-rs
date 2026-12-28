// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../StreamDispatcherSpec.scala` (#1888, #2787, #2790).

extern crate fraktor_actor;

use std::future::ready;

use fraktor_actor_kernel::kernel::dispatch::DEFAULT_BLOCKING_IO_DISPATCHER_ID;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  materializer::StreamMaterializer,
  operators::lazy_future_unfold::UnfoldResourceSourceAsync,
};

use super::stream_system::StreamSystem;

/// `StreamDispatcherSpec.scala:24-29`.
#[test]
fn the_default_blocking_io_dispatcher_is_the_one_for_actors() {
  let mut system = StreamSystem::start();
  let lookup = |id| system.actors().lookup_dispatcher(id).expect("a configured dispatcher");
  let [stream, actor] = [DispatcherAttribute::IO_DISPATCHER, DEFAULT_BLOCKING_IO_DISPATCHER_ID].map(lookup);
  assert_eq!(stream, actor);
}

/// `StreamDispatcherSpec.scala:34-40`.
#[test]
fn the_deprecated_default_stream_io_dispatcher_is_the_one_for_actors() {
  let mut system = StreamSystem::start();
  let lookup = |id| system.actors().lookup_dispatcher(id).expect("a configured dispatcher");
  let [stream, actor] = ["pekko.stream.default-blocking-io-dispatcher", DEFAULT_BLOCKING_IO_DISPATCHER_ID].map(lookup);
  assert_eq!(stream, actor);
}

#[test]
fn default_dispatcher_attribute_matches_materializer_default() {
  assert_eq!(DispatcherAttribute::DEFAULT_DISPATCHER, "pekko.actor.default-dispatcher");
  assert_eq!(DispatcherAttribute::IO_DISPATCHER, "pekko.stream.materializer.blocking-io-dispatcher");
  assert_eq!(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME, "pekko.stream.materializer.mailbox");
  assert_eq!(
    Attributes::io_dispatcher().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::IO_DISPATCHER)
  );
  assert_eq!(DispatcherAttribute::blocking_io_or_override(&Attributes::none()), DispatcherAttribute::io_dispatcher());
  assert_eq!(
    DispatcherAttribute::blocking_io_or_override(&Attributes::dispatcher("custom")),
    DispatcherAttribute::new("custom")
  );

  let mat = StreamMaterializer::defaults();
  let disp = mat.default_attributes().mandatory_attribute::<DispatcherAttribute>().unwrap().dispatcher();
  assert_eq!(disp, DispatcherAttribute::DEFAULT_DISPATCHER);

  let blocking_mat = mat.with_attributes(Attributes::dispatcher("pekko.actor.default-blocking-io-dispatcher"));
  assert_eq!(
    blocking_mat.default_attributes().get::<DispatcherAttribute>().unwrap().dispatcher(),
    "pekko.actor.default-blocking-io-dispatcher"
  );

  let unfold = UnfoldResourceSourceAsync::new(
    || Box::pin(ready(Ok(()))),
    |_: &()| Box::pin(ready(Ok(None::<u8>))),
    |()| Box::pin(ready(Ok(()))),
  )
  .into_source();
  assert_eq!(
    unfold.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::IO_DISPATCHER)
  );
  assert!(unfold.attributes().is_async());

  let overridden = unfold.add_attributes(Attributes::dispatcher(DispatcherAttribute::DEFAULT_DISPATCHER));
  assert_eq!(
    overridden.attributes().get::<DispatcherAttribute>().map(DispatcherAttribute::dispatcher),
    Some(DispatcherAttribute::DEFAULT_DISPATCHER)
  );
}
