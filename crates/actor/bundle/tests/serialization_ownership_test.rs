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

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex, Weak,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationExtension, Serializer, SerializerId,
  },
};

struct DropProbe {
  system: Weak<ActorSystem>,
  dropped_during_creation: Arc<AtomicBool>,
}

impl Drop for DropProbe {
  fn drop(&mut self) {
    let extension_absent = self.system.upgrade().is_some_and(|system| !system.has_extension(&SerializationExtension));
    self.dropped_during_creation.store(extension_absent, Ordering::SeqCst);
  }
}

impl Serializer for DropProbe {
  fn identifier(&self) -> SerializerId {
    SerializerId::BYTES
  }

  fn class_name(&self) -> &str {
    "example.DropProbe"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    panic!("startup must reject the serializer before use");
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    panic!("startup must reject the serializer before use");
  }
}

#[test]
fn failed_registration_releases_the_serializer_outside_the_registry_lock() {
  let serializer = Arc::new(Mutex::new(None));
  let observed = Arc::clone(&serializer);
  let dropped = Arc::new(AtomicBool::new(false));
  let dropped_during_creation = Arc::clone(&dropped);

  let setup = SerializationSetup::new(move |cx| {
    let view = cx.system().cached_adapter(|system| system).expect("the system has an adapter");
    let probe = Arc::new(DropProbe {
      system: Arc::downgrade(&view),
      dropped_during_creation: Arc::clone(&dropped_during_creation),
    });
    *observed.lock().unwrap() = Some(Arc::downgrade(&probe));
    vec![SerializerDetails::new("collision-with-bytes", probe, Vec::new())]
  });
  let failure = catch_unwind(AssertUnwindSafe(|| {
    ActorSystem::with_setup(
      "SerializerDrop",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(setup),
    )
  }));
  assert!(failure.is_err());
  assert!(dropped.load(Ordering::SeqCst));
  assert!(serializer.lock().unwrap().as_ref().unwrap().upgrade().is_none());
}
