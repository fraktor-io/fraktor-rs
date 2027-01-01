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

//! The serializers available by wire identifier after startup.

use alloc::{boxed::Box, collections::BTreeMap, string::String};

use fraktor_actor_domain::serialization::SerializerIdVerdict;

use crate::kernel::{drop_one_by_one::DropOneByOne, sync::Arc};

use super::{setup::SerializationSetupError, NullSerializer, Serializer, SerializerId};

pub(super) struct SerializerRegistry {
  by_id: DropOneByOne<BTreeMap<SerializerId, Arc<dyn Serializer>>>,
}

impl SerializerRegistry {
  pub(super) fn new() -> Self {
    let null = Arc::from(Box::new(NullSerializer) as Box<dyn Serializer>);
    Self { by_id: DropOneByOne(BTreeMap::from([(SerializerId::NULL, null)])) }
  }

  pub(super) fn get(&self, id: SerializerId) -> Option<&Arc<dyn Serializer>> {
    self.by_id.get(&id)
  }

  pub(super) fn register(&mut self, serializer: Arc<dyn Serializer>) -> Result<(), SerializationSetupError> {
    let id = serializer.identifier();
    let existing = self.by_id.get(&id);
    match SerializerIdVerdict::decide(existing.map(|current| Arc::ptr_eq(current, &serializer))) {
      | SerializerIdVerdict::Insert => {
        self.by_id.insert(id, serializer);
        Ok(())
      },
      | SerializerIdVerdict::AlreadySame => Ok(()),
      | SerializerIdVerdict::Conflict => {
        let current = existing.expect("a conflict has an existing owner");
        Err(SerializationSetupError::DuplicateIdentifier {
          id,
          refused: String::from(serializer.class_name()),
          owner: String::from(current.class_name()),
        })
      },
    }
  }
}
