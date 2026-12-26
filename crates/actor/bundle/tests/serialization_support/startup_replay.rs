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
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails, SerializerFactoryContext},
    DeserializeContext, SerializableType, Serialization, SerializationError, SerializationExtension,
    SerializationSettings, Serializer, SerializerId,
  },
};

use crate::{Action, Failure, Phase, Reply, Snapshot};

const USER_ID: SerializerId = SerializerId::new(12);
const FACTORY_PANIC: &str = "serialization factory panic";

#[derive(Default)]
struct Probe {
  published_on_entry: Vec<bool>,
  claims: Vec<u8>,
  retained_reentry: bool,
}

struct Candidate {
  value: u8,
  probe: Arc<Mutex<Probe>>,
}

impl Serializer for Candidate {
  fn identifier(&self) -> SerializerId {
    self.probe.lock().unwrap().claims.push(self.value);
    USER_ID
  }

  fn class_name(&self) -> &str {
    match self.value {
      | 1 => "CandidateA",
      | _ => "CandidateB",
    }
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _message: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(vec![self.value])
  }

  fn deserialize_binary(
    &self,
    _bytes: &[u8],
    _manifest: Option<&SerializableType>,
    _cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(self.value))
  }
}

pub(crate) struct StartupReplay {
  probe: Arc<Mutex<Probe>>,
  system: Result<ActorSystem, Failure>,
  claims_read: usize,
  first_claim: u8,
  seen_failure: Failure,
}

impl StartupReplay {
  pub(crate) fn run(actions: &[Action], start: impl FnOnce(ActorSystemSetup) -> ActorSystem) -> Self {
    let probe = Arc::new(Mutex::new(Probe::default()));
    let factory_probe = Arc::clone(&probe);
    let claims = actions
      .iter()
      .filter_map(|action| match action {
        | Action::Claim(value) => Some(*value),
        | _ => None,
      })
      .collect::<Vec<_>>();
    let reenter = actions.contains(&Action::Reenter);
    let panics = actions.contains(&Action::Panic);
    let setup = SerializationSetup::new(move |cx| {
      let system = cx.system();
      let published = system.has_extension(&SerializationExtension);
      factory_probe.lock().unwrap().published_on_entry.push(published);
      if reenter {
        Self::try_reenter(system, &factory_probe);
      }
      assert!(!panics, "{FACTORY_PANIC}");
      Self::details(cx, &claims, &factory_probe)
    });
    let mut config = SerializationSettings::default();
    if actions.contains(&Action::Missing) {
      config = config.with_serializer("absent", "unregistered.factory");
    }
    let setup = ActorSystemSetup::empty().with_setup(config).with_setup(setup);
    let started = catch_unwind(AssertUnwindSafe(|| start(setup)));
    let system = started.map_err(|error| {
      let text = error
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| error.downcast_ref::<&str>().copied())
        .expect("a startup panic message");
      Self::decode_failure(text)
    });
    Self { probe, system, claims_read: 0, first_claim: 0, seen_failure: Failure::None }
  }

  fn details(
    cx: &mut SerializerFactoryContext<'_>,
    claims: &[u8],
    probe: &Arc<Mutex<Probe>>,
  ) -> Vec<SerializerDetails> {
    let candidates: [Arc<dyn Serializer>; 2] =
      [1, 2].map(|value| Arc::new(Candidate { value, probe: Arc::clone(probe) }) as Arc<dyn Serializer>);
    if claims == [1, 2] {
      // Candidate 2's direct binding survives the alias replacement by candidate 1.
      let bound = cx.types().register::<u8>("example.ShadowedCandidate");
      return vec![
        SerializerDetails::new("candidate", Arc::clone(&candidates[1]), vec![bound]),
        SerializerDetails::new("candidate", Arc::clone(&candidates[0]), Vec::new()),
      ];
    }
    claims
      .iter()
      .enumerate()
      .map(|(alias, &value)| {
        SerializerDetails::new(
          &format!("candidate-{alias}"),
          Arc::clone(&candidates[usize::from(value) - 1]),
          Vec::new(),
        )
      })
      .collect()
  }

  fn try_reenter(system: &mut ActorSystem, probe: &Mutex<Probe>) {
    let first = system.extension(&SerializationExtension).err();
    let second = system.register_extension(&SerializationExtension).err();
    let same_failure = first
      .filter(|error| error.cause_name() == "SerializationSetupError")
      .is_some_and(|error| second.as_ref() == Some(&error));
    probe.lock().unwrap().retained_reentry = same_failure;
  }

  fn decode_failure(text: &str) -> Failure {
    if text.contains("Serializer identifier [12]") && text.contains("is not unique") {
      Failure::DuplicateId
    } else if text.contains("SerializationSetupError") && text.contains("SerializationExtension from its constructor") {
      Failure::Reentry
    } else if text.contains("ClassNotFoundException") && text.contains("unregistered.factory") {
      Failure::FactoryMissing
    } else if text == FACTORY_PANIC {
      Failure::FactoryPanic
    } else {
      panic!("unexpected factory failure: {text}");
    }
  }

  pub(crate) fn observe(&mut self, action: Action) -> Snapshot {
    let mut reply = Reply::NoLookup;
    let phase = match action {
      | Action::Init => Phase::Absent,
      | Action::Start => {
        assert_eq!(self.probe.lock().unwrap().published_on_entry, [false]);
        Phase::Creating
      },
      | Action::Claim(value) => self.claim(value),
      | Action::Reenter | Action::Finish | Action::Missing | Action::Panic => self.completed(),
      | Action::Lookup => {
        reply = self.lookup();
        self.completed()
      },
    };
    Snapshot { phase, owner: self.first_claim, failure: self.seen_failure, reply }
  }

  fn claim(&mut self, value: u8) -> Phase {
    let probe = self.probe.lock().unwrap();
    assert_eq!(probe.claims.get(self.claims_read), Some(&value), "identifier callback order");
    self.claims_read += 1;
    if self.claims_read == 1 {
      self.first_claim = value;
    }
    if self.claims_read == probe.claims.len() && self.system.is_err() {
      self.seen_failure = self.system.as_ref().err().copied().unwrap();
      Phase::Failed
    } else {
      Phase::Creating
    }
  }

  fn completed(&mut self) -> Phase {
    match &self.system {
      | Ok(system) => {
        let serialization = system.extension(&SerializationExtension).unwrap();
        Self::verify_published_ids(&serialization, self.first_claim);
        Phase::Ready
      },
      | Err(failure) => {
        self.seen_failure = *failure;
        if *failure == Failure::FactoryPanic {
          Phase::Unwound
        } else {
          Phase::Failed
        }
      },
    }
  }

  fn lookup(&mut self) -> Reply {
    if let Ok(system) = &mut self.system {
      let found = system.extension(&SerializationExtension).unwrap();
      let registered = system.register_extension(&SerializationExtension).unwrap();
      assert!(Arc::ptr_eq(&found, &registered));
      Reply::Found
    } else {
      assert!(self.probe.lock().unwrap().retained_reentry);
      Reply::RetainedReentry
    }
  }

  fn verify_published_ids(serialization: &Serialization, expected: u8) {
    for id in [SerializerId::NULL, SerializerId::BYTES] {
      assert_eq!(serialization.serializer_by_identity(id).unwrap().identifier(), id);
    }
    let candidate = serialization.serializer_by_identity(USER_ID).unwrap();
    assert_eq!(candidate.to_binary(&Message::new(())).unwrap(), [expected]);
  }
}
