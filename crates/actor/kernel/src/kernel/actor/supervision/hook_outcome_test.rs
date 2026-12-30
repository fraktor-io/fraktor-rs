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

use alloc::{boxed::Box, string::String};
use core::{error::Error, fmt};

use fraktor_actor_domain::supervision::HookOutcomeResolution;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};

use crate::kernel::{
  actor::supervision::{
    run_actor_hook, ActorError, ActorHookFailure, ErrorCause, FailureCause, FailureDescriptions, FailureKind,
    HookOutcome,
  },
  tests::UnwindCatcher,
};

use core::any;
use std::panic;
impl HookOutcome {
  pub(crate) fn into_failure_cause(self, kind: FailureKind) -> Option<FailureCause> {
    match self {
      | Self::Completed => None,
      | Self::Failed(failure) => {
        let ActorHookFailure { message, cause, .. } = *failure;
        Some(FailureCause::thrown(kind, message, cause.map(ErrorCause::from_actor_error)))
      },
    }
  }
}

mod actor_error_supervision_mbt_test;

#[derive(Debug, PartialEq, Eq)]
struct DomainFailure(u32);

impl fmt::Display for DomainFailure {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "domain failure {}", self.0)
  }
}

impl Error for DomainFailure {}

struct PanicAfterBodyCatcher;

impl FailureCatcher for PanicAfterBodyCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Failed {
      message: Some(String::from("catcher panic")),
      cause_type: any::type_name::<&str>(),
      payload: Some(Box::new("catcher panic")),
    }
  }
}

#[test]
fn no_std_without_catcher_converges_actor_error_into_failed_outcome() {
  let completed = run_actor_hook(None, None, false, || Ok(()));
  assert!(matches!(completed, HookOutcome::Completed));

  let spurious_dp = run_actor_hook(None, None, true, || Ok(()));
  assert!(matches!(spurious_dp, HookOutcome::Completed));

  let failed = run_actor_hook(None, None, false, || Err(ActorError::from(DomainFailure(11))));
  match &failed {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::ActorError);
      assert_eq!(failure.message.as_deref(), Some("domain failure 11"));
      assert_eq!(failure.cause_type, core::any::type_name::<DomainFailure>());
      let cause = failure.cause.as_ref().expect("ActorError must populate ErrorCause");
      assert!(cause.is::<DomainFailure>());
    },
    | HookOutcome::Completed => panic!("Err(ActorError) must not complete under no_std"),
  }

  let failure_cause = failed.into_failure_cause(FailureKind::MessageHandling).expect("must produce FailureCause");
  assert!(failure_cause.is::<DomainFailure>());
  assert_eq!(failure_cause.with_ref::<DomainFailure, _>(|e| e.0).expect("shared never busy"), Some(11));

  let death_pact = run_actor_hook(None, None, true, || Err(ActorError::from(DomainFailure(12))));
  match &death_pact {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::DeathPact);
      assert_eq!(failure.message.as_deref(), Some("domain failure 12"));
      assert_eq!(failure.cause_type, core::any::type_name::<DomainFailure>());
      assert!(failure.cause.as_ref().is_some_and(|c| c.is::<DomainFailure>()));
    },
    | HookOutcome::Completed => panic!("DeathPact must preserve failed outcome"),
  }
  let dp_cause = death_pact.into_failure_cause(FailureKind::DeathPact).expect("DeathPact carries FailureCause");
  assert!(dp_cause.is::<DomainFailure>());
  assert_eq!(dp_cause.with_ref::<DomainFailure, _>(|e| e.0).expect("shared never busy"), Some(12));
}

#[test]
fn std_catcher_converges_both_actor_error_and_panic_with_panic_precedence() {
  let catcher = UnwindCatcher;

  let err_outcome = run_actor_hook(Some(&catcher), None, false, || Err(ActorError::from(DomainFailure(21))));
  match err_outcome {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::ActorError);
      assert_eq!(failure.message.as_deref(), Some("domain failure 21"));
      assert_eq!(failure.cause_type, core::any::type_name::<DomainFailure>());
      assert!(failure.cause.as_ref().is_some_and(|c| c.is::<DomainFailure>()));
    },
    | HookOutcome::Completed => panic!("Err(ActorError) must fail under std catcher"),
  }

  let panic_outcome = run_actor_hook(Some(&catcher), None, false, || -> Result<(), ActorError> {
    panic!("std boom");
  });
  match panic_outcome {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::Panic);
      assert_eq!(failure.message.as_deref(), Some("std boom"));
      assert_eq!(failure.cause_type, core::any::type_name::<&str>());
      assert!(failure.cause.as_ref().is_some_and(|c| c.is::<&'static str>()));
    },
    | HookOutcome::Completed => panic!("panic must fail under std catcher"),
  }

  let panic_over_err =
    run_actor_hook(Some(&PanicAfterBodyCatcher), None, false, || Err(ActorError::from(DomainFailure(99))));
  match panic_over_err {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::Panic);
      assert_eq!(failure.message.as_deref(), Some("catcher panic"));
    },
    | HookOutcome::Completed => panic!("panic over error must fail"),
  }

  let panic_death_pact = run_actor_hook(Some(&catcher), None, true, || -> Result<(), ActorError> {
    panic!("death pact boom");
  });
  match &panic_death_pact {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::DeathPact);
      assert_eq!(failure.message.as_deref(), Some("death pact boom"));
      assert!(failure.cause.as_ref().is_some_and(|c| c.is::<&'static str>()));
    },
    | HookOutcome::Completed => panic!("panic DeathPact must preserve failed outcome"),
  }
}

#[test]
fn hook_outcome_fits_in_a_single_pointer_word() {
  assert_eq!(size_of::<HookOutcome>(), size_of::<usize>());
}

#[test]
fn run_actor_hook_with_descriptions_describes_listed_panics_and_returned_panics_lazily() {
  let catcher = UnwindCatcher;
  let descriptions = FailureDescriptions::empty().with::<DomainFailure>();

  let ok = run_actor_hook(Some(&catcher), Some(&descriptions), false, || Ok(()));
  assert!(matches!(ok, HookOutcome::Completed));

  let panicked = run_actor_hook(Some(&catcher), Some(&descriptions), false, || -> Result<(), ActorError> {
    panic::panic_any(DomainFailure(42))
  });
  match panicked {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::Panic);
      assert_eq!(failure.message.as_deref(), Some("domain failure 42"));
      assert_eq!(failure.cause_type, any::type_name::<DomainFailure>());
      assert!(failure.cause.as_ref().is_some_and(|c| c.is::<DomainFailure>()));
    },
    | HookOutcome::Completed => panic!("listed panic must fail"),
  }

  let returned_panic = run_actor_hook(Some(&catcher), Some(&descriptions), false, || {
    Err(ActorError::from_panic_payload(Box::new(DomainFailure(77))))
  });
  match returned_panic {
    | HookOutcome::Failed(failure) => {
      assert_eq!(failure.resolution, HookOutcomeResolution::Panic);
      assert_eq!(failure.message.as_deref(), Some("domain failure 77"));
      assert_eq!(failure.cause_type, any::type_name::<DomainFailure>());
      assert!(failure.cause.as_ref().is_some_and(|c| c.is::<DomainFailure>()));
    },
    | HookOutcome::Completed => panic!("returned undescribed panic must fail under catcher"),
  }
}
