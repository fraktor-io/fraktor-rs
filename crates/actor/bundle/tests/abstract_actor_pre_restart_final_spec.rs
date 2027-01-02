// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/actor/AbstractActorPreRestartFinalSpec.scala`.
//!
//! The two cases that run actors. The other four read by reflection which
//! overload of `preRestart` is `final` and which Java classes extend
//! `StashSupport`. [`Actor::pre_restart`] has no overload, and every actor has
//! [`ActorContext::stash`]; the ledger names what stands for each of them.

use std::fmt;
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, FailureCause, RestartLimit, RestartWindow, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_kit::TestProbe;

const THREE_SECONDS: Duration = Duration::from_secs(3);

#[derive(Debug)]
struct PreRestartException;

impl fmt::Display for PreRestartException {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str("test-prerestart")
  }
}

/// What `JavaStyleActor` tells of a restart.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PreRestart {
  label: &'static str,
  reason: Option<String>,
  has_message: bool,
}

/// An actor without hooks of its own, for `super.preRestart`.
struct DefaultHooks;

impl Actor for DefaultHooks {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

struct JavaStyleActor(ActorRef);

impl Actor for JavaStyleActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "crash" {
      return Err(ActorError::custom(PreRestartException));
    }
    context.tell(&self.0, message);
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let reason_message = reason.message().map(String::from);
    let told = PreRestart { label: "preRestart-Optional", reason: reason_message, has_message: message.is_some() };
    context.tell(&self.0, told);
    DefaultHooks.pre_restart(context, reason, message)
  }
}

struct StashActorWithPreRestart(ActorRef);

impl Actor for StashActorWithPreRestart {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "stash" {
      context.stash()?;
    } else if message == "unstash" {
      context.unstash_all();
    } else if message == "crash" {
      return Err(ActorError::custom(PreRestartException));
    } else {
      context.tell(&self.0, message);
    }
    Ok(())
  }

  fn pre_restart(
    &mut self,
    context: &mut ActorContext<'_>,
    reason: &FailureCause,
    message: Option<&Message>,
  ) -> Result<(), ActorError> {
    context.tell(&self.0, "preRestart-stash");
    DefaultHooks.pre_restart(context, reason, message)
  }
}

/// The original's anonymous supervisor of one child.
struct Supervisor {
  props: Props,
  child: Option<ActorRef>,
}

impl Supervisor {
  fn props(child: Props) -> Props {
    Props::new(move || Self { props: child.clone(), child: None })
  }
}

impl Actor for Supervisor {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.child = Some(context.actor_of_anonymous(self.props.clone()));
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.child.as_ref().expect("the child of pre_start").forward(message, context);
    Ok(())
  }

  fn supervisor_strategy(&self) -> SupervisorStrategy {
    SupervisorStrategy::one_for_one_with_window(RestartLimit::unlimited(), RestartWindow::Unbounded).with_decider(
      |_, cause| {
        if cause.is::<PreRestartException>() {
          Directive::Restart
        } else {
          Directive::Escalate
        }
      },
    )
  }
}

// AbstractActor.preRestart(Throwable, Option[Any]) must:
// "delegate to preRestart(Throwable, Optional[Any]) which is overridable"
#[test]
fn delegate_to_pre_restart_which_is_overridable() {
  let mut spec = FraktorSpec::new("AbstractActorPreRestartFinalSpec");
  let mut probe = TestProbe::new(spec.system_mut());
  let told = probe.ref_handle();
  let supervisor = spec.system_mut().actor_of(Supervisor::props(Props::new(move || JavaStyleActor(told.clone()))));

  supervisor.tell("crash", spec.test_actor());
  let expected = PreRestart { label: "preRestart-Optional", reason: Some("test-prerestart".into()), has_message: true };
  // The original waits for three seconds, which is the default of `expect_msg_type`.
  assert_eq!(probe.expect_msg_type::<PreRestart>(), expected);
  spec.terminate();
}

// AbstractActorWithStash must:
// "call overridden preRestart(Throwable, Optional[Any]) and unstash on restart"
#[test]
fn call_overridden_pre_restart_and_unstash_on_restart() {
  let mut spec = FraktorSpec::new("AbstractActorPreRestartFinalSpec");
  let mut probe = TestProbe::new(spec.system_mut());
  let told = probe.ref_handle();
  let child = Props::new(move || StashActorWithPreRestart(told.clone()));
  let supervisor = spec.system_mut().actor_of(Supervisor::props(child));

  supervisor.tell("stash", spec.test_actor());
  supervisor.tell("crash", spec.test_actor());
  probe.expect_msg_within(THREE_SECONDS, "preRestart-stash");
  spec.terminate();
}
