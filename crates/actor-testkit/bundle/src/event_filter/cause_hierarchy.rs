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

//! Exception subtype hierarchy used for `EventFilter` `isInstance` matching.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::string::String;
use std::sync::OnceLock;

use fraktor_actor_domain::event::CauseClass;
use fraktor_actor_kernel::kernel::UserValue;

/// Static built-in JVM and Pekko exception hierarchy shared by `EventFilter::apply`.
static BUILTIN_HIERARCHY: OnceLock<CauseHierarchy> = OnceLock::new();

/// Built-in `(child, parent)` subtype edges from JVM/Scala and Apache Pekko v2.0.0.
///
/// The `NoStackTrace` edge of each [`CauseClass`] is not here:
/// [`CauseHierarchy::with_builtin`] takes it from the class itself.
const BUILTIN_EDGES: &[(&str, &str)] = &[
  ("NoStackTrace", "Throwable"),
  ("Error", "Throwable"),
  ("Exception", "Throwable"),
  ("InterruptedException", "Exception"),
  ("ResolveFailedException", "Exception"),
  ("TimeoutException", "Exception"),
  ("AskTimeoutException", "TimeoutException"),
  ("RuntimeException", "Exception"),
  ("IllegalStateException", "RuntimeException"),
  ("IllegalArgumentException", "RuntimeException"),
  ("NullPointerException", "RuntimeException"),
  ("UnsupportedOperationException", "RuntimeException"),
  ("ArithmeticException", "RuntimeException"),
  ("IndexOutOfBoundsException", "RuntimeException"),
  ("ActorNotFound", "RuntimeException"),
  ("UnsupportedPekkoVersion", "RuntimeException"),
  ("NoMatchException", "RuntimeException"),
  ("NoMatchException", "NoStackTrace"),
  ("JavaSerializationException", "RuntimeException"),
  ("JavaSerializationException", "NoStackTrace"),
  ("PekkoException", "RuntimeException"),
  ("ActorKilledException", "PekkoException"),
  ("ActorInitializationException", "PekkoException"),
  ("PreRestartException", "ActorInitializationException"),
  ("PostRestartException", "ActorInitializationException"),
  ("ConfigurationException", "PekkoException"),
  ("InvalidActorNameException", "PekkoException"),
  ("IllegalActorStateException", "PekkoException"),
  ("InvalidMessageException", "PekkoException"),
  ("DeathPactException", "PekkoException"),
  ("ActorInterruptedException", "PekkoException"),
  ("LoggerException", "PekkoException"),
  ("LoggerInitializationException", "PekkoException"),
  ("ResizerInitializationException", "PekkoException"),
];

/// Directed subtype relation over exception class names.
///
/// Mirrors the `Throwable.isInstance` subtype hierarchy used by
/// `org.apache.pekko.testkit.ErrorFilter.matches`. Because Rust does not
/// carry JVM class inheritance at runtime, built-in JVM/Pekko exception
/// edges are preloaded via [`with_builtin`](Self::with_builtin) and
/// test-specific exception subtypes are registered explicitly via
/// [`declare_subclass`](Self::declare_subclass).
#[derive(Clone, Debug, Default)]
pub struct CauseHierarchy {
  parents: BTreeMap<String, BTreeSet<String>>,
}

impl CauseHierarchy {
  /// Creates an empty hierarchy with no subtype edges.
  pub fn new() -> Self {
    Self::default()
  }

  /// Creates a hierarchy preloaded with the built-in JVM/Scala and Pekko
  /// exception subtype relations.
  pub fn with_builtin() -> Self {
    let mut hierarchy = Self::new();
    for &(child, parent) in BUILTIN_EDGES {
      hierarchy.declare_subclass(child, parent);
    }
    for class in CauseClass::ALL.into_iter().filter(|class| class.is_no_stack_trace()) {
      hierarchy.declare_subclass(class.name(), "NoStackTrace");
    }
    hierarchy
  }

  /// Returns a shared reference to the static built-in hierarchy.
  pub(crate) fn builtin() -> &'static Self {
    BUILTIN_HIERARCHY.get_or_init(Self::with_builtin)
  }

  /// Declares that `child` is a direct subtype of `parent`.
  ///
  /// Duplicate declarations and self-edges are ignored.
  pub fn declare_subclass(&mut self, child: impl Into<String>, parent: impl Into<String>) {
    let (child, parent) = Self::names(child, parent);
    if child == parent {
      return;
    }
    self.parents.entry(child).or_default().insert(parent);
  }

  /// Converts the names of a declaration, the child first.
  ///
  /// A conversion is code of the test. When it panics, the other name keeps the panic of its own drop
  /// inside, because two panics at once end the process (#4224).
  pub(super) fn names(child: impl Into<String>, parent: impl Into<String>) -> (String, String) {
    let (child, parent) = (UserValue::new(child), UserValue::new(parent));
    let child = child.into_inner().into();
    (child, parent.into_inner().into())
  }

  /// Returns whether `actual` is equal to `expected` or reaches `expected`
  /// through declared subtype edges.
  ///
  /// Tracks visited nodes so cyclic declarations terminate safely.
  pub fn is_instance(&self, actual: &str, expected: &str) -> bool {
    if actual == expected {
      return true;
    }
    let mut visited = BTreeSet::new();
    let mut queue = VecDeque::new();
    visited.insert(actual);
    queue.push_back(actual);
    while let Some(current) = queue.pop_front() {
      if let Some(parents) = self.parents.get(current) {
        for parent in parents {
          let parent = parent.as_str();
          if parent == expected {
            return true;
          }
          if visited.insert(parent) {
            queue.push_back(parent);
          }
        }
      }
    }
    false
  }
}
