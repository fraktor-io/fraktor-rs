// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask typed-actor-context-tests`: which public methods of the typed `ActorContext`
//! need a test on a real actor system, and which tests are one (#2039, #2164).
//!
//! The rules in this file are proven. The modules below find their facts in the text of a Rust
//! file, and tests check them.

pub mod surface;
pub mod test_code;
pub mod text;
pub mod wiring;

/// The harness `tests/integration.rs`, which builds the files that its `mod` lines name.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Harness {
  /// A `[[test]]` of the manifest names it.
  pub in_manifest:  bool,
  /// Its code has a word that starts with `cfg`.
  pub mentions_cfg: bool,
}

/// A file directly in the `tests` directory of the test kit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TestFile {
  /// A `[[test]]` of the manifest names it.
  pub in_manifest:  bool,
  /// A line `mod <name>;` of the harness names it.
  pub in_harness:   bool,
  /// Its code has a word that starts with `cfg`.
  pub mentions_cfg: bool,
}

/// What a `#[test]` function shows in its own attributes and body.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TestBody {
  pub ignored:           bool,
  pub actor_test_kit:    bool,
  pub behavior_test_kit: bool,
}

/// Whether the calls of a test count. `cfg` is not evaluated, so a file that mentions it has no
/// test that counts, and a harness that mentions it builds no file.
pub fn is_real_path_test(harness: Harness, file: TestFile, test: TestBody) -> bool {
  (file.in_manifest || file.in_harness && harness.in_manifest && !harness.mentions_cfg)
    && !file.mentions_cfg
    && !test.ignored
    && test.actor_test_kit
    && !test.behavior_test_kit
}

/// How a method is part of the public `ActorContext`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Declared {
  /// In the trait.
  Trait,
  /// In the trait, and a public method of `dyn ActorContext` calls it. Users call that one.
  DelegatedTrait,
  /// As a public method of `dyn ActorContext`.
  DynMethod,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EntryPoint {
  pub declared: Declared,
  /// A test on a real actor system calls it on a context.
  pub called:   bool,
}

pub fn is_required(declared: Declared) -> bool {
  match declared {
    | Declared::Trait | Declared::DynMethod => true,
    | Declared::DelegatedTrait => false,
  }
}

pub fn is_missing(point: EntryPoint) -> bool {
  is_required(point.declared) && !point.called
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
  /// The file of `ActorContext` shows no method that needs a test, so it was not understood.
  NoEntryPoint,
  Covered {
    required: usize,
  },
  Missing {
    required: usize,
    missing:  usize,
  },
}

pub fn verdict(points: &[EntryPoint]) -> Verdict {
  let (mut required, mut missing) = (0, 0);
  let mut index = 0;
  while index < points.len() {
    if is_required(points[index].declared) {
      required += 1;
    }
    if is_missing(points[index]) {
      missing += 1;
    }
    index += 1;
  }
  if required == 0 {
    Verdict::NoEntryPoint
  } else if missing == 0 {
    Verdict::Covered { required }
  } else {
    Verdict::Missing { required, missing }
  }
}
