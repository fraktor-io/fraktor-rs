// SPDX-License-Identifier: Apache-2.0
//! Decisions of `xtask typed-actor-context-tests`: which public methods of the typed `ActorContext`
//! need a test on a real actor system, and which tests are one (#2039, #2164).
//!
//! The rules in this file are proven. The modules below find their facts in the text of a Rust
//! file, and tests check them.

pub mod cfg;
pub mod modules;
pub mod surface;
pub mod test_code;
pub mod text;

/// What is known of a `cfg` predicate without the features and the target of a build.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CfgValue {
  True,
  False,
  /// It depends on the build.
  Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CfgOperator {
  All,
  Any,
  Not,
}

fn negate(value: CfgValue) -> CfgValue {
  match value {
    | CfgValue::True => CfgValue::False,
    | CfgValue::False => CfgValue::True,
    | CfgValue::Unknown => CfgValue::Unknown,
  }
}

/// The value of `all(..)`, `any(..)` or `not(..)` with these arguments.
pub fn cfg_value(operator: CfgOperator, arguments: &[CfgValue]) -> CfgValue {
  let (mut has_true, mut has_false, mut has_unknown) = (false, false, false);
  let mut index = 0;
  while index < arguments.len() {
    match arguments[index] {
      | CfgValue::True => has_true = true,
      | CfgValue::False => has_false = true,
      | CfgValue::Unknown => has_unknown = true,
    }
    index += 1;
  }
  match operator {
    | CfgOperator::All if has_false => CfgValue::False,
    | CfgOperator::Any if has_true => CfgValue::True,
    | CfgOperator::All | CfgOperator::Any if has_unknown => CfgValue::Unknown,
    | CfgOperator::All => CfgValue::True,
    | CfgOperator::Any => CfgValue::False,
    | CfgOperator::Not if arguments.len() == 1 => negate(arguments[0]),
    | CfgOperator::Not => CfgValue::Unknown,
  }
}

/// Where a Rust file is in the `tests` directory of a crate.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TestPlace {
  /// `tests/<name>.rs`
  TopLevel,
  /// `tests/<name>/main.rs`
  DirectoryMain,
  Elsewhere,
}

/// Whether Cargo builds a file as an integration test. `listed` says that a `[[test]]` of the
/// manifest names it.
pub fn is_test_target(autotests: bool, listed: bool, place: TestPlace) -> bool {
  listed || autotests && matches!(place, TestPlace::TopLevel | TestPlace::DirectoryMain)
}

/// What one body that a test reaches names: its own, or the one of a helper.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Reached {
  pub actor_test_kit:    bool,
  pub behavior_test_kit: bool,
}

/// Whether the calls of a test count: it runs, and it uses a real actor system and no stub.
pub fn is_real_path_test(ignored: bool, reached: &[Reached]) -> bool {
  if ignored {
    return false;
  }
  let mut is_real = false;
  let mut index = 0;
  while index < reached.len() {
    let body = reached[index];
    if body.behavior_test_kit {
      return false;
    }
    if body.actor_test_kit {
      is_real = true;
    }
    index += 1;
  }
  is_real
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
