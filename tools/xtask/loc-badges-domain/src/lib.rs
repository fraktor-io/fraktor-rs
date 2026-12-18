// SPDX-License-Identifier: Apache-2.0
#![no_std]

//! Which Rust files count as product code, and how a badge shows a count.

/// One path component, lexed by the CLI.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Segment {
  Crates,
  Src,
  Tests,
  Examples,
  /// `benches` or `benchmarks`.
  Benches,
  Tools,
  /// A name containing `-testkit`.
  Testkit,
  /// `tests.rs`, or a name ending in `_test.rs`, `_tests.rs`, `_spec.rs`, `_test` or `_tests`.
  TestModule,
  Other,
}

/// How far a path has been read. The last six scopes are final.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scope {
  Root,
  Crates,
  Package,
  Source,
  Testkit,
  Test,
  Example,
  Bench,
  Tooling,
  Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Category {
  Product,
  Testkit,
  Test,
  Example,
  Bench,
  Tooling,
  Other,
}

/// Reads one more path component.
pub fn step(scope: Scope, segment: Segment) -> Scope {
  match scope {
    | Scope::Root => match segment {
      | Segment::Crates => Scope::Crates,
      | Segment::Examples => Scope::Example,
      | Segment::Benches => Scope::Bench,
      | Segment::Tools => Scope::Tooling,
      | _ => Scope::Other,
    },
    | Scope::Crates => match segment {
      | Segment::Testkit => Scope::Testkit,
      | _ => Scope::Package,
    },
    | Scope::Package => match segment {
      | Segment::Src => Scope::Source,
      | Segment::Tests => Scope::Test,
      | Segment::Examples => Scope::Example,
      | Segment::Benches => Scope::Bench,
      | _ => Scope::Other,
    },
    // `src/**/tests/` directories hold the children of a `tests.rs` module.
    | Scope::Source => match segment {
      | Segment::Tests | Segment::TestModule => Scope::Test,
      | _ => Scope::Source,
    },
    | _ => scope,
  }
}

/// A path that ends inside `crates/<package>/src` is product code.
pub fn category(scope: Scope) -> Category {
  match scope {
    | Scope::Source => Category::Product,
    | Scope::Testkit => Category::Testkit,
    | Scope::Test => Category::Test,
    | Scope::Example => Category::Example,
    | Scope::Bench => Category::Bench,
    | Scope::Tooling => Category::Tooling,
    | _ => Category::Other,
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Scale {
  One,
  Thousand,
  Million,
}

/// `whole` and `tenth` in units of `scale`. `tenth` is zero below a million.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Rounded {
  pub whole: u64,
  pub tenth: u64,
  pub scale: Scale,
}

/// Rounds down, so a badge never overstates the count.
pub fn abbreviate(count: u64) -> Rounded {
  if count < 1_000 {
    Rounded { whole: count, tenth: 0, scale: Scale::One }
  } else if count < 1_000_000 {
    Rounded { whole: count / 1_000, tenth: 0, scale: Scale::Thousand }
  } else {
    let tenths = count / 100_000;
    Rounded { whole: tenths / 10, tenth: tenths % 10, scale: Scale::Million }
  }
}
