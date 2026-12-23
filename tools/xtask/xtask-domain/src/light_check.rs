// SPDX-License-Identifier: Apache-2.0
//! What the default local check runs and what it leaves to CI (#2363).

/// What the default local check does with one check.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Placement {
  Run,
  /// Skipped and listed, because a CI job runs it.
  LeaveToCi,
  /// The change touches none of its inputs.
  Unaffected,
}

/// Places a check. A check that no CI job runs is never left out, however long it takes. `in_ci`
/// says whether a job runs it for a code change; for a documentation-only change CI starts none of
/// those jobs.
pub fn place(touched: bool, light: bool, in_ci: bool, docs_only: bool) -> Placement {
  if !touched {
    Placement::Unaffected
  } else if light || !in_ci || docs_only {
    Placement::Run
  } else {
    Placement::LeaveToCi
  }
}

/// Where a changed file sits in its package, seen from the test targets of the package.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FileRole {
  /// The source of a test target, or a file beside the `main.rs` of one.
  TestTarget,
  /// Under `src/`.
  Source,
  /// Under `tests/`, but in no test target by its path.
  TestSupport,
  Other,
}

/// The tests a changed file selects.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Reach {
  Target,
  /// The unit tests of the package.
  Unit {
    lib: bool,
    bins: bool,
  },
  /// Some test target reads the file, and only a build can tell which: left to CI.
  Unresolved,
  Nothing,
}

/// The tests a changed file selects, in a package that has a library or binaries or both.
pub fn reach(role: FileRole, lib: bool, bins: bool) -> Reach {
  match role {
    | FileRole::TestTarget => Reach::Target,
    | FileRole::Source if lib || bins => Reach::Unit { lib, bins },
    | FileRole::TestSupport => Reach::Unresolved,
    | FileRole::Source | FileRole::Other => Reach::Nothing,
  }
}

/// The role of `path` and the test target it belongs to. Both `path` and the sources of the
/// `(name, source)` test targets are relative to the package.
pub fn file_role<'a>(path: &str, tests: &[(&'a str, &str)]) -> (FileRole, Option<&'a str>) {
  let owner = tests.iter().find(|(_, source)| {
    path == *source || source.strip_suffix("main.rs").is_some_and(|dir| dir.ends_with('/') && path.starts_with(dir))
  });
  if let Some((name, _)) = owner {
    (FileRole::TestTarget, Some(name))
  } else if path.starts_with("src/") {
    (FileRole::Source, None)
  } else if path.starts_with("tests/") {
    (FileRole::TestSupport, None)
  } else {
    (FileRole::Other, None)
  }
}

/// Whether the change names a Python test of the fast gates: the test itself or the script it
/// is named after.
pub fn names_python_test<'a>(test: &str, mut changed: impl Iterator<Item = &'a str>) -> bool {
  let subject = test.strip_suffix("_test.py");
  changed.any(|path| path == test || subject.is_some_and(|stem| path.strip_suffix(".py") == Some(stem)))
}
