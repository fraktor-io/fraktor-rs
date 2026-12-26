// SPDX-License-Identifier: Apache-2.0
//! `docs/verification/spec-version-legacy.lock`: the specs without the rules of `0.2.x`.

use std::{collections::BTreeSet, env, fs, io::ErrorKind, path::Path};

use spec_kind_domain::{
  layout::{judge_lock_file, warns_empty_lock, LockFileVerdict, LockRowOrder},
  version::{judge_legacy_row, LegacyMove, LegacyRowVerdict},
};

use super::diagnostic::Findings;
use crate::{
  crate_moves::git_show_bytes,
  mbt_replay_policy::git_diff::{git_show, resolve_base},
  spec_kind::layout_io::{lock_rows, LockRow},
};

pub(super) const LOCK: &str = "docs/verification/spec-version-legacy.lock";
const NOTE: &str = "  # ";
const MOVED: &str = "moved from ";

pub(super) struct Ratchet {
  text: Option<String>,
  rows: BTreeSet<String>,
}

impl Ratchet {
  pub(super) fn read(root: &Path) -> Result<Self, String> {
    let text = match fs::read_to_string(root.join(LOCK)) {
      | Ok(text) => Some(text),
      | Err(err) if err.kind() == ErrorKind::NotFound => None,
      | Err(err) => return Err(format!("{LOCK}: {err}")),
    };
    let rows = text.iter().flat_map(|text| rows(text)).map(|row| row.path.to_owned()).collect();
    Ok(Self { text, rows })
  }

  pub(super) fn lists(&self, path: &str) -> bool {
    self.rows.contains(path)
  }

  pub(super) fn is_empty_file(&self) -> bool {
    warns_empty_lock(self.text.is_some(), self.rows.is_empty())
  }

  /// Checks the rows against the specs of this tree and the rows of the base commit.
  pub(super) fn check(&self, root: &Path, specs: &BTreeSet<String>, found: &mut Findings<'_>) -> Result<(), String> {
    let commit = base_commit(root, LOCK)?;
    let base = match &commit {
      | Some(commit) => git_show(root, commit, LOCK).map_err(|err| format!("{LOCK}: {err}"))?,
      | None => None,
    };
    let base_rows: BTreeSet<&str> = base.iter().flat_map(|text| rows(text)).map(|row| row.path).collect();
    if judge_lock_file(self.text.is_some(), base.is_some(), 0, 0) == LockFileVerdict::LockGone {
      let help = "put it back; the change that retires it at 0 rows removes its rules from `xtask qnt-spec-lint`";
      found.add(1, "ratchet-gone", "the base has the ratchet and this tree has none", help);
    }
    let rows: Vec<LockRow<'_>> = self.text.iter().flat_map(|text| rows(text)).collect();
    for row in &rows {
      check_form(row, found);
      let source = moved_from(row);
      let moved = match (source, &commit) {
        | (Some(source), Some(commit)) => Some(LegacyMove {
          listed_in_base: base_rows.contains(source),
          is_gone:        !specs.contains(source),
          is_unchanged:   has_bytes_of(root, commit, source, row.path)?,
          is_only_claim:  rows.iter().filter(|other| moved_from(other) == Some(source)).count() == 1,
        }),
        | _ => None,
      };
      let verdict = judge_legacy_row(specs.contains(row.path), base.is_some(), base_rows.contains(row.path), moved);
      report(row, verdict, source.zip(moved), found);
    }
    Ok(())
  }
}

/// The commit to compare the ratchet `lock` with. A run in CI needs one.
pub(super) fn base_commit(root: &Path, lock: &str) -> Result<Option<String>, String> {
  let commit = resolve_base(root, None, false).map_err(|err| format!("base commit: {err}"))?;
  if commit.is_none() && env::var("GITHUB_ACTIONS").as_deref() == Ok("true") {
    return Err(format!("base commit: none found to compare {lock} with"));
  }
  Ok(commit)
}

/// The rows of a ratchet, `<path>` or `<path>  # moved from <old path>`.
fn rows(text: &str) -> Vec<LockRow<'_>> {
  lock_rows(text, |row| row.split_once(NOTE).map_or(row, |(path, _)| path))
}

fn moved_from<'a>(row: &LockRow<'a>) -> Option<&'a str> {
  row.text.split_once(NOTE).and_then(|(_, note)| note.strip_prefix(MOVED))
}

/// Whether the file at `path` has the bytes that the base has at `source`.
fn has_bytes_of(root: &Path, commit: &str, source: &str, path: &str) -> Result<bool, String> {
  let old = git_show_bytes(root, commit, source).map_err(|err| format!("{source}: {err}"))?;
  match fs::read(root.join(path)) {
    | Ok(new) => Ok(old == Some(new)),
    | Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
    | Err(err) => Err(format!("{path}: {err}")),
  }
}

/// A row stands once, and behind the ones that sort before it.
pub(super) fn check_order(row: &LockRow<'_>, found: &mut Findings<'_>) {
  let path = row.path;
  match row.order {
    | LockRowOrder::Ok => {},
    | LockRowOrder::Duplicate => found.add(row.line, "ratchet-row", format!("`{path}` has two rows"), "delete one"),
    | LockRowOrder::Unsorted => {
      let message = format!("`{path}` stands behind `{}`", row.previous);
      found.add(row.line, "ratchet-row", message, "sort the rows by their bytes");
    },
  }
}

/// The order of the rows and the form of a note.
fn check_form(row: &LockRow<'_>, found: &mut Findings<'_>) {
  check_order(row, found);
  let path = row.path;
  if row.text != path && moved_from(row).is_none() {
    let help = "write `<path>`, or `<path>  # moved from <old path>`";
    found.add(row.line, "ratchet-row", format!("the note of `{path}` names no move"), help);
  }
}

fn report(row: &LockRow<'_>, verdict: LegacyRowVerdict, moved: Option<(&str, LegacyMove)>, found: &mut Findings<'_>) {
  let path = row.path;
  match verdict {
    | LegacyRowVerdict::Kept | LegacyRowVerdict::Moved => {},
    | LegacyRowVerdict::Added => {
      let help =
        "write the spec with `// spec-version: 0.2.0`; a spec that moved unchanged gets `<path>  # moved from \
                  <old path>`";
      found.add(row.line, "ratchet-growth", format!("`{path}` has a row that the base does not have"), help);
    },
    | LegacyRowVerdict::ImpureMove => {
      let reason = moved.map(|(source, moved)| impurity(source, moved)).unwrap_or_default();
      let help = "move the spec without a change, or write it with `// spec-version: 0.2.0`";
      found.add(row.line, "ratchet-growth", format!("`{path}` is no pure move: {reason}"), help);
    },
    | LegacyRowVerdict::Missing => {
      found.add(row.line, "ratchet-row", format!("no spec is at `{path}`"), "delete the row");
    },
  }
}

/// Every reason why the move is none.
fn impurity(source: &str, moved: LegacyMove) -> String {
  let reasons = [
    (moved.listed_in_base, format!("the base has no row for `{source}`")),
    (moved.is_gone, format!("`{source}` is still there")),
    (moved.is_unchanged, format!("its text is not the one of `{source}` in the base")),
    (moved.is_only_claim, format!("another row names `{source}` too")),
  ];
  let failed: Vec<String> = reasons.into_iter().filter(|(holds, _)| !holds).map(|(_, reason)| reason).collect();
  failed.join("; ")
}
