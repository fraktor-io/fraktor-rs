// SPDX-License-Identifier: Apache-2.0
//! The `CAUTION` notes of the `interface` specs against `docs/pekko-differences/` (#3014), and
//! `docs/verification/spec-caution.lock`, the pairs whose note is still missing.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::Path,
};

use serde::Deserialize;
use spec_kind_domain::{
  caution::{judge_citation, judge_link, CitationVerdict, LinkVerdict, Standing},
  layout::{judge_lock_file, warns_empty_lock, LockFileVerdict},
  version::{judge_legacy_row, LegacyRowVerdict},
};

use super::{
  diagnostic::Findings,
  ratchet::{base_commit, check_order},
};
use crate::{
  mbt_replay_policy::git_diff::git_show,
  spec_kind::{
    files,
    layout_io::{lock_rows, LockRow},
    text::{approvals, caution_notes},
    DIFFERENCES,
  },
};

pub(super) const LOCK: &str = "docs/verification/spec-caution.lock";

/// The fields of an entry that the check needs.
#[derive(Deserialize)]
struct Fields {
  issue:       String,
  status:      String,
  api_visible: Option<bool>,
}

struct Entry {
  /// The file name.
  name:       String,
  text:       String,
  issues:     BTreeSet<String>,
  is_lasting: bool,
  is_visible: bool,
}

impl Entry {
  fn parse(path: &str, text: String) -> Result<Self, String> {
    let fields: Fields = serde_saphyr::from_str(&text).map_err(|err| format!("{path}: {err}"))?;
    let digits = |part: &str| part.chars().take_while(char::is_ascii_digit).collect::<String>();
    Ok(Self {
      name: path.rsplit('/').next().unwrap_or(path).to_owned(),
      issues: fields.issue.split('#').skip(1).map(digits).filter(|issue| !issue.is_empty()).collect(),
      is_lasting: fields.status != "open",
      is_visible: fields.api_visible != Some(false),
      text,
    })
  }

  /// Whether the entry has this approval: its issue, and the day in its text.
  fn records(&self, (day, issue): (&str, &str)) -> bool {
    self.issues.contains(issue) && self.text.contains(day)
  }
}

/// Whether `text` has the file name `name`, not as the end of a longer one.
fn names(text: &str, name: &str) -> bool {
  let is_part = |character: char| character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.');
  text.match_indices(name).any(|(at, _)| !text[..at].ends_with(is_part))
}

pub(super) struct Cautions {
  entries: Vec<Entry>,
  lock:    Option<String>,
  /// The pairs that the linted specs have: whether the note is still missing.
  pairs:   BTreeMap<String, bool>,
  /// The spec and the message of each pair with a row.
  legacy:  Vec<(String, String)>,
}

impl Cautions {
  pub(super) fn read(root: &Path) -> Result<Self, String> {
    let texts = if root.join(DIFFERENCES).is_dir() { files(root, DIFFERENCES, "yaml")? } else { BTreeMap::new() };
    let entries = texts.into_iter().map(|(path, text)| Entry::parse(&path, text)).collect::<Result<_, _>>()?;
    let lock = match fs::read_to_string(root.join(LOCK)) {
      | Ok(text) => Some(text),
      | Err(err) if err.kind() == ErrorKind::NotFound => None,
      | Err(err) => return Err(format!("{LOCK}: {err}")),
    };
    Ok(Self { entries, lock, pairs: BTreeMap::new(), legacy: vec![] })
  }

  fn rows(&self) -> Vec<LockRow<'_>> {
    self.lock.iter().flat_map(|text| lock_rows(text, |row| row)).collect()
  }

  pub(super) fn legacy(&self) -> &[(String, String)] {
    &self.legacy
  }

  pub(super) fn is_empty_file(&self) -> bool {
    warns_empty_lock(self.lock.is_some(), self.rows().is_empty())
  }

  /// From the notes of one `interface` spec to the entries, and from the entries to its notes.
  pub(super) fn check(&mut self, path: &str, text: &str, found: &mut Findings<'_>) {
    let notes = caution_notes(text);
    let file = path.rsplit('/').next().unwrap_or(path);
    let mut undated = BTreeSet::new();
    for (line, note) in &notes {
      for (day, issue) in approvals(note) {
        undated.extend(self.check_citation(*line, day, issue, found));
      }
    }
    let first_note = notes.first().map_or(1, |(line, _)| *line);
    let mut pairs = vec![];
    for entry in self.entries.iter().filter(|entry| entry.is_lasting) {
      let is_linked = entry.is_visible && (names(text, &entry.name) || names(&entry.text, file));
      if !is_linked && !undated.contains(&entry.name) {
        continue;
      }
      let is_noted = notes.iter().any(|(_, note)| self.covers(note, entry));
      let row = format!("{} {file}", entry.name);
      let is_listed = self.rows().iter().any(|listed| listed.path == row);
      let message = format!("no `CAUTION` cites an approval that {DIFFERENCES}/{} records", entry.name);
      let help = "take the difference to the owner, write the day of the approval into the entry, and add `CAUTION \
                  (YYYY-MM-DD, #<issue>): <difference and reason>` to the spec";
      match judge_link(is_noted, is_listed) {
        | LinkVerdict::Noted => {},
        | LinkVerdict::Legacy => self.legacy.push((path.to_owned(), format!("{message}; {help}"))),
        | LinkVerdict::Missing => found.add(first_note, "caution-link", message, help),
        | LinkVerdict::StaleRow => {
          found.add(
            first_note,
            "caution-row",
            format!("the note is there, and {LOCK} still has `{row}`"),
            "delete the row",
          );
        },
      }
      pairs.push((row, !is_noted));
    }
    self.pairs.extend(pairs);
  }

  /// Whether the note cites the approval of this entry. A note that names entries is about those
  /// alone.
  fn covers(&self, note: &str, entry: &Entry) -> bool {
    approvals(note).into_iter().any(|approval| entry.records(approval))
      && (names(note, &entry.name) || !self.entries.iter().any(|other| names(note, &other.name)))
  }

  /// Reports a citation without a lasting entry. The result has the lasting entries of the issue
  /// when none of them records the day.
  fn check_citation(&self, line: usize, day: &str, issue: &str, found: &mut Findings<'_>) -> Vec<String> {
    let of_issue: Vec<&Entry> = self.entries.iter().filter(|entry| entry.issues.contains(issue)).collect();
    let lasting: Vec<&&Entry> = of_issue.iter().filter(|entry| entry.is_lasting).collect();
    let standing = match (of_issue.is_empty(), lasting.is_empty()) {
      | (true, _) => Standing::Absent,
      | (false, true) => Standing::Temporary,
      | (false, false) => Standing::Lasting,
    };
    let help =
      format!("record the approved difference in {DIFFERENCES}/, or state Pekko's behaviour without `CAUTION`");
    match judge_citation(standing, lasting.iter().any(|entry| entry.records((day, issue)))) {
      | CitationVerdict::Recorded => {},
      | CitationVerdict::DayNotRecorded => return lasting.iter().map(|entry| entry.name.clone()).collect(),
      | CitationVerdict::NotLasting => {
        let message = format!("`CAUTION` cites ({day}, #{issue}), and {DIFFERENCES}/ has #{issue} as temporary only");
        found.add(line, "caution-orphan", message, help);
      },
      | CitationVerdict::Orphan => {
        let message = format!("`CAUTION` cites ({day}, #{issue}), and no entry of {DIFFERENCES}/ has #{issue}");
        found.add(line, "caution-orphan", message, help);
      },
    }
    vec![]
  }

  /// Checks the rows against the pairs of all specs and the rows of the base commit.
  pub(super) fn check_rows(&self, root: &Path, found: &mut Findings<'_>) -> Result<(), String> {
    let base = match base_commit(root, LOCK)? {
      | Some(commit) => git_show(root, &commit, LOCK).map_err(|err| format!("{LOCK}: {err}"))?,
      | None => None,
    };
    let base_rows: BTreeSet<&str> =
      base.iter().flat_map(|text| lock_rows(text, |row| row)).map(|row| row.path).collect();
    if judge_lock_file(self.lock.is_some(), base.is_some(), 0, 0) == LockFileVerdict::LockGone {
      let help = "put it back; the change that retires it at 0 rows removes its rules from `xtask qnt-spec-lint`";
      found.add(1, "ratchet-gone", "the base has the ratchet and this tree has none", help);
    }
    for row in self.rows() {
      check_order(&row, found);
      let pair = self.pairs.get(row.path);
      // The spec itself reports the row of a pair that has its note.
      if pair == Some(&false) {
        continue;
      }
      match judge_legacy_row(pair.is_some(), base.is_some(), base_rows.contains(row.path), None) {
        | LegacyRowVerdict::Kept | LegacyRowVerdict::Moved => {},
        | LegacyRowVerdict::Added | LegacyRowVerdict::ImpureMove => {
          let message = format!("`{}` has a row that the base does not have", row.path);
          let help = "add the approved `CAUTION` to the spec; this list never grows";
          found.add(row.line, "ratchet-growth", message, help);
        },
        | LegacyRowVerdict::Missing => {
          let message = format!("no lasting difference and `interface` spec belong together as `{}`", row.path);
          found.add(row.line, "caution-row", message, "delete the row");
        },
      }
    }
    Ok(())
  }
}
