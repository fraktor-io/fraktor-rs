// SPDX-License-Identifier: Apache-2.0
//! The list of the specs that are not separated yet, and what the base commit has of it.

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  io::ErrorKind,
  path::Path,
};

use spec_kind_domain::{Base, Row};

use super::{input, text::statements};
use crate::mbt_replay_policy::git_diff::{git_cmd, git_show, resolve_base};

pub(super) const LIST: &str = "docs/verification/spec-separation.lock";

pub(super) struct Entry {
  pub(super) row:    Row,
  pub(super) reason: String,
}

/// The rows of a list, and one message for each line in no form the command knows.
#[derive(Default)]
pub(super) struct List {
  pub(super) rows:   BTreeMap<String, Entry>,
  pub(super) errors: Vec<String>,
}

/// `<path>`, or `<path>  # <reason>`.
fn row(line: &str) -> Option<(&str, Entry)> {
  let (path, rest) = line.split_at(line.find(char::is_whitespace).unwrap_or(line.len()));
  let reason = rest.strip_prefix("  # ").filter(|reason| !reason.is_empty() && reason.trim() == *reason);
  let row = match reason {
    | Some(_) => Row::Reasoned,
    | None if rest.is_empty() => Row::Bare,
    | None => Row::Broken,
  };
  (path.starts_with("crates/") && path.ends_with(".qnt"))
    .then(|| (path, Entry { row, reason: reason.unwrap_or_default().to_owned() }))
}

impl List {
  fn parse(text: &str) -> Self {
    let mut list = Self::default();
    let mut previous = "";
    for (index, line) in text.lines().enumerate() {
      let at = format!("{LIST}:{}", index + 1);
      let Some((path, entry)) = row(line) else {
        list.errors.push(input(at, format!("`{line}` is neither `<path>` nor `<path>  # <reason>`")));
        continue;
      };
      if entry.row == Row::Broken {
        list.errors.push(input(&at, format!("`{path}` is not followed by two spaces, `# ` and a reason")));
      }
      if path <= previous {
        list.errors.push(input(at, format!("`{path}` is not after `{previous}`; sort the rows, one for each path")));
      }
      previous = path;
      list.rows.entry(path.to_owned()).or_insert(entry);
    }
    list
  }

  /// The list of the working tree, if it has one.
  pub(super) fn read(root: &Path) -> Result<Option<Self>, String> {
    match fs::read_to_string(root.join(LIST)) {
      | Ok(text) => Ok(Some(Self::parse(&text))),
      | Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
      | Err(err) => Err(input(LIST, err)),
    }
  }
}

/// The paths a git command prints with `-z`.
pub(crate) fn git_paths(root: &Path, args: &[&str]) -> Result<BTreeSet<String>, String> {
  let shown = format!("git {}", args.join(" "));
  let output = git_cmd(root, args).map_err(|err| input(&shown, err))?;
  if !output.status.success() {
    return Err(input(shown, String::from_utf8_lossy(&output.stderr).trim()));
  }
  Ok(String::from_utf8_lossy(&output.stdout).split_terminator('\0').map(str::to_owned).collect())
}

/// The specs of the commit that `mbt-replay-policy` compares with as well, and its list.
pub(super) struct BaseTree {
  commit:  String,
  specs:   BTreeSet<String>,
  list:    Option<List>,
  /// The files under `crates/` that this tree has changed.
  touched: BTreeSet<String>,
}

impl BaseTree {
  /// `None` when there is no such commit, which only a run outside CI may accept.
  pub(super) fn read(root: &Path) -> Result<Option<Self>, String> {
    let Some(commit) = resolve_base(root, None, false).map_err(|err| input("base commit", err))? else {
      let in_ci = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
      return if in_ci { Err(input("base commit", "none found to compare the list with")) } else { Ok(None) };
    };
    let specs = git_paths(root, &["ls-tree", "-r", "-z", "--name-only", &commit, "--", "crates"])?;
    let list = git_show(root, &commit, LIST).map_err(|err| input(LIST, err))?.map(|text| List::parse(&text));
    let touched = git_paths(root, &["diff", "--name-only", "-z", "--no-renames", &commit, "--", "crates"])?;
    Ok(Some(Self { commit, specs, list, touched }))
  }

  pub(super) fn has_list(&self) -> bool {
    self.list.is_some()
  }

  pub(super) fn has_spec(&self, path: &str) -> bool {
    self.specs.contains(path)
  }

  /// Whether this tree changes a spec of the base in more than its comments and imports.
  pub(super) fn is_changed(&self, root: &Path, path: &str, text: &str) -> Result<bool, String> {
    if !self.touched.contains(path) {
      return Ok(false);
    }
    let before = git_show(root, &self.commit, path).map_err(|err| input(path, err))?;
    Ok(before.is_some_and(|before| statements(&before) != statements(text)))
  }

  pub(super) fn of(&self, path: &str) -> Base {
    let Some(list) = &self.list else { return Base::NotCompared };
    match list.rows.get(path) {
      | Some(entry) => Base::Known(entry.row),
      | None if self.has_spec(path) => Base::Known(Row::Absent),
      | None => Base::NewSpec,
    }
  }
}
