// SPDX-License-Identifier: Apache-2.0
//! The registrations in `quint-verify/*.json`, and which of them are proof parts (#3212): a spec
//! that proves some steps of the 1-step induction of its parent, which `"proof_part_of"` names. A
//! part has no state and no `run` of its own. `spec-kind` and `qnt-spec-lint` ask here, and both
//! reject a part that breaks a rule (docs/design/spec-kind.md section 4.4).

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::Path,
};

use serde_json::Value;
use spec_kind_domain::{Declared, Kind};

use super::{files, header, input};
use crate::qnt_imports::{extract_direct_imports, lex_quint, Token};

const DIRECTORY: &str = "quint-verify";
const FIELD: &str = "proof_part_of";

/// Every entry of `quint-verify/`, by file.
pub(crate) struct Registry(BTreeMap<String, Value>);

impl Registry {
  pub(crate) fn read(root: &Path) -> Result<Self, String> {
    let read = |(file, text): (String, String)| {
      let entry = serde_json::from_str(&text).map_err(|err| input(&file, err))?;
      Ok((file, entry))
    };
    files(root, DIRECTORY, "json")?.into_iter().map(read).collect::<Result<_, String>>().map(Self)
  }

  /// No entry where `quint-verify/` does not exist.
  pub(crate) fn read_if_present(root: &Path) -> Result<Self, String> {
    match fs::metadata(root.join(DIRECTORY)) {
      | Err(err) if err.kind() == ErrorKind::NotFound => Ok(Self(BTreeMap::new())),
      | _ => Self::read(root),
    }
  }

  pub(super) fn entries(&self) -> impl Iterator<Item = (&String, &Value)> {
    self.0.iter()
  }

  fn of<'a>(&'a self, spec: &'a str) -> impl Iterator<Item = (&'a String, &'a Value)> {
    self.0.iter().filter(move |(_, entry)| entry["spec"] == spec)
  }

  /// The parent of a proof part, or the rule that the part breaks. `None` for any other spec. The
  /// key alone makes a spec a part, whatever its value.
  pub(crate) fn parent_of(&self, root: &Path, spec: &str) -> Option<Result<String, String>> {
    self.of(spec).any(|(_, entry)| entry.get(FIELD).is_some()).then(|| self.checked_parent(root, spec))
  }

  /// The one entry of `spec`, under the name of the spec.
  fn entry<'a>(&'a self, spec: &'a str) -> Result<&'a Value, String> {
    let stem = spec.rsplit('/').next().and_then(|name| name.strip_suffix(".qnt")).unwrap_or(spec);
    let wanted = format!("quint-verify/{stem}.json");
    match self.of(spec).collect::<Vec<_>>().as_slice() {
      | [(file, entry)] if **file == wanted => Ok(entry),
      | _ => Err(format!("{wanted} is not the one entry for `{spec}`")),
    }
  }

  fn checked_parent(&self, root: &Path, spec: &str) -> Result<String, String> {
    let entry = self.entry(spec)?;
    let parent = checked_path(root, &entry[FIELD])?;
    if parent == spec {
      return Err(format!("`{FIELD}` names the spec itself"));
    }
    for field in ["max_steps", "full_max_steps"] {
      let is_left_out = field == "full_max_steps" && entry.get(field).is_none();
      if !is_left_out && entry[field].as_u64() != Some(1) {
        return Err(format!("`{field}` has to be 1, not {}", entry[field]));
      }
    }
    if self.entry(parent)?.get(FIELD).is_some() {
      return Err(format!("its parent `{parent}` is a proof part itself"));
    }
    let text = text_of(root, spec)?;
    if [&text, &text_of(root, parent)?].iter().any(|text| header(text).0 != Declared::Kind(Kind::Impl)) {
      return Err(format!("it and its parent `{parent}` are not both `impl` specs"));
    }
    if let Some(own) = stateful(spec, &text, &["var", "run"])? {
      return Err(format!("it declares `{own}`, and only its parent may have a `var` or a `run`"));
    }
    if !extract_direct_imports(spec, &text)?.iter().any(|import| import == parent) {
      return Err(format!("it does not import its parent `{parent}`"));
    }
    for other in closure(root, spec)?.difference(&closure(root, parent)?).filter(|other| *other != spec) {
      if let Some(foreign) = stateful(other, &text_of(root, other)?, &["var"])? {
        return Err(format!("it imports `{foreign}` of `{other}`, which its parent does not import"));
      }
    }
    Ok(parent.to_owned())
  }
}

/// The value of the field as the normalized path of a `.qnt` file of the repository.
fn checked_path<'a>(root: &Path, value: &'a Value) -> Result<&'a str, String> {
  let is_normal = |path: &&str| path.split('/').all(|part| !matches!(part, "" | "." | "..")) && path.ends_with(".qnt");
  let path = value.as_str().filter(is_normal).ok_or_else(|| {
    format!("`{FIELD}` has to be the normalized path of a `.qnt` file from the repository root, not {value}")
  })?;
  if root.join(path).is_file() {
    Ok(path)
  } else {
    Err(format!("its parent `{path}` does not exist"))
  }
}

fn text_of(root: &Path, spec: &str) -> Result<String, String> {
  fs::read_to_string(root.join(spec)).map_err(|err| format!("cannot read `{spec}`: {err}"))
}

/// The first declaration outside comments that begins with one of these keywords.
fn stateful(spec: &str, text: &str, keywords: &[&str]) -> Result<Option<String>, String> {
  let tokens = lex_quint(text).ok_or_else(|| format!("cannot lex `{spec}`"))?;
  Ok(tokens.windows(2).find_map(|pair| match pair {
    | [Token::Ident(word), Token::Ident(name)] if keywords.contains(&word.as_str()) => Some(format!("{word} {name}")),
    | _ => None,
  }))
}

/// The spec and every file it imports, itself or through others.
fn closure(root: &Path, spec: &str) -> Result<BTreeSet<String>, String> {
  let (mut seen, mut left) = (BTreeSet::new(), vec![spec.to_owned()]);
  while let Some(next) = left.pop() {
    if seen.insert(next.clone()) {
      left.extend(extract_direct_imports(&next, &text_of(root, &next)?)?);
    }
  }
  Ok(seen)
}
