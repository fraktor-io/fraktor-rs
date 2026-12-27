// SPDX-License-Identifier: Apache-2.0
//! The registrations in `quint-verify/*.json`, and which of them are proof parts (#3212): a spec
//! that proves some steps of the 1-step induction of its parent, which `"proof_part_of"` names. A
//! part has no state and no `run` of its own. `spec-kind` and `qnt-spec-lint` ask here, and both
//! reject a part that breaks a rule (docs/design/spec-kind.md section 4.4). The facts are read
//! here, and `spec-kind-domain::proof_part` decides on them.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  io::ErrorKind,
  path::Path,
};

use serde_json::Value;
use spec_kind_domain::proof_part::{
  judge_part, Eligibility, NamedParent, ParentEntry, PartEntry, SoleEntry, SourceFacts, Steps,
};

use super::{files, header, input};
use crate::qnt_imports::{extract_direct_imports, lex_quint, Token};

const DIRECTORY: &str = "quint-verify";
const FIELD: &str = "proof_part_of";
const MAX: &str = "max_steps";
const FULL_MAX: &str = "full_max_steps";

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

  /// The one entry of `spec`, if it has the name of the spec.
  fn entry<'a>(&'a self, spec: &'a str) -> Option<&'a Value> {
    match self.of(spec).collect::<Vec<_>>().as_slice() {
      | [(file, entry)] if **file == entry_file(spec) => Some(entry),
      | _ => None,
    }
  }

  fn checked_parent(&self, root: &Path, spec: &str) -> Result<String, String> {
    let Some(entry) = self.entry(spec) else {
      return judged(PartEntry::NotSole, spec, &Value::Null, &Shown::default());
    };
    let (parent, shown) = self.named_parent(root, spec, &entry[FIELD])?;
    let facts = SoleEntry { parent, max_steps: steps(entry, MAX), full_max_steps: steps(entry, FULL_MAX) };
    judged(PartEntry::Sole(facts), spec, entry, &shown)
  }

  fn named_parent(&self, root: &Path, spec: &str, value: &Value) -> Result<(NamedParent, Shown), String> {
    let is_normal =
      |path: &&str| path.split('/').all(|part| !matches!(part, "" | "." | "..")) && path.ends_with(".qnt");
    let Some(parent) = value.as_str().filter(is_normal) else {
      return Ok((NamedParent::Malformed, Shown::default()));
    };
    let shown = Shown { parent: parent.to_owned(), ..Shown::default() };
    if !root.join(parent).is_file() {
      return Ok((NamedParent::Missing, shown));
    }
    if parent == spec {
      return Ok((NamedParent::Itself, shown));
    }
    let text = text_of(root, spec)?;
    let own = stateful(spec, &text, &["var", "run"])?;
    let foreign = foreign_state(root, spec, parent)?;
    let facts = SourceFacts {
      parent_entry:          match self.entry(parent) {
        | None => ParentEntry::NotSole,
        | Some(entry) if entry.get(FIELD).is_some() => ParentEntry::Part,
        | Some(_) => ParentEntry::Whole,
      },
      part_header:           header(&text).0,
      parent_header:         header(&text_of(root, parent)?).0,
      declares_own:          own.is_some(),
      imports_parent:        extract_direct_imports(spec, &text)?.iter().any(|import| import == parent),
      imports_foreign_state: foreign.is_some(),
    };
    let shown = Shown { own: own.unwrap_or_default(), foreign: foreign.unwrap_or_default(), ..shown };
    Ok((NamedParent::Another(facts), shown))
  }
}

/// The error on a spec that is registered as a proof part and is none.
pub(super) fn rejection(spec: &str, broken: &str) -> String {
  format!("[PROOF_PART] {spec}: {broken}\n  fix: follow docs/design/spec-kind.md section 4.4, or delete `{FIELD}`")
}

/// `spec-kind <root> --proof-part <spec>`, which `scripts/quint-check-specs.sh` asks: prints
/// `proof-part` for an eligible part and `ordinary` for a spec that is not registered as one. A
/// part that breaks a rule is an error.
pub(super) fn print_verdict(root: &Path, spec: &str) -> Result<(), String> {
  let verdict = match Registry::read(root)?.parent_of(root, spec) {
    | None => "ordinary",
    | Some(Ok(_)) => "proof-part",
    | Some(Err(broken)) => return Err(rejection(spec, &broken)),
  };
  println!("{verdict}");
  Ok(())
}

/// The names behind the facts, for the message of a broken rule.
#[derive(Default)]
struct Shown {
  parent:  String,
  /// The first `var` or `run` of the part.
  own:     String,
  /// The first `var` that the part imports and its parent does not, with its file.
  foreign: String,
}

/// The parent of an eligible part, or the message of the rule that the domain names.
fn judged(facts: PartEntry, spec: &str, entry: &Value, shown: &Shown) -> Result<String, String> {
  let Shown { parent, own, foreign } = shown;
  Err(match judge_part(facts) {
    | Eligibility::Eligible => return Ok(parent.clone()),
    | Eligibility::EntryNotSole => format!("{} is not the one entry for `{spec}`", entry_file(spec)),
    | Eligibility::ParentMalformed => {
      format!("`{FIELD}` has to be the normalized path of a `.qnt` file from the repository root, not {}", entry[FIELD])
    },
    | Eligibility::ParentMissing => format!("its parent `{parent}` does not exist"),
    | Eligibility::ParentItself => format!("`{FIELD}` names the spec itself"),
    | Eligibility::StepsNotOne => format!("`{MAX}` has to be 1, not {}", entry[MAX]),
    | Eligibility::FullStepsNotOne => format!("`{FULL_MAX}` has to be 1, not {}", entry[FULL_MAX]),
    | Eligibility::ParentEntryNotSole => format!("{} is not the one entry for `{parent}`", entry_file(parent)),
    | Eligibility::ParentIsPart => format!("its parent `{parent}` is a proof part itself"),
    | Eligibility::NotImpl => format!("it and its parent `{parent}` are not both `impl` specs"),
    | Eligibility::OwnDeclaration => format!("it declares `{own}`, and only its parent may have a `var` or a `run`"),
    | Eligibility::ParentNotImported => format!("it does not import its parent `{parent}`"),
    | Eligibility::ForeignState => format!("it imports {foreign}, which its parent does not import"),
  })
}

/// The file of the one entry that `spec` may have.
fn entry_file(spec: &str) -> String {
  let stem = spec.rsplit('/').next().and_then(|name| name.strip_suffix(".qnt")).unwrap_or(spec);
  format!("{DIRECTORY}/{stem}.json")
}

fn steps(entry: &Value, field: &str) -> Steps {
  match entry.get(field) {
    | None => Steps::Absent,
    | Some(value) if value.as_u64() == Some(1) => Steps::One,
    | Some(_) => Steps::Other,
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

/// The first `var` that `spec` imports and `parent` does not, with its file.
fn foreign_state(root: &Path, spec: &str, parent: &str) -> Result<Option<String>, String> {
  for other in closure(root, spec)?.difference(&closure(root, parent)?).filter(|other| *other != spec) {
    if let Some(foreign) = stateful(other, &text_of(root, other)?, &["var"])? {
      return Ok(Some(format!("`{foreign}` of `{other}`")));
    }
  }
  Ok(None)
}
