// SPDX-License-Identifier: Apache-2.0
//! `qnt-spec-lint [--path <file> | <root>]` (#3000): the form of the Quint specs that declare
//! `// spec-version: 0.2.x`, and the ratchet of the older ones. What a version asks for is decided
//! in `spec_kind_domain::version`; the rules of `0.2.x` are in docs/design/spec-kind.md section 9.
//! Every `interface` spec, whatever its version, is checked against `docs/pekko-differences/` (#3014).

mod caution;
mod diagnostic;
mod placement;
mod provenance;
mod ratchet;
mod source;
mod state_codes;
mod structure;

#[cfg(test)]
#[path = "qnt_spec_lint_test.rs"]
mod tests;

use std::{
  collections::BTreeSet,
  env, fs,
  path::{Component, Path},
};

use spec_kind_domain::{
  version::{judge_version, parse_version, ParseError, SpecVersion, VersionGate, VersionHeader},
  Declared, Kind,
};

use self::{
  caution::Cautions,
  diagnostic::{Diagnostic, Findings},
  placement::Owners,
  ratchet::{Ratchet, LOCK},
  source::Source,
  structure::Name,
};
use crate::spec_kind::{git_paths, header, proof_part::Registry, WITHOUT_PEKKO};

const USAGE: &str = "usage: xtask qnt-spec-lint [--path <file> | <repository root>]";
const VERSION: &str = "// spec-version:";
const LICENSE: &str = "// SPDX-License-Identifier: Apache-2.0";
const UPGRADE: &str = "write `// spec-version: 0.2.0` on line 3 and follow docs/design/spec-kind.md section 9";

/// The version line of a spec, with its line number and why it cannot be read.
struct Version {
  header: VersionHeader,
  line: usize,
  error: Option<ParseError>,
}

impl Version {
  /// Every `// spec-version:` line of the file counts, so a second one cannot hide. The value is
  /// all that stands behind the one separating space, blanks included.
  fn read(text: &str) -> Self {
    let values: Vec<(usize, &str)> = text
      .lines()
      .enumerate()
      .filter_map(|(index, line)| {
        let rest = line.trim_start().strip_prefix(VERSION)?;
        Some((index + 1, rest.strip_prefix(' ').unwrap_or(rest)))
      })
      .collect();
    match values.as_slice() {
      | [] => Self { header: VersionHeader::Omitted, line: 1, error: None },
      | [(line, value)] => match parse_version(value.as_bytes()) {
        | Ok(version) => Self { header: VersionHeader::Declared(version), line: *line, error: None },
        | Err(error) => Self { header: VersionHeader::Malformed, line: *line, error: Some(error) },
      },
      | [_, (line, _), ..] => Self { header: VersionHeader::Duplicate, line: *line, error: None },
    }
  }

  fn shown(&self) -> String {
    match self.header {
      | VersionHeader::Declared(SpecVersion { major, minor, patch }) => format!("{major}.{minor}.{patch}"),
      | _ => "no version".to_owned(),
    }
  }
}

fn reason(error: Option<ParseError>) -> &'static str {
  match error {
    | Some(ParseError::EmptyComponent) => "a number is missing",
    | Some(ParseError::MissingComponent) => "it has fewer than three numbers",
    | Some(ParseError::ExtraComponent) => "it has more than three numbers",
    | Some(ParseError::LeadingZero) => "a number begins with 0",
    | Some(ParseError::Overflow) => "a number does not fit 32 bits",
    | Some(ParseError::UnexpectedByte) | None => "it has something else than digits and dots",
  }
}

/// Reports a version that does not pass. Whether the rules of `0.2.x` apply is the result.
fn check_version(version: &Version, listed: bool, found: &mut Findings<'_>) -> VersionGate {
  let gate = judge_version(version.header, listed);
  let line = version.line;
  match gate {
    | VersionGate::Strict | VersionGate::Legacy => {},
    | VersionGate::StaleRow => {
      let message = format!("a spec of version {} still has a row in {LOCK}", version.shown());
      found.add(line, "ratchet-row", message, "delete the row");
    },
    | VersionGate::UnlistedLegacy => {
      let message = format!("a new spec declares {}, and only 0.2.x is open to one", version.shown());
      found.add(line, "spec-version", message, UPGRADE);
    },
    | VersionGate::Unsupported => {
      let message = format!("version {} has no rules here", version.shown());
      found.add(line, "spec-version", message, UPGRADE);
    },
    | VersionGate::Malformed => {
      let message = format!("the version is not `<major>.<minor>.<patch>`: {}", reason(version.error));
      found.add(line, "spec-version", message, UPGRADE);
    },
    | VersionGate::Duplicate => {
      found.add(line, "spec-version", "a second `// spec-version:` line", "keep the one on line 3");
    },
  }
  gate
}

/// The first three lines, each in its one form.
fn check_fixed_lines(text: &str, version: &Version, found: &mut Findings<'_>) -> Option<Kind> {
  let lines: Vec<&str> = text.lines().take(3).collect();
  let line = |number: usize| lines.get(number - 1).copied().unwrap_or_default();
  if line(1) != LICENSE {
    found.add(1, "header-order", "line 1 is not the license", format!("write `{LICENSE}` on line 1"));
  }
  let (declared, fault) = header(text);
  let Declared::Kind(kind) = declared else {
    let help = "write `// spec-kind: interface`, `boundary` or `impl` on line 2";
    found.add(2, "header-order", format!("the spec {fault}"), help);
    return None;
  };
  if !line(2).starts_with("// spec-kind: ") {
    found.add(2, "header-order", "line 2 is not the kind", "move the `// spec-kind:` line to line 2");
  }
  let wanted = format!("{VERSION} {}", version.shown());
  if line(3) != wanted {
    found.add(3, "header-order", "line 3 is not the version", format!("write `{wanted}` on line 3"));
  }
  Some(kind)
}

/// The rules of `0.2.x` that need the text and the path alone.
fn check_strict(
  path: &str,
  text: &str,
  is_part: bool,
  version: &Version,
  commit: &str,
  found: &mut Findings<'_>,
) -> Option<Kind> {
  let kind = check_fixed_lines(text, version, found)?;
  placement::check(path, kind, found);
  let source = match Source::parse(text) {
    | Ok(source) => source,
    | Err((line, message)) => {
      found.add(line, "syntax", message, "write the file so that `quint parse` reads it, in modules only");
      return Some(kind);
    },
  };
  let is_api = kind == Kind::Interface;
  provenance::check_header(&source, text, commit, is_api, found);
  let from_pekko = provenance::check_declarations(&source, commit, found);
  if is_api && !path.starts_with(WITHOUT_PEKKO) {
    if provenance::has_no_counterpart(&source) {
      let help = format!("cite the Pekko source, or choose another kind; only {WITHOUT_PEKKO} has no counterpart");
      found.add(4, "pekko-origin", "an `interface` spec of a ported crate says `Pekko: no counterpart.`", help);
    }
    if from_pekko == 0 {
      let help = format!("cite `// Pekko {commit} <path>:<line>` above each declaration that comes from Pekko");
      found.add(4, "pekko-origin", "no declaration of this `interface` spec comes from Pekko", help);
    }
  }
  structure::check(&source, kind, &Name::of(path), is_part, found);
  state_codes::check(&source, found);
  Some(kind)
}

/// Checks one file by its path and text. The kind is there when the rules of `0.2.x` apply. A valid
/// proof part (`is_part`) needs no state record and no scenario.
fn check_text(
  path: &str,
  text: &str,
  listed: bool,
  is_part: bool,
  commit: &str,
  found: &mut Findings<'_>,
) -> (Version, Option<Kind>) {
  let version = Version::read(text);
  let kind = match check_version(&version, listed, found) {
    | VersionGate::Strict | VersionGate::StaleRow => check_strict(path, text, is_part, &version, commit, found),
    | VersionGate::Legacy
    | VersionGate::UnlistedLegacy
    | VersionGate::Unsupported
    | VersionGate::Malformed
    | VersionGate::Duplicate => None,
  };
  (version, kind)
}

/// Lints the specs one by one and keeps what a run needs once.
struct Linter<'a> {
  root: &'a Path,
  ratchet: Ratchet,
  cautions: Cautions,
  registry: Registry,
  commit: String,
  /// Read for the first `0.2.x` spec of a crate only.
  owners: Option<Owners>,
  legacy: Vec<(String, String)>,
  errors: Vec<Diagnostic>,
}

impl Linter<'_> {
  fn lint(&mut self, path: &str) -> Result<(), String> {
    let text = fs::read_to_string(self.root.join(path)).map_err(|err| format!("{path}: {err}"))?;
    let listed = self.ratchet.lists(path);
    let mut found = Findings::new(path);
    let parent = self.registry.parent_of(self.root, path);
    if let Some(Err(broken)) = &parent {
      let help = "follow docs/design/spec-kind.md section 4.4, or delete `proof_part_of` from its registration";
      found.add(1, "proof-part", broken.as_str(), help);
    }
    let is_part = matches!(parent, Some(Ok(_)));
    let (version, kind) = check_text(path, &text, listed, is_part, &self.commit, &mut found);
    if header(&text).0 == Declared::Kind(Kind::Interface) {
      self.cautions.check(path, &text, &mut found);
    }
    if judge_version(version.header, listed) == VersionGate::Legacy {
      self.legacy.push((path.to_owned(), version.shown()));
    }
    if let Some(kind) = kind.filter(|_| path.starts_with("crates/")) {
      let owners = match self.owners.take() {
        | Some(owners) => owners,
        | None => Owners::read(self.root)?,
      };
      owners.check(self.root, path, kind, &mut found);
      self.owners = Some(owners);
    }
    self.errors.extend(found.finish());
    Ok(())
  }

  /// One warning for each spec that is left, never a number in their place.
  fn warn(&self) {
    let in_ci = env::var("GITHUB_ACTIONS").as_deref() == Ok("true");
    let warn = |rule: &str, path: &str, message: &str| {
      eprintln!("warning[qnt-spec-lint/{rule}]: {path}: {message}");
      if in_ci {
        println!("::warning file={},line=1,title=qnt-spec-lint/{rule}::{path}: {message}", property(path));
      }
    };
    for (path, version) in &self.legacy {
      warn("legacy-version", path, &format!("declares {version}; {UPGRADE}"));
    }
    for (path, message) in self.cautions.legacy() {
      warn("caution-link", path, message);
    }
    for (lock, is_empty) in [(LOCK, self.ratchet.is_empty_file()), (caution::LOCK, self.cautions.is_empty_file())] {
      if is_empty {
        warn("empty-ratchet", lock, "delete lockfile at 0: no row is left, so delete it and its rules");
      }
    }
  }
}

/// A path as the value of a property of a workflow command.
fn property(path: &str) -> String {
  path.replace('%', "%25").replace(':', "%3A").replace(',', "%2C")
}

/// `file` relative to `root`, in the form that git and the ratchet use.
fn relative(root: &Path, file: &str) -> Result<String, String> {
  let of_root = |err| format!("{}: {err}", root.display());
  let full = fs::canonicalize(root.join(file)).map_err(|err| format!("{file}: {err}"))?;
  let root = fs::canonicalize(root).map_err(of_root)?;
  let below = full.strip_prefix(&root).map_err(|_| format!("{file}: lies outside the repository"))?;
  if below.extension().is_none_or(|extension| extension != "qnt") || !full.is_file() {
    return Err(format!("{file}: is no `.qnt` file"));
  }
  let parts: Vec<_> = below
    .components()
    .filter_map(|part| if let Component::Normal(name) = part { name.to_str() } else { None })
    .collect();
  Ok(parts.join("/"))
}

/// Every `.qnt` file that git tracks or would add.
fn all_specs(root: &Path) -> Result<BTreeSet<String>, String> {
  let listed = git_paths(root, &["ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.qnt"])?;
  Ok(listed.into_iter().filter(|path| root.join(path).is_file()).collect())
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let args: Vec<&str> = args.iter().map(String::as_str).collect();
  let (root, only) = match args.as_slice() {
    | [] => (".", None),
    | ["--path", file] => (".", Some(*file)),
    | [root] if !root.starts_with('-') => (*root, None),
    | _ => return Err(USAGE.into()),
  };
  let root = Path::new(root);
  let specs = match only {
    | Some(file) => BTreeSet::from([relative(root, file)?]),
    | None => all_specs(root)?,
  };
  let (ratchet, commit) = (Ratchet::read(root)?, provenance::baseline(root)?);
  let cautions = Cautions::read(root)?;
  let registry = Registry::read_if_present(root)?;
  let mut linter = Linter { root, ratchet, cautions, registry, commit, owners: None, legacy: vec![], errors: vec![] };
  let mut failures = vec![];
  if only.is_none() {
    let mut found = Findings::new(LOCK);
    failures.extend(linter.ratchet.check(root, &specs, &mut found).err());
    linter.errors.extend(found.finish());
  }
  for path in &specs {
    failures.extend(linter.lint(path).err());
  }
  if only.is_none() {
    let mut found = Findings::new(caution::LOCK);
    failures.extend(linter.cautions.check_rows(root, &mut found).err());
    linter.errors.extend(found.finish());
  }
  linter.warn();
  if linter.errors.is_empty() && failures.is_empty() {
    println!("qnt-spec-lint: ok ({} specs, {} of them legacy)", specs.len(), linter.legacy.len());
    return Ok(());
  }
  let errors: Vec<String> = failures.into_iter().chain(linter.errors.iter().map(Diagnostic::to_string)).collect();
  Err(format!("{}\nqnt-spec-lint: {} errors", errors.join("\n"), errors.len()))
}
