// SPDX-License-Identifier: Apache-2.0
//! Reads the `*Spec` tests of the ledger, the citations of the `interface` specs and, when there is
//! a checkout of Pekko, the test cases of each `*Spec`.

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::{Path, PathBuf},
};

use check_domain::{
  pekko_spec_coverage::{citations, resolve, test_cases, CitationForm, ScalaLine},
  pekko_spec_decisions::{reaches, Braces, LineRange, Resolution},
};
use ledger_scala_cases_domain::{line_verdicts, LineKind, StepsPerCharacter};
use serde::Deserialize;
use spec_kind_domain::{
  version::{classify_version, parse_version, VersionClass, VersionHeader},
  Declared, Kind,
};

use super::{
  at_or_below,
  pekko_report::{CaseRow, Cases, PekkoReport, PekkoSpecRow, UnmatchedCitation, UnmatchedReason},
  spec_paths,
};
use crate::spec_kind::header;

const LEDGER: &str = "ledger/nodes.yaml";

#[derive(Deserialize)]
struct Ledger {
  nodes: Vec<Node>,
}

#[derive(Deserialize)]
struct Node {
  /// The path of the file in Pekko.
  id:     String,
  kind:   String,
  status: String,
  rust:   Option<Rust>,
}

#[derive(Deserialize)]
struct Rust {
  #[serde(rename = "crate")]
  name: Option<String>,
}

/// What the selected specs cite of one `*Spec`.
#[derive(Default)]
struct Cited {
  by:         BTreeSet<String>,
  provenance: bool,
  lines:      Vec<LineRange>,
}

/// Compares every `*Spec.scala` of the ledger with the citations of the `interface` specs at or
/// below `filter`. The filter leaves the list of `*Spec` as it is.
pub(super) fn scan(root: &Path, filter: Option<&str>, pekko_root: Option<&Path>) -> Result<PekkoReport, String> {
  let nodes = read_ledger(root)?;
  let known: Vec<&str> = nodes.iter().map(|node| node.id.as_str()).collect();
  let checkout = checkout(root, pekko_root)?;
  if let Some(dir) = &checkout {
    if !known.iter().any(|path| dir.join(path).is_file()) {
      return Err(format!("`{}` has no `*Spec` of `{LEDGER}`, so it is no checkout of Pekko", dir.display()));
    }
  }
  let mut cited: BTreeMap<usize, Cited> = BTreeMap::new();
  let (mut interface_specs, mut unmatched) = (0, BTreeSet::new());
  for path in at_or_below(spec_paths(root)?, filter)? {
    let text = read(&root.join(&path))?;
    if header(&text).0 != Declared::Kind(Kind::Interface) {
      continue;
    }
    interface_specs += 1;
    let form = citation_form(&text);
    let found = citations(&text, form);
    let beside: Vec<&str> = found.iter().map(|citation| citation.path.as_str()).collect();
    for citation in &found {
      let reason = match resolve(&citation.path, &beside, &known) {
        | Resolution::Known(at) => {
          let entry = cited.entry(at).or_default();
          entry.by.insert(path.clone());
          entry.provenance |= form == CitationForm::Provenance;
          entry.lines.extend(&citation.lines);
          continue;
        },
        | Resolution::Ambiguous => UnmatchedReason::Ambiguous,
        | Resolution::Unknown => UnmatchedReason::NotInLedger,
      };
      unmatched.insert(UnmatchedCitation { spec_path: path.clone(), cited: citation.path.clone(), reason });
    }
  }
  let mut rows = Vec::new();
  for (at, node) in nodes.iter().enumerate() {
    rows.push(row(node, cited.remove(&at).unwrap_or_default(), checkout.as_deref())?);
  }
  Ok(PekkoReport::new(interface_specs, checkout.is_some(), rows, unmatched.into_iter().collect()))
}

fn read(path: &Path) -> Result<String, String> {
  fs::read_to_string(path).map_err(|e| format!("cannot read `{}`: {e}", path.display()))
}

/// The `*Spec.scala` tests of the ledger, sorted by path.
fn read_ledger(root: &Path) -> Result<Vec<Node>, String> {
  // The ledger is larger than the default budget against hostile documents allows.
  let options = serde_saphyr::options! { budget: None };
  let ledger: Ledger = serde_saphyr::from_str_with_options(&read(&root.join(LEDGER))?, options)
    .map_err(|e| format!("cannot parse `{LEDGER}`: {e}"))?;
  let mut nodes: Vec<Node> =
    ledger.nodes.into_iter().filter(|node| node.kind == "test" && node.id.ends_with("Spec.scala")).collect();
  nodes.sort_by(|left, right| left.id.cmp(&right.id));
  match nodes.windows(2).find(|pair| pair[0].id == pair[1].id) {
    | Some(pair) => Err(format!("`{LEDGER}` has two nodes `{}`", pair[0].id)),
    | None => Ok(nodes),
  }
}

/// The checkout of Pekko: the named one, `PEKKO_ORIGINAL_ROOT`, or `pekko/` under `root` if it is
/// there.
fn checkout(root: &Path, named: Option<&Path>) -> Result<Option<PathBuf>, String> {
  let from_env = || env::var_os("PEKKO_ORIGINAL_ROOT").filter(|dir| !dir.is_empty()).map(PathBuf::from);
  let Some(wanted) = named.map(Path::to_path_buf).or_else(from_env) else {
    let default = root.join("pekko");
    return Ok(default.is_dir().then_some(default));
  };
  if wanted.is_dir() {
    Ok(Some(wanted))
  } else {
    Err(format!("no checkout of Pekko at `{}`", wanted.display()))
  }
}

/// `0.2.x` has fixed lines for its origin. An older spec names its sources in any comment.
fn citation_form(text: &str) -> CitationForm {
  let before_module = text.lines().take_while(|line| !line.trim_start().starts_with("module "));
  let version = before_module.filter_map(|line| line.trim().strip_prefix("// spec-version:")).next();
  let parsed = version.and_then(|version| parse_version(version.trim().as_bytes()).ok());
  match parsed.map(|version| classify_version(VersionHeader::Declared(version))) {
    | Some(VersionClass::Strict) => CitationForm::Provenance,
    | _ => CitationForm::AnyComment,
  }
}

fn row(node: &Node, cited: Cited, checkout: Option<&Path>) -> Result<PekkoSpecRow, String> {
  let cases = checkout.map(|checkout| read_cases(&checkout.join(&node.id), &cited.lines)).transpose()?;
  Ok(PekkoSpecRow {
    pekko_spec: node.id.clone(),
    module: node.id.split_once("/src/").map_or(".", |(module, _)| module).to_owned(),
    owning_crate: node.rust.as_ref().and_then(|rust| rust.name.clone()),
    status: node.status.clone(),
    cited: !cited.by.is_empty(),
    cited_by_provenance: cited.provenance,
    cited_by: cited.by.into_iter().collect(),
    cases,
  })
}

/// The test cases of a `*Spec` against the cited lines. The ledger keeps nodes of files that
/// Pekko v2.0.0 no longer has.
fn read_cases(path: &Path, cited: &[LineRange]) -> Result<Cases, String> {
  if !path.exists() {
    return Ok(Cases::Unreadable { reason: "not in the checkout of Pekko".to_owned() });
  }
  let text = read(path)?.replace("\r\n", "\n").replace('\r', "\n");
  let lines = line_verdicts(&text, StepsPerCharacter::LEDGER);
  if let Some(reason) = lines.unread {
    return Ok(Cases::Unreadable { reason });
  }
  let lines: Vec<ScalaLine> = lines
    .verdicts
    .into_iter()
    .map(|line| ScalaLine {
      braces: Braces { closes_first: line.closes_first, depth_change: line.depth_change },
      case:   match line.kind {
        | LineKind::Case { name } => Some(name),
        | LineKind::Plain | LineKind::Heading { .. } => None,
      },
    })
    .collect();
  let cases = test_cases(&lines);
  let total = cases.len();
  let missed = cases.into_iter().filter(|case| !reaches(cited, case.lines));
  let uncovered: Vec<CaseRow> =
    missed.map(|case| CaseRow { name: case.name, first_line: case.lines.first, last_line: case.lines.last }).collect();
  Ok(Cases::Read { total, covered: total - uncovered.len(), uncovered })
}
