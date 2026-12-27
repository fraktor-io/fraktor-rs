// SPDX-License-Identifier: Apache-2.0
//! `xtask crate-layout`: judges the place and the package name of every crate below `crates/` for
//! `scripts/check_crate_packaging.py`. Standard input holds the crates and the two tables of the
//! script, and standard output gets one JSON object with the verdicts. The decisions are
//! `crate_boundary_domain::crate_layout`.

use std::io::{stdin, stdout, Read, Write};

use crate_boundary_domain::crate_layout::{
  judge_crate, lists, notice_for, ExpectedName, FreezeNotice, LayoutVerdict, PinnedName,
};
use serde::{Deserialize, Serialize};

#[cfg(test)]
#[path = "crate_layout_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask crate-layout < crates.json";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
  /// The crates whose manifest can be read.
  crates:  Vec<Crate>,
  /// The directory of every manifest, whether it can be read or not.
  present: Vec<String>,
  pinned:  Vec<Pinned>,
  frozen:  Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Crate {
  path: String,
  /// Null when the manifest has no name, or one that is no text.
  name: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Pinned {
  path: String,
  name: String,
}

#[derive(Debug, Eq, PartialEq, Serialize)]
struct Judged {
  /// Null for an accepted crate.
  code:     Option<&'static str>,
  /// The name that the path asks for, when the crate has another one.
  expected: Option<String>,
}

#[derive(Serialize)]
struct Report<'a> {
  /// One verdict for each of `crates`, in the same order.
  verdicts:      Vec<Judged>,
  stale_pinned:  Vec<&'a str>,
  stale_frozen:  Vec<&'a str>,
  freeze_notice: &'static str,
}

/// Every part is a piece of a path or a name that came in as text, cut at an ASCII byte.
fn text(bytes: &[u8]) -> String {
  String::from_utf8_lossy(bytes).into_owned()
}

fn package_name(expected: ExpectedName<'_>) -> String {
  match expected {
    | ExpectedName::Pinned(name) => text(name),
    | ExpectedName::Bundle { group } => format!("fraktor-{}", text(group)),
    | ExpectedName::Role { group, role } => format!("fraktor-{}-{}", text(group), text(role)),
  }
}

fn judged(verdict: LayoutVerdict<'_>) -> Judged {
  let (code, expected) = match verdict {
    | LayoutVerdict::Accepted => (None, None),
    | LayoutVerdict::WrongDepth => (Some("crate-layout"), None),
    | LayoutVerdict::WrongDomainRole => (Some("domain-role"), None),
    | LayoutVerdict::WrongName(expected) => (Some("package-name-mismatch"), Some(package_name(expected))),
  };
  Judged { code, expected }
}

fn report(request: &Request) -> Report<'_> {
  let bytes = |rows: &[String]| rows.iter().map(|row| row.clone().into_bytes()).collect::<Vec<_>>();
  let pinned: Vec<PinnedName> = request
    .pinned
    .iter()
    .map(|row| PinnedName { path: row.path.clone().into_bytes(), name: row.name.clone().into_bytes() })
    .collect();
  let (frozen, present) = (bytes(&request.frozen), bytes(&request.present));
  let judge = |krate: &Crate| {
    judged(judge_crate(krate.path.as_bytes(), krate.name.as_deref().map(str::as_bytes), &pinned, &frozen))
  };
  let is_stale = |path: &&str| !lists(&present, path.as_bytes());
  Report {
    verdicts:      request.crates.iter().map(judge).collect(),
    stale_pinned:  request.pinned.iter().map(|row| row.path.as_str()).filter(is_stale).collect(),
    stale_frozen:  request.frozen.iter().map(String::as_str).filter(is_stale).collect(),
    freeze_notice: match notice_for(&frozen) {
      | FreezeNotice::EachCrate => "each-crate",
      | FreezeNotice::EmptyTable => "empty-table",
    },
  }
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  if !args.is_empty() {
    return Err(USAGE.into());
  }
  let mut input = String::new();
  stdin().read_to_string(&mut input).map_err(|e| format!("crate-layout: cannot read the crates: {e}"))?;
  let request: Request = serde_json::from_str(&input).map_err(|e| format!("crate-layout: malformed crates: {e}"))?;
  let output = serde_json::to_string(&report(&request)).map_err(|e| format!("crate-layout: {e}"))?;
  writeln!(stdout(), "{output}").map_err(|e| format!("crate-layout: cannot write the verdicts: {e}"))
}
