// SPDX-License-Identifier: Apache-2.0
//! Which specs form a contract pair (docs/design/spec-kind.md section 3.4): the `// spec-pair:`
//! line each half declares right after its `// spec-kind:` line, and the `<stem>_contract.qnt`
//! name shape. Reading the lines is tested; the decisions are `pair_link_verdict` and
//! `contract_name_verdict`.

use std::collections::BTreeMap;

use spec_kind_domain::{contract_name_verdict, pair_link_verdict, Declared, Kind, Link, Verdict};

/// Whether a line is a comment about `spec-pair`, in whatever spacing: `//spec-pair:` and
/// `// spec-pair x.qnt` are such lines too, so that a declaration written slightly wrong is an
/// input error, not a spec without one.
fn mentions_spec_pair(line: &str) -> bool {
  line.trim().strip_prefix("//").is_some_and(|comment| comment.trim_start().starts_with("spec-pair"))
}

/// The `// spec-pair:` value of a spec, if any: one bare `.qnt` file name on the line right after
/// the `// spec-kind:` line, before the first `module`. Any other comment line about `spec-pair`,
/// in the header or after it, is an input error.
pub fn pair_line(text: &str) -> Result<Option<String>, String> {
  let header: Vec<&str> = text.lines().take_while(|line| !line.trim_start().starts_with("module ")).collect();
  if let Some(line) = text.lines().skip(header.len()).find(|line| mentions_spec_pair(line)) {
    return Err(format!("`{}` comes after the first `module`; the declaration belongs in the header", line.trim()));
  }
  if let Some(line) = header.iter().find(|line| mentions_spec_pair(line) && !line.trim().starts_with("// spec-pair:")) {
    return Err(format!("`{}` is not written `// spec-pair: <file name>`", line.trim()));
  }
  let pairs: Vec<usize> =
    header.iter().enumerate().filter(|(_, line)| line.trim().starts_with("// spec-pair:")).map(|(at, _)| at).collect();
  let [at] = pairs.as_slice() else {
    return if pairs.is_empty() { Ok(None) } else { Err("more than one `// spec-pair:` line".to_owned()) };
  };
  if *at == 0 || !header[at - 1].trim().starts_with("// spec-kind:") {
    return Err("`// spec-pair:` is not the line right after `// spec-kind:`".to_owned());
  }
  let value = header[*at].trim().trim_start_matches("// spec-pair:").trim();
  if value.contains('/') || !value.ends_with(".qnt") || value == ".qnt" {
    return Err(format!("`// spec-pair: {value}` is not a `.qnt` file name in the same directory"));
  }
  Ok(Some(value.to_owned()))
}

fn sibling(path: &str, name: &str) -> String {
  match path.rsplit_once('/') {
    | Some((dir, _)) => format!("{dir}/{name}"),
    | None => name.to_owned(),
  }
}

fn file_name(path: &str) -> &str {
  path.rsplit_once('/').map_or(path, |(_, name)| name)
}

/// The pairs whose dimensions are judged, as `(contract, mechanism)`, and the findings on the
/// declarations and names.
pub struct Pairing {
  pub judged:   Vec<(String, String)>,
  pub findings: Vec<(String, Verdict, String)>,
}

pub fn pairing(specs: &BTreeMap<String, Declared>, lines: &BTreeMap<String, String>) -> Pairing {
  let mut found = Pairing { judged: vec![], findings: vec![] };
  let mut mutual: BTreeMap<String, String> = BTreeMap::new();
  for (path, name) in lines {
    let other = sibling(path, name);
    let link = match (specs.contains_key(&other), lines.get(&other)) {
      | (false, _) => Link::Dangling,
      | (true, Some(back)) if back == file_name(path) => Link::Mutual,
      | (true, _) => Link::OneSided,
    };
    let other_kind = specs.get(&other).copied().unwrap_or(Declared::Undeclared);
    let verdict = pair_link_verdict(link, specs[path], other_kind);
    if link == Link::Mutual {
      mutual.insert(path.clone(), other.clone());
    }
    if verdict == Verdict::Allowed && specs[path] == Declared::Kind(Kind::Interface) {
      found.judged.push((path.clone(), other.clone()));
    }
    let detail = match link {
      | Link::Dangling => format!("its `// spec-pair:` names {other}, which does not exist"),
      | Link::OneSided => format!("its `// spec-pair:` names {other}, which does not name it back"),
      | Link::Mutual => format!("it pairs with {other}; a pair is one `interface` contract and one `impl` mechanism"),
    };
    found.findings.push((path.clone(), verdict, detail));
  }
  for path in specs.keys() {
    let Some(stem) = path.strip_suffix("_contract.qnt") else { continue };
    let mechanism = format!("{stem}.qnt");
    let beside = specs.contains_key(&mechanism);
    let declared = mutual.contains_key(path);
    if !declared && beside && !found.judged.iter().any(|(contract, _)| contract == path) {
      found.judged.push((path.clone(), mechanism.clone()));
    }
    let detail = if beside {
      format!("{mechanism} is beside it, but the two do not declare each other with `// spec-pair:`")
    } else {
      format!("no {mechanism} is beside it, and it is in no mutual `// spec-pair:` declaration")
    };
    found.findings.push((path.clone(), contract_name_verdict(declared, beside), detail));
  }
  found
}
