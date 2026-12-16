// SPDX-License-Identifier: Apache-2.0
use super::Graph;
#[path = "syntax.rs"]
mod syntax;
use std::{
  collections::BTreeMap,
  io::{BufRead, BufReader, Read, Write},
  process::{Command, Stdio},
};

use serde_json::Value;
use xtask_domain::derive::{self, Edges, Kind};

fn parse(
  path: &str,
  text: &str,
  files: &BTreeMap<String, String>,
  edges: &mut Edges,
  manifests: &mut syntax::Manifests,
) -> Option<()> {
  if path.ends_with(".rs") {
    return syntax::reads(path, text, edges);
  }
  if path == "Cargo.toml" || path.ends_with("/Cargo.toml") {
    manifests.insert(path.into(), text.parse().ok()?);
    return Some(());
  }
  let v: Value = serde_json::from_str(text).ok()?;
  if path.starts_with("tools/lean/targets/") {
    let strings = |key: &str| v[key].as_array()?.iter().map(Value::as_str).collect::<Option<Vec<_>>>();
    let mut inputs = strings("rust_paths")?;
    if inputs.is_empty() && v.get("extract")?.is_null() && v.get("axioms_file")?.is_null() {
      inputs.push(path);
    }
    derive::generated(path, &inputs, &strings("lean_paths")?, files, edges)
  } else {
    derive::registrations(path, v["spec"].as_str()?, edges);
    Some(())
  }
}

pub(super) fn scan(files: &BTreeMap<String, String>) -> Option<Edges> {
  let mut child = Command::new("git")
    .args(["--no-replace-objects", "cat-file", "--batch"])
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .spawn()
    .ok()?;
  let mut stdin = child.stdin.take().unwrap();
  let mut out = BufReader::new(child.stdout.take().unwrap());
  let result = (|| {
    let mut edges = Edges::new();
    let mut manifests = syntax::Manifests::new();
    for (path, hash) in files {
      // The syn-check harness parses these fixtures as data, including intentionally
      // missing includes. Each file is an input of its integration test.
      if path.starts_with("tools/syn-check/tests/ui/legacy/module-wiring/") {
        edges.insert((path.clone(), Kind::Read, "tools/syn-check/tests/legacy_ui/module_wiring.rs".into()));
        continue;
      }
      if path.starts_with("tools/syn-check/tests/ui/synthetic/module-wiring/") {
        edges.insert((path.clone(), Kind::Read, "tools/syn-check/tests/module_wiring.rs".into()));
        continue;
      }
      if !(path.ends_with(".rs")
        || path == "Cargo.toml"
        || path.ends_with("/Cargo.toml")
        || (path.ends_with(".json")
          && ["quint-verify/", "mbt-replays/", "tools/lean/targets/"].iter().any(|s| path.starts_with(s))))
      {
        continue;
      }
      writeln!(stdin, "{hash}").ok()?;
      stdin.flush().ok()?;
      let mut header = String::new();
      out.read_line(&mut header).ok()?;
      let size = header.trim().strip_prefix(&format!("{hash} blob "))?.parse::<usize>().ok()?;
      if size > 4 * 1024 * 1024 {
        return None;
      }
      let mut bytes = vec![0; size + 1];
      out.read_exact(&mut bytes).ok()?;
      if bytes.pop() != Some(b'\n') {
        return None;
      }
      parse(path, std::str::from_utf8(&bytes).ok()?, files, &mut edges, &mut manifests).or_else(|| {
        eprintln!("parse failed {path}");
        None
      })?;
    }
    syntax::cargo_edges(&manifests, files, &mut edges)?;
    Some(edges)
  })();
  drop(stdin);
  drop(out);
  if !child.wait().ok()?.success() {
    return None;
  }
  result
}

pub(super) fn augment(graph: &mut Graph, files: &BTreeMap<String, String>) {
  let Some(edges) = scan(files) else {
    graph.complete = false;
    return;
  };
  let index = graph.nodes.iter().enumerate().map(|(i, n)| (n.path.clone(), i)).collect::<BTreeMap<_, _>>();
  for (from, kind, to) in edges {
    if !files.contains_key(&from) || !files.contains_key(&to) {
      eprintln!("missing endpoint {from} -> {to}");
      graph.complete = false;
      continue;
    }
    let Some(&i) = index.get(&from) else { continue };
    let n = &mut graph.nodes[i];
    let targets = match kind {
      | Kind::Read => &mut n.dependencies,
      | Kind::Register => &mut n.registrations,
      | Kind::Generate => &mut n.generated,
    };
    if !targets.contains(&to) {
      targets.push(to);
      graph.complete = false;
    }
  }
}
