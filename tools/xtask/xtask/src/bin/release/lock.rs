// SPDX-License-Identifier: Apache-2.0
use std::collections::{BTreeMap, BTreeSet};

use toml_edit::Document;
use xtask_release_domain::eligible;

use super::{git, Check};
#[derive(Default)]
struct Members {
  inherited: BTreeSet<String>,
  fixed:     BTreeMap<String, String>,
  public:    BTreeSet<String>,
}
fn members(sha: &str) -> Check<Members> {
  let mut result = Members::default();
  let paths = workspace(sha)?;
  for path in paths {
    let text = git(&["cat-file", "blob", &format!("{sha}:{path}")])?;
    let doc = Document::parse(text).map_err(|_| "invalid member")?;
    let pkg = doc.get("package").ok_or("missing package")?;
    let name = pkg.get("name").and_then(|s| s.as_str()).ok_or("missing name")?;
    if result.inherited.contains(name) || result.fixed.contains_key(name) {
      return Err("duplicate package");
    }
    let ver = pkg.get("version").ok_or("missing member version")?;
    let inherited = ver.get("workspace").and_then(|i| i.as_bool()) == Some(true);
    if inherited {
      result.inherited.insert(name.into());
    } else {
      result.fixed.insert(name.into(), ver.as_str().ok_or("invalid fixed version")?.into());
    }
    let public = match pkg.get("publish") {
      | None => true,
      | Some(v) => match v.as_bool() {
        | Some(flag) => flag,
        | None => {
          let registries = v.as_array().ok_or("invalid publish")?;
          if !registries.iter().all(|s| s.is_str()) {
            return Err("invalid registry name");
          }
          registries.iter().any(|s| s.as_str() == Some("crates-io"))
        },
      },
    };
    let auto = match pkg.get("autolib") {
      | None => true,
      | Some(v) => v.as_bool().ok_or("invalid autolib")?,
    };
    let library = match doc.get("lib") {
      | Some(lib) => {
        lib.as_table_like().ok_or("invalid library target")?;
        true
      },
      | None if auto => {
        let dir = path.strip_suffix("Cargo.toml").ok_or("invalid manifest path")?;
        git(&["ls-tree", sha, "--", &format!(":(literal){dir}src/lib.rs")])?.contains(" blob ")
      },
      | None => false,
    };
    if eligible(path.starts_with("crates/"), library, public) {
      if !inherited {
        return Err("public package has a fixed version");
      }
      result.public.insert(name.into());
    }
  }
  Ok(result)
}
pub(super) fn public_names(sha: &str) -> Check<BTreeSet<String>> {
  Ok(members(sha)?.public)
}

fn workspace(sha: &str) -> Check<BTreeSet<String>> {
  let root = git(&["cat-file", "blob", &format!("{sha}:Cargo.toml")])?;
  let doc = Document::parse(root).map_err(|_| "invalid workspace")?;
  let paths =
    doc.get("workspace").and_then(|w| w.get("members")).and_then(|m| m.as_array()).ok_or("missing members")?;
  let mut result = BTreeSet::new();
  for item in paths {
    let p = item.as_str().ok_or("invalid member")?;
    if p.split('/').any(|part| matches!(part, "" | "." | ".."))
      || p.contains(['*', '?', '['])
      || !result.insert(format!("{p}/Cargo.toml"))
    {
      return Err("invalid workspace path");
    }
  }
  Ok(result)
}

#[derive(Ord, PartialOrd, Eq, PartialEq, Clone)]
struct Id {
  name:    String,
  version: String,
  source:  String,
}
impl Id {
  fn read(row: &toml_edit::Table) -> Check<Self> {
    let string = |k: &str| row.get(k).and_then(|s| s.as_str()).map(String::from).ok_or("bad package id");
    Ok(Self {
      name:    string("name")?,
      version: string("version")?,
      source:  if row.contains_key("source") { string("source")? } else { String::new() },
    })
  }

  fn canonical(&self, m: &Members) -> Self {
    let mut id = self.clone();
    if xtask_release_domain::advances(self.source.is_empty(), m.inherited.contains(&self.name)) {
      id.version = "@workspace".into()
    }
    id
  }
}
fn resolve(ids: &[Id], dep: &str) -> Check<Id> {
  let (label, source) = match dep.split_once(" (") {
    | Some((id, src)) => (id, Some(src.strip_suffix(')').ok_or("invalid source")?)),
    | None => (dep, None),
  };
  let (name, version) = label.split_once(' ').map_or((label, None), |(n, v)| (n, Some(v)));
  let mut matches = ids
    .iter()
    .filter(|id| id.name == name && version.is_none_or(|v| v == id.version) && source.is_none_or(|s| s == id.source));
  let first = matches.next().ok_or("unresolved dependency")?;
  if matches.next().is_none() {
    return Ok(first.clone());
  }
  if version.is_some() && source.is_none() {
    return ids
      .iter()
      .find(|id| id.name == name && Some(id.version.as_str()) == version && id.source.is_empty())
      .cloned()
      .ok_or("ambiguous source");
  }
  Err("ambiguous dependency")
}
type Graph = BTreeMap<Id, (Option<String>, BTreeSet<Id>)>;
fn normalize(sha: &str, ver: &str, m: &Members) -> Check<Graph> {
  let text = git(&["cat-file", "blob", &format!("{sha}:Cargo.lock")])?;
  let doc = Document::parse(&text).map_err(|_| "invalid lock")?;
  if doc.get("version").and_then(|v| v.as_integer()) != Some(4)
    || doc.iter().any(|(k, _)| !matches!(k, "version" | "package"))
  {
    return Err("unsupported lock");
  }
  let rows = doc.get("package").and_then(|v| v.as_array_of_tables()).ok_or("missing package list")?;
  let ids = rows.iter().map(Id::read).collect::<Check<Vec<_>>>()?;
  let mut graph = Graph::new();
  let mut seen = BTreeSet::new();
  for (row, id) in rows.iter().zip(&ids) {
    if row.iter().any(|(k, _)| !matches!(k, "name" | "version" | "source" | "checksum" | "dependencies")) {
      return Err("unknown lock field");
    }
    if id.source.is_empty() {
      let expected =
        if m.inherited.contains(&id.name) { ver } else { m.fixed.get(&id.name).ok_or("undeclared local member")? };
      if id.version != expected || !seen.insert(&id.name) {
        return Err("invalid local version");
      }
    }
    let mut deps = BTreeSet::new();
    if let Some(items) = row.get("dependencies") {
      for value in items.as_array().ok_or("invalid dependency list")? {
        let dep = resolve(&ids, value.as_str().ok_or("invalid edge")?)?;
        if !deps.insert(dep.canonical(m)) {
          return Err("duplicate dependency");
        }
      }
    }
    let checksum = row.get("checksum").map(|v| v.as_str().map(String::from).ok_or("invalid checksum")).transpose()?;
    if graph.insert(id.canonical(m), (checksum, deps)).is_some() {
      return Err("duplicate identity");
    }
  }
  if seen.len() != m.inherited.len() + m.fixed.len() {
    return Err("missing lock entry");
  }
  Ok(graph)
}
pub(super) fn verify(sha: &str, prev: &str, next: &str) -> Check<()> {
  let parent = format!("{sha}^1");
  if workspace(&parent)? != workspace(sha)? {
    return Err("workspace changed");
  }
  let m = members(sha)?;
  if m.inherited.is_empty() {
    return Err("no inherited members");
  }
  let delta = git(&["diff-tree", "--no-commit-id", "--name-only", "-r", &parent, sha, "--"])?;
  if delta.lines().any(|p| p.ends_with("/Cargo.toml")) {
    return Err("changed member declaration");
  }
  if normalize(&parent, prev, &m)? != normalize(sha, next, &m)? {
    return Err("unexpected lock delta");
  }
  Ok(())
}

/// Compare every resolved Cargo node and edge to the pinned lock.
pub(super) fn metadata(sha: &str, input: &super::Value) -> Check<()> {
  use super::{field, version};
  let m = members(sha)?;
  let ver = version(sha)?.to_string();
  let graph = normalize(sha, &ver, &m)?;
  let mut ids = BTreeMap::new();
  let mut local = BTreeSet::new();
  for p in input["packages"].as_array().ok_or("missing packages")? {
    let key = field(p, "id")?;
    let id = Id {
      name:    field(p, "name")?.into(),
      version: field(p, "version")?.into(),
      source:  match p.get("source") {
        | Some(super::Value::Null) => {
          local.insert(key);
          String::new()
        },
        | _ => field(p, "source")?.into(),
      },
    };
    if id.source.is_empty() && m.inherited.contains(&id.name) && id.version != ver {
      return Err("stale metadata");
    }
    if ids.insert(key, id.canonical(&m)).is_some() {
      return Err("duplicate package");
    }
  }
  let listed = input["workspace_members"].as_array().ok_or("missing workspace")?;
  if listed.len() != local.len() || listed.iter().any(|key| !key.as_str().is_some_and(|s| local.remove(s))) {
    return Err("incomplete workspace");
  }
  let mut seen = BTreeSet::new();
  for node in input["resolve"]["nodes"].as_array().ok_or("missing resolution")? {
    let id = ids.get(field(node, "id")?).ok_or("unknown node")?;
    if !seen.insert(id) {
      return Err("duplicate graph node");
    }
    let mut edges = BTreeSet::new();
    for edge in node["dependencies"].as_array().ok_or("missing edges")? {
      if !edges.insert(ids.get(edge.as_str().ok_or("invalid edge")?).ok_or("missing target")?.clone()) {
        return Err("duplicate metadata edge");
      }
    }
    if graph.get(id).map(|(_, deps)| deps) != Some(&edges) {
      return Err("Cargo edge mismatch");
    }
  }
  if seen.len() != graph.len() || seen.len() != ids.len() {
    return Err("missing Cargo node");
  }
  Ok(())
}

pub(super) fn inventory(sha: &str, data: &super::Value) -> Check<String> {
  let m = members(sha)?;
  let v = if m.inherited.is_empty() { String::new() } else { super::version(sha)?.to_string() };
  let graph = normalize(sha, &v, &m)?;
  let mut ids: BTreeSet<_> = data["workspace_members"]
    .as_array()
    .ok_or("missing members")?
    .iter()
    .map(|id| id.as_str().ok_or("missing id"))
    .collect::<Check<_>>()?;
  let mut names = BTreeSet::new();
  for pkg in data["packages"].as_array().ok_or("missing packages")? {
    let name = super::field(pkg, "name")?;
    let expected = if m.inherited.contains(name) { &v } else { m.fixed.get(name).ok_or("unknown member")? };
    if !ids.remove(super::field(pkg, "id")?) || pkg["version"] != *expected || !names.insert(name) {
      return Err("member mismatch");
    }
  }
  if !ids.is_empty() || names.len() != m.inherited.len() + m.fixed.len() {
    return Err("missing member");
  }
  let edges: usize = graph.values().map(|(_, deps)| deps.len()).sum();
  Ok(format!("members={} packages={} edges={} public={}", names.len(), graph.len(), edges, m.public.len()))
}
