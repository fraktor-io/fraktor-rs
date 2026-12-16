// SPDX-License-Identifier: Apache-2.0
use std::collections::BTreeMap;

use proc_macro2::{TokenStream, TokenTree};
use toml::Value;
use xtask_domain::derive::{resolve, Edges, Kind};

pub fn reads(reader: &str, text: &str, edges: &mut Edges) -> Option<()> {
  if !text.contains("include") {
    return Some(());
  }
  tokens(reader, text.parse().ok()?, edges)
}

fn tokens(reader: &str, stream: TokenStream, edges: &mut Edges) -> Option<()> {
  let mut it = stream.into_iter().peekable();
  while let Some(t) = it.next() {
    match t {
      | TokenTree::Group(g) => tokens(reader, g.stream(), edges)?,
      | TokenTree::Ident(id)
        if matches!(id.to_string().trim_start_matches("r#"), "include_str" | "include_bytes" | "include")
          && matches!(it.peek(), Some(TokenTree::Punct(p)) if p.as_char() == '!') =>
      {
        it.next();
        let TokenTree::Group(args) = it.next()? else {
          return None;
        };
        let mut args = args.stream().into_iter();
        let TokenTree::Literal(lit) = args.next()? else {
          return None;
        };
        if let Some(t) = args.next() {
          if !matches!(t, TokenTree::Punct(p) if p.as_char() == ',') || args.next().is_some() {
            return None;
          }
        }
        let path = syn::parse_str::<syn::LitStr>(&lit.to_string()).ok()?.value();
        edges.insert((resolve(reader, &path)?, Kind::Read, reader.into()));
      },
      | _ => (),
    }
  }
  Some(())
}

pub type Manifests = BTreeMap<String, Value>;

fn inherited<'a>(reader: &str, manifests: &'a Manifests, alias: &str) -> Option<(&'a str, &'a Value)> {
  if let Some(workspace) = manifests.get(reader)?.get("package").and_then(|p| p.get("workspace")) {
    let root = resolve(reader, workspace.as_str()?)?;
    let manifest = if root.is_empty() { "Cargo.toml".to_owned() } else { format!("{root}/Cargo.toml") };
    let (path, m) = manifests.get_key_value(&manifest)?;
    return Some((path, m.get("workspace")?.get("dependencies")?.get(alias)?));
  }
  let mut dir = std::path::Path::new(reader).parent();
  while let Some(d) = dir {
    if let Some((path, m)) = manifests.get_key_value(d.join("Cargo.toml").to_str()?) {
      if let Some(ws) = m.get("workspace") {
        return Some((path, ws.get("dependencies")?.get(alias)?));
      }
    }
    dir = d.parent();
  }
  None
}

fn dependencies(
  reader: &str,
  section: &Value,
  manifests: &Manifests,
  files: &BTreeMap<String, String>,
  edges: &mut Edges,
) -> Option<()> {
  for kind in ["dependencies", "dev-dependencies", "build-dependencies"] {
    let Some(table) = section.get(kind) else {
      continue;
    };
    for (alias, dep) in table.as_table()? {
      let (from, spec) = if let Some(flag) = dep.get("workspace") {
        if !flag.as_bool()? || dep.get("path").is_some() {
          return None;
        }
        inherited(reader, manifests, alias)?
      } else {
        (reader, dep)
      };
      if spec.is_str() {
        continue;
      }
      let Some(path) = spec.as_table()?.get("path") else {
        continue;
      };
      let root = resolve(from, path.as_str()?)?;
      let prefix = if root.is_empty() { String::new() } else { format!("{root}/") };
      if !manifests.contains_key(&format!("{prefix}Cargo.toml")) {
        return None;
      }
      for (p, _) in files.range(prefix.clone()..).take_while(|(p, _)| p.starts_with(&prefix)) {
        edges.insert((p.clone(), Kind::Read, reader.into()));
      }
    }
  }
  Some(())
}

pub fn cargo_edges(manifests: &Manifests, files: &BTreeMap<String, String>, edges: &mut Edges) -> Option<()> {
  for (reader, m) in manifests {
    dependencies(reader, m, manifests, files, edges)?;
    if let Some(targets) = m.get("target") {
      for target in targets.as_table()?.values() {
        dependencies(reader, target, manifests, files, edges)?;
      }
    }
    for kind in ["lib", "bin", "test", "example", "bench"] {
      if let Some(t) = m.get(kind) {
        for target in t.as_array().map(Vec::as_slice).unwrap_or(std::slice::from_ref(t)) {
          if let Some(path) = target.get("path") {
            edges.insert((resolve(reader, path.as_str()?)?, Kind::Read, reader.clone()));
          }
        }
      }
    }
  }
  Some(())
}
