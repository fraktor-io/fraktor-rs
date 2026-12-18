// SPDX-License-Identifier: Apache-2.0
use std::{collections::HashSet, fs, path::Path, process::Command};

use md_links_domain::{verdict, Lang, Link, Target, Verdict};
use pulldown_cmark::{Event, LinkType, Options, Parser, Tag};

const EXTERNAL: [&str; 3] = ["http://", "https://", "mailto:"];

/// Tracked and untracked-but-not-ignored files that exist in the working tree.
///
/// Existence is decided from this set rather than the file system, so a case-insensitive
/// checkout or an ignored local directory never accepts a link that fails on Linux CI.
struct Tree {
  files: HashSet<String>,
  dirs:  HashSet<String>,
}

impl Tree {
  fn load() -> Result<Self, String> {
    let output = Command::new("git")
      .args(["ls-files", "-z", "--cached", "--others", "--exclude-standard"])
      .output()
      .map_err(|e| format!("git ls-files: {e}"))?;
    if !output.status.success() {
      return Err(format!("git ls-files: {}", String::from_utf8_lossy(&output.stderr)));
    }
    let listed = String::from_utf8(output.stdout).map_err(|e| format!("git ls-files: {e}"))?;
    let files: HashSet<String> = listed
      .split('\0')
      .filter(|p| !p.is_empty() && Path::new(p).symlink_metadata().is_ok())
      .map(String::from)
      .collect();
    let mut dirs = HashSet::from([String::new()]);
    for file in &files {
      let mut rest = file.as_str();
      while let Some((parent, _)) = rest.rsplit_once('/') {
        if !dirs.insert(parent.to_string()) {
          break;
        }
        rest = parent;
      }
    }
    Ok(Self { files, dirs })
  }

  fn tracked(&self, path: &str) -> bool {
    self.files.contains(path) || self.dirs.contains(path)
  }
}

fn lang(path: &str) -> Lang {
  if path.ends_with(".ja.md") {
    Lang::Ja
  } else {
    Lang::En
  }
}

fn counterpart(path: &str) -> Option<String> {
  match path.strip_suffix(".ja.md") {
    | Some(stem) => Some(format!("{stem}.md")),
    | None => path.strip_suffix(".md").map(|stem| format!("{stem}.ja.md")),
  }
}

fn percent_decode(raw: &str) -> String {
  let bytes = raw.as_bytes();
  let mut out = Vec::with_capacity(bytes.len());
  let mut i = 0;
  while i < bytes.len() {
    let hex =
      bytes.get(i + 1..i + 3).and_then(|h| std::str::from_utf8(h).ok()).and_then(|h| u8::from_str_radix(h, 16).ok());
    match (bytes[i], hex) {
      | (b'%', Some(byte)) => {
        out.push(byte);
        i += 3;
      },
      | (byte, _) => {
        out.push(byte);
        i += 1;
      },
    }
  }
  String::from_utf8_lossy(&out).into_owned()
}

/// Resolves a link destination against the source file, or `None` when the link is not a
/// relative path (external URL or same-file anchor). `Err` holds a path that escapes the root.
fn resolve(source: &str, dest: &str) -> Option<Result<String, ()>> {
  let lower = dest.to_ascii_lowercase();
  if dest.is_empty() || dest.starts_with('#') || EXTERNAL.iter().any(|scheme| lower.starts_with(scheme)) {
    return None;
  }
  let path = dest.split(['#', '?']).next().unwrap_or_default();
  let path = percent_decode(path);
  let (base, rel) = match path.strip_prefix('/') {
    | Some(rooted) => ("", rooted),
    | None => (source.rsplit_once('/').map_or("", |(dir, _)| dir), path.as_str()),
  };
  let mut parts: Vec<&str> = base.split('/').filter(|p| !p.is_empty()).collect();
  for part in rel.split('/') {
    match part {
      | "" | "." => {},
      | ".." => {
        if parts.pop().is_none() {
          return Some(Err(()));
        }
      },
      | name => parts.push(name),
    }
  }
  Some(Ok(parts.join("/")))
}

fn judge(tree: &Tree, source: &str, target: &str) -> Verdict {
  let kind = match target {
    | t if t.ends_with(".ja.md") => Target::Markdown(Lang::Ja),
    | t if t.ends_with(".md") => Target::Markdown(Lang::En),
    | _ => Target::Other,
  };
  let ja_sibling =
    kind == Target::Markdown(Lang::En) && counterpart(target).is_some_and(|sibling| tree.files.contains(&sibling));
  verdict(Link {
    source: lang(source),
    target: kind,
    tracked: tree.tracked(target),
    ja_sibling,
    counterpart: counterpart(source).as_deref() == Some(target),
  })
}

fn advice(verdict: Verdict, target: &str) -> String {
  match verdict {
    | Verdict::JaToEn => format!("link the Japanese page {} instead", counterpart(target).unwrap_or_default()),
    | Verdict::EnToJa => format!("link the English page {} instead", counterpart(target).unwrap_or_default()),
    | _ => format!("{target} is not a tracked file or directory"),
  }
}

fn check_file(tree: &Tree, source: &str, text: &str) -> Vec<String> {
  let mut found = vec![];
  let options = Options::ENABLE_TABLES | Options::ENABLE_FOOTNOTES;
  for (event, range) in Parser::new_ext(text, options).into_offset_iter() {
    let dest = match event {
      | Event::Start(Tag::Link { link_type: LinkType::Email, .. }) => continue,
      | Event::Start(Tag::Link { dest_url, .. } | Tag::Image { dest_url, .. }) => dest_url,
      | _ => continue,
    };
    let result = match resolve(source, &dest) {
      | None => continue,
      | Some(Ok(target)) => (judge(tree, source, &target), target),
      | Some(Err(())) => (Verdict::Missing, dest.to_string()),
    };
    if let (verdict @ (Verdict::Missing | Verdict::JaToEn | Verdict::EnToJa), target) = result {
      let line = text[..range.start].matches('\n').count() + 1;
      found.push(format!("{source}:{line}: {}: ({dest}) {}", verdict.code(), advice(verdict, &target)));
    }
  }
  found
}

/// Checks every relative link in the Markdown files of the repository rooted at the working
/// directory.
pub fn run() -> Result<(), String> {
  let tree = Tree::load()?;
  let mut sources: Vec<&String> =
    tree.files.iter().filter(|p| p.ends_with(".md") && !Path::new(p).is_symlink()).collect();
  sources.sort();
  let mut violations = 0;
  for source in sources {
    let text = fs::read_to_string(source).map_err(|e| format!("{source}: {e}"))?;
    for finding in check_file(&tree, source, &text) {
      eprintln!("{finding}");
      violations += 1;
    }
  }
  if violations == 0 {
    Ok(())
  } else {
    Err(format!("md-links: {violations} violation(s)"))
  }
}
