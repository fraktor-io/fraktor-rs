// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command, Output},
  sync::OnceLock,
};

use md_links_domain::{verdict, Lang, Link, Target};
use serde_json::Value;

// The CI workflow replay package and xtask both run this test.
fn run_cli(root: &Path) -> Output {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  let binary = CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  });
  Command::new(binary).arg("md-links").current_dir(root).output().unwrap()
}

/// A change to the tree the CLI reads, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The Japanese sibling exists on disk but is git-ignored, so it is not part of the tree.
  IgnoredSibling,
  /// The language switcher spells its own counterpart in another letter case.
  CaseFoldedSwitcher,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn git(root: &Path, args: &[&str]) {
  let status = Command::new("git").args(args).current_dir(root).status().unwrap();
  assert!(status.success(), "git {args:?}");
}

fn lang(code: &str) -> Lang {
  match code {
    | "en" => Lang::En,
    | "ja" => Lang::Ja,
    | other => panic!("unknown language {other}"),
  }
}

/// The domain verdict for the link of one trace state.
fn decide(state: &Value) -> &'static str {
  let link = &state["current"];
  let flag = |name: &str| link[name].as_bool().unwrap();
  let target = match link["target"].as_str().unwrap() {
    | "other" => Target::Other,
    | code => Target::Markdown(lang(code)),
  };
  verdict(Link {
    source: lang(link["source"].as_str().unwrap()),
    target,
    tracked: flag("tracked"),
    ja_sibling: flag("sibling"),
    counterpart: flag("switcher"),
  })
  .code()
}

/// Builds a tree holding the link of one trace state and returns the CLI verdict code.
fn observe(state: &Value, mutant: Mutant, root: &Path) -> String {
  let link = &state["current"];
  let field = |name: &str| link[name].as_str().unwrap();
  let flag = |name: &str| link[name].as_bool().unwrap();
  let ja = field("source") == "ja";
  let source = if ja { "docs/page.ja.md" } else { "docs/page.md" };
  let (target, href) = match (flag("switcher"), field("target")) {
    | (true, _) if ja => ("docs/page.md", "page.md"),
    | (true, _) => ("docs/page.ja.md", if mutant == Mutant::CaseFoldedSwitcher { "PAGE.ja.md" } else { "page.ja.md" }),
    | (false, "en") => ("guide/intro.md", "../guide/intro.md"),
    | (false, "ja") => ("guide/intro.ja.md", "../guide/intro.ja.md"),
    | (false, _) => ("guide/run.sh", "../guide/run.sh"),
  };
  git(root, &["init", "-q"]);
  write(root, source, &format!("# Page\n\nSee [the target]({href}).\n"));
  if flag("tracked") {
    write(root, target, "# Target\n");
  }
  if flag("sibling") && !flag("switcher") {
    write(root, "guide/intro.ja.md", "# Target\n");
    if mutant == Mutant::IgnoredSibling {
      write(root, ".gitignore", "*.ja.md\n!docs/*.ja.md\n");
    }
  }
  git(root, &["add", "-A"]);
  let output = run_cli(root);
  let stderr = String::from_utf8_lossy(&output.stderr);
  match output.status.code() {
    | Some(0) => "valid".to_string(),
    | Some(1) => {
      let prefix = format!("{source}:3: ");
      let line = stderr.lines().find_map(|l| l.strip_prefix(&prefix)).unwrap_or_else(|| panic!("{stderr}"));
      let (code, detail) = line.split_once(": ").unwrap();
      assert!(detail.starts_with(&format!("({href}) ")), "{line}");
      code.to_string()
    },
    | other => panic!("unexpected exit {other:?}: {stderr}"),
  }
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/md_links.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 12);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = state["result"].as_str().unwrap();
    let domain = decide(state);
    if domain != expected {
      return Err(Divergence {
        step,
        action,
        field: "domain",
        expected: expected.to_string(),
        actual: domain.to_string(),
      });
    }
    let root = env::temp_dir().join(format!("md-links-{}-{}-{step}", id(), mutant as u8));
    fs::create_dir(&root).unwrap();
    let actual = observe(state, mutant, &root);
    fs::remove_dir_all(&root).unwrap();
    if actual != expected {
      return Err(Divergence { step, action, field: "result", expected: expected.to_string(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_md_links_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn ignored_sibling_diverges() {
  let divergence = Divergence {
    step:     5,
    action:   "step",
    field:    "result",
    expected: "ja-to-en".to_string(),
    actual:   "valid".to_string(),
  };
  assert_eq!(replay(Mutant::IgnoredSibling), Err(divergence));
}

#[test]
fn case_folded_switcher_diverges() {
  let divergence = Divergence {
    step:     2,
    action:   "step",
    field:    "result",
    expected: "valid".to_string(),
    actual:   "missing".to_string(),
  };
  assert_eq!(replay(Mutant::CaseFoldedSwitcher), Err(divergence));
}
