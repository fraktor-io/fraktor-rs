// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  io::Write,
  path::{Path, PathBuf},
  process::{Command, Stdio},
};

use serde_json::{json, Value};

const TOOL: &str = "tools/xtask/xtask/src/bin/release.rs";
const PRODUCT: &str = "crates/fraktor-actor/src/lib.rs";

fn git(dir: &Path, args: &[&str]) -> String {
  let out = Command::new("git")
    .current_dir(dir)
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .args(["-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid"])
    .args(args)
    .output()
    .unwrap();
  assert!(out.status.success(), "{:?}", String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().trim().to_owned()
}

fn tree(dir: &Path, name: &str, parents: &[&str]) -> String {
  let p = dir.join(name);
  fs::create_dir_all(p.parent().unwrap()).unwrap();
  fs::write(p, name).unwrap();
  git(dir, &["add", "-A"]);
  let tree = git(dir, &["write-tree"]);
  let mut args = vec!["commit-tree", &tree, "-m", "example"];
  for p in parents {
    args.extend(["-p", *p]);
  }
  git(dir, &args)
}

fn call(d: &Path, mode: &str, event: &str, base: &str, head: &str, input: &Value) -> Option<String> {
  let mut c = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .env_clear()
    .env("PATH", "/usr/bin:/bin")
    .env("GIT_CONFIG_NOSYSTEM", "1")
    .env("GIT_CONFIG_GLOBAL", "/dev/null")
    .current_dir(d)
    .args([mode, event, base, head])
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::null())
    .spawn()
    .unwrap();
  let sent = c.stdin.take().unwrap().write_all(input.to_string().as_bytes());
  let o = c.wait_with_output().unwrap();
  sent.ok()?;
  o.status.success().then(|| String::from_utf8(o.stdout).unwrap().trim().to_owned())
}

fn node(path: &str) -> Value {
  json!({"path": path, "dependencies": [], "generated": [], "registrations": []})
}

fn input(base: &str, head: &str) -> Value {
  json!({
      "context": {
          "event": "merge_group",
          "base": base,
          "head": head,
          "run": 12,
          "attempt": 2,
          "parts": 3,
          "shards": 7,
          "stage": "group"
      },
      "old": {"revision": base, "complete": true, "nodes": []},
      "new": {"revision": head, "complete": true, "nodes": [node(TOOL), node(PRODUCT)]}
  })
}

fn init(tag: &str) -> PathBuf {
  let dir = std::env::temp_dir().join(format!("selection-{tag}-{}", std::process::id()));
  fs::create_dir(&dir).unwrap();
  git(&dir, &["init", "--template=", "-q"]);
  dir
}

fn route(d: &Path, data: &Value) -> String {
  let t = &data["context"];
  call(d, "trees", t["event"].as_str().unwrap(), t["base"].as_str().unwrap(), t["head"].as_str().unwrap(), data)
    .unwrap()
    .split_whitespace()
    .nth(6)
    .unwrap()
    .to_owned()
}

#[test]
fn combined_history() {
  let dir = init("trees");
  let d = dir.as_path();
  let base = tree(d, "README.md", &[]);
  let first = tree(d, TOOL, &[&base]);
  let merged = tree(d, TOOL, &[&base, &first]);
  let group = tree(d, PRODUCT, &[&merged]);
  let i = input(&base, &group);
  assert_eq!(route(d, &i), "both");
  for b in [&merged, &first, &group, &"f".repeat(40)] {
    assert!(call(d, "trees", "merge_group", b, &group, &i).is_none());
  }
  let mut pr = input(&base, &merged);
  pr["new"]["nodes"] = json!([node(TOOL)]);
  pr["context"]["event"] = json!("pull_request");
  pr["context"]["stage"] = json!("ready");
  pr["context"]["source"] = json!(first);
  assert_eq!(route(d, &pr), "tools");
  let mut wrong = pr.clone();
  wrong["context"]["source"] = json!(group);
  assert!(call(d, "trees", "pull_request", &base, &merged, &wrong).is_none());
  pr["context"]["stage"] = json!("draft");
  let draft = call(d, "trees", "pull_request", &base, &merged, &pr).unwrap();
  assert!(draft.contains("fast-gates") && !draft.contains("tools-locked"));
  pr["context"]["stage"] = json!("ready");
  pr["context"]["base"] = json!(first);
  pr["old"]["revision"] = json!(first);
  assert!(call(d, "trees", "pull_request", &first, &merged, &pr).is_none());
  let mut broken = i;
  broken["new"]["revision"] = json!(first);
  assert!(call(d, "trees", "merge_group", &base, &group, &broken).is_none());
  fs::rename(d.join(TOOL), d.join("crates/moved.rs")).unwrap();
  let moved = tree(d, "README.md", &[&group]);
  let mut swapped = input(&group, &moved);
  swapped["old"]["nodes"] = json!([node(TOOL)]);
  swapped["new"]["nodes"] = json!([node("crates/moved.rs")]);
  assert_eq!(route(d, &swapped), "both");
  fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn either_tree_can_add_consumers() {
  let dir = init("graph");
  let d = dir.as_path();
  let root = tree(d, PRODUCT, &[]);
  let middle = tree(d, "tools/xtask/xtask-domain/src/release.rs", &[&root]);
  let base = tree(d, TOOL, &[&middle]);
  fs::write(d.join(TOOL), "revision").unwrap();
  let head = tree(d, PRODUCT, &[&base]);
  let mut i = input(&base, &head);
  i["old"]["nodes"] = i["new"]["nodes"].clone();
  assert_eq!(route(d, &i), "tools");
  for side in ["old", "new"] {
    for relation in ["dependencies", "generated", "registrations"] {
      let mut patch = i.clone();
      patch[side]["nodes"][0][relation] = json!([PRODUCT]);
      assert_eq!(route(d, &patch), "both");
      patch[side]["nodes"][0][relation] = json!(["unknown"]);
      assert_eq!(route(d, &patch), "both");
    }
    let mut chain = i.clone();
    let via = "tools/xtask/xtask-domain/src/release.rs";
    chain[side]["nodes"] = json!([node(TOOL), node(PRODUCT), node(via)]);
    chain[side]["nodes"][0]["dependencies"] = json!([via]);
    chain[side]["nodes"][2]["registrations"] = json!([TOOL]);
    assert_eq!(route(d, &chain), "tools");
    chain[side]["nodes"][2]["generated"] = json!([PRODUCT]);
    assert_eq!(route(d, &chain), "both");
    let mut partial = i.clone();
    partial[side]["complete"] = json!(false);
    assert_eq!(route(d, &partial), "both");
    partial[side]["complete"] = json!(true);
    partial[side]["nodes"] = json!([]);
    assert_eq!(route(d, &partial), "both");
  }
  fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn isolated_candidate_does_not_authorize_omissions() {
  let root = init("trusted");
  let d = root.as_path();
  let base = tree(d, "README.md", &[]);
  let mid = tree(d, TOOL, &[&base]);
  let head = tree(d, PRODUCT, &[&mid]);
  let other = init("candidate");
  for entry in fs::read_dir(d.join(".git/objects")).unwrap() {
    let item = entry.unwrap();
    if item.file_name().len() != 2 {
      continue;
    }
    let target = other.join(".git/objects").join(item.file_name());
    fs::create_dir(&target).unwrap();
    for src in fs::read_dir(item.path()).unwrap() {
      let file = src.unwrap();
      fs::copy(file.path(), target.join(file.file_name())).unwrap();
    }
  }
  let mut i = input(&base, &head);
  let proposal = call(&other, "trees", "merge_group", &base, &head, &i).unwrap();
  i["proposal"] = json!(proposal);
  assert!(call(d, "compare", "merge_group", &base, &head, &i).is_some());
  i["proposal"] = json!(proposal.replace(" syn_checker", ""));
  assert!(call(d, "compare", "merge_group", &base, &head, &i).is_none());
  i["proposal"] = json!(proposal.replace(&head, &mid));
  assert!(call(d, "compare", "merge_group", &base, &head, &i).is_none());
  fs::remove_dir_all(other).unwrap();
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn side_parent_not_group_base() {
  let dir = init("side");
  let d = dir.as_path();
  let base = tree(d, "README.md", &[]);
  let side = tree(d, TOOL, &[&base]);
  let group = tree(d, PRODUCT, &[&base, &side]);
  let i = input(&side, &group);
  assert!(call(d, "trees", "merge_group", &side, &group, &i).is_none());
  fs::remove_dir_all(dir).unwrap();
}

#[test]
fn unbound_pr_rejected() {
  let dir = init("unbound");
  let d = dir.as_path();
  let base = tree(d, "README.md", &[]);
  let side = tree(d, TOOL, &[&base]);
  let group = tree(d, PRODUCT, &[&base, &side]);
  let mut i = input(&base, &group);
  i["context"]["event"] = json!("pull_request");
  i["context"]["stage"] = json!("ready");
  assert!(call(d, "trees", "pull_request", &base, &group, &i).is_none());
  fs::remove_dir_all(dir).unwrap();
}

#[test]
fn omitted_consumer_on_either_revision() {
  for side in ["old", "new"] {
    let dir = init(side);
    let d = dir.as_path();
    let root = tree(d, PRODUCT, &[]);
    let base = tree(d, TOOL, &[&root]);
    let reader = d.join(PRODUCT);
    fs::write(&reader, format!("const INPUT:&str=include_str!(\"../../../{TOOL}\");")).unwrap();
    let prior = tree(d, "README.md", &[&base]);
    fs::write(d.join(TOOL), "new").unwrap();
    let head = tree(d, "README.md", &[&prior]);
    let mut i = input(&prior, &head);
    i["old"]["nodes"] = i["new"]["nodes"].clone();
    i[side]["nodes"][0]["dependencies"] = json!([]);
    assert_eq!(route(d, &i), "both");
    fs::remove_dir_all(dir).unwrap();
  }
}

#[test]
fn real_site_and_draft() {
  let dir = init("site");
  let d = dir.as_path();
  let base = tree(d, "README.md", &[]);
  let site = "website/scripts/build_site.py";
  let f = tree(d, site, &[&base]);
  git(d, &["update-index", "--chmod=+x", site]);
  let oid = git(d, &["write-tree"]);
  let merge = git(d, &["commit-tree", &oid, "-p", &base, "-p", &f, "-m", "test"]);
  let mut data = input(&base, &merge);
  data["new"]["nodes"] = json!([node(site)]);
  data["context"]["event"] = json!("pull_request");
  data["context"]["source"] = json!(f);
  for stage in ["ready", "draft"] {
    data["context"]["stage"] = json!(stage);
    data["context"]["attempt"] = json!(2);
    let result = call(d, "trees", "pull_request", &base, &merge, &data).unwrap();
    assert!(
      result.contains("docs-check")
        && result.contains("docs-ci/website")
        && result.contains("docs-ci/hygiene")
        && !result.contains("fast-gates")
    );
  }
  data["context"]["stage"] = json!("draft");
  data["context"]["attempt"] = json!(1);
  let draft_first = call(d, "trees", "pull_request", &base, &merge, &data).unwrap();
  assert!(
    draft_first.contains("docs-check")
      && draft_first.contains("docs-ci/website")
      && !draft_first.contains("docs-ci/hygiene")
      && !draft_first.contains("fast-gates")
  );
  data["context"]["stage"] = json!("ready");
  data["context"]["attempt"] = json!(1);
  let ready_first = call(d, "trees", "pull_request", &base, &merge, &data).unwrap();
  assert!(ready_first.contains("docs-ci/hygiene"));
  fs::remove_dir_all(dir).unwrap();
}

#[test]
fn generated_and_registration_edges_are_checked() {
  for (tag, reader, text) in [
    ("reg", "quint-verify/test.json", format!("{{\"spec\":\"{TOOL}\"}}")),
    (
      "gen",
      "tools/lean/targets/example.json",
      format!("{{\"rust_paths\":[\"{TOOL}\"],\"lean_paths\":[\"{PRODUCT}\"]}}"),
    ),
  ] {
    let dir = init(tag);
    let d = dir.as_path();
    let root = tree(d, PRODUCT, &[]);
    let prior = tree(d, reader, &[&root]);
    fs::write(d.join(reader), text).unwrap();
    let base = tree(d, TOOL, &[&prior]);
    fs::write(d.join(TOOL), "changed").unwrap();
    let head = tree(d, PRODUCT, &[&base]);
    let mut data = input(&base, &head);
    for side in ["old", "new"] {
      data[side]["nodes"] = json!([node(TOOL), node(PRODUCT), node(reader)]);
    }
    assert_eq!(route(d, &data), "both");
    fs::remove_dir_all(&dir).unwrap();
  }
}

#[test]
fn comments_and_strings() {
  let dir = init("literal");
  let root = tree(&dir, PRODUCT, &[]);
  fs::write(
    dir.join(PRODUCT),
    r####"// include_str!
 /* include_bytes! */ const X: [&str;2]=["include_str!", r#"include!("fake")"#];"####,
  )
  .unwrap();
  let base = tree(&dir, "README.md", &[&root]);
  let head = tree(&dir, TOOL, &[&base]);
  let mut i = input(&base, &head);
  i["new"]["nodes"] = json!([node(TOOL)]);
  assert_eq!(route(&dir, &i), "tools");
  fs::remove_dir_all(dir).unwrap();
}

#[test]
fn docs_manifest_and_consumer() {
  use xtask_domain::{
    graph::{combined, Inventory, Node},
    selection::{select, Change},
  };
  let path = "tools/doc-semantic-verify/Cargo.toml";
  let mut c = Change { path, blob: "a", regular: true, before: "0", added: true };
  assert_eq!(select(std::slice::from_ref(&c)).unwrap().route, "both");
  for path in ["tools/doc-semantic-verify/Cargo.lock", "website/Cargo.toml", "website/Cargo.lock"] {
    c.path = path;
    assert_eq!(select(std::slice::from_ref(&c)).unwrap().route, "both");
  }
  c.path = TOOL;
  let a = Inventory { revision: "a", complete: true, nodes: vec![] };
  let n = |path, deps| Node { path, blob: "a", dependencies: deps, generated: vec![], registrations: vec![] };
  let b = Inventory {
    revision: "b",
    complete: true,
    nodes:    vec![n(TOOL, vec!["website/docs/index.md"]), n("website/docs/index.md", vec![])],
  };
  assert!(combined(&[c], &a, &b).unwrap().0.independent.contains(&"docs-ci/semantic"));
}

#[test]
fn manifest_edges() {
  for (tag, source, owner, want) in [
    ("xt", "tools/xtask/xtask-domain/src/release.rs", "tools/xtask/xtask", "tools"),
    ("pr", "crates/fraktor-actor/src/lib.rs", "examples", "product"),
    ("cross", "tools/xtask/xtask-domain/src/release.rs", "examples", "both"),
  ] {
    let d = init(tag);
    let manifest = format!("{owner}/Cargo.toml");
    let dep = source.split_once("/src").unwrap().0;
    let source_manifest = format!("{dep}/Cargo.toml");
    let dep_pkg = if tag == "pr" { "fraktor-actor" } else { "dep" };
    let root_toml = if dep.starts_with("crates/") {
      format!("[workspace]\nmembers=['{dep}']\n[workspace.dependencies]\npath-alias={{path='{dep}'}}")
    } else {
      format!("[workspace.dependencies]\npath-alias={{path='{dep}'}}")
    };
    for (name, text) in [
      ("Cargo.toml", root_toml),
      (&manifest, "[dependencies]\npath-alias.workspace=true".into()),
      (&source_manifest, format!("[package]\nname='{dep_pkg}'")),
    ] {
      fs::create_dir_all(d.join(name).parent().unwrap()).unwrap();
      fs::write(d.join(name), text).unwrap();
    }
    let base = tree(&d, "README.md", &[]);
    let head = tree(&d, source, &[&base]);
    let mut i = input(&base, &head);
    i["new"]["nodes"] = json!([node(source), node(&manifest)]);
    assert_eq!(route(&d, &i), "both", "missing {tag}");
    i["new"]["nodes"][0]["dependencies"] = json!([manifest]);
    assert_eq!(route(&d, &i), want, "{tag}");
    fs::remove_dir_all(d).unwrap();
  }
}

#[test]
fn literal_and_unsupported_macro_forms() {
  let d = init("macros");
  let root = tree(&d, TOOL, &[]);
  let include = |source: &str| {
    fs::write(d.join(TOOL), source).unwrap();
    let rev = tree(&d, "README.md", &[&root]);
    let output = Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(&d).args(["inventory", &rev]).output().unwrap();
    if !output.status.success() {
      return None;
    }
    let g: Value = serde_json::from_slice(&output.stdout).unwrap();
    Some(g["nodes"][0]["dependencies"].clone())
  };
  assert_eq!(
    include(r##"const X:&str=include_str /* a */ ! ( r#"../../../../../README.md"#, );"##),
    Some(json!([TOOL]))
  );
  assert_eq!(include(r#"include_bytes!("../../../../../README.md");"#), Some(json!([TOOL])));
  assert_eq!(include(r#"include!("../../../../../README.md");"#), Some(json!([TOOL])));
  assert_eq!(include(r#"include_str!(concat!("x","y"))"#), None);
  assert_eq!(include(r#"include_str!("missing")"#), None);
  fs::remove_dir_all(d).unwrap();
}
