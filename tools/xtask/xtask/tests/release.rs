// SPDX-License-Identifier: Apache-2.0
#[path = "release/parity.rs"]
mod parity;
use std::{
  cell::RefCell,
  fmt::Debug,
  fs,
  io::Write,
  path::PathBuf,
  process::{Command, Stdio},
  rc::Rc,
};

use quint_connect::{
  runner::{run_test, Config as ReplayConfig, RunConfig},
  *,
};
use serde::Deserialize;
use serde_json::{json, Value};
use xtask_release_domain::{decide, recoverable, unsent, Decision, Evidence};
struct History {
  root: PathBuf,
  base: String,
  bump: String,
  tip:  String,
}
fn git(root: &std::path::Path, args: &[&str]) -> String {
  let o = Command::new("git").current_dir(root).args(args).output().unwrap();
  assert!(o.status.success(), "{:?}", o);
  String::from_utf8(o.stdout).unwrap().trim().into()
}
impl History {
  fn new() -> Self {
    static ID: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
      "release-{}-{}",
      std::process::id(),
      ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    fs::create_dir(&root).unwrap();
    git(&root, &["init", "-q", "--object-format=sha1"]);
    let mut h = Self { root, base: String::new(), bump: String::new(), tip: String::new() };
    h.base = h.commit("1.0.0", "\n");
    h.bump = h.commit("1.0.1", "\n");
    h.tip = h.commit("1.0.1", "\n");
    fs::write(h.root.join("Cargo.toml"), "dirty").unwrap();
    h
  }

  fn commit(&self, v: &str, nl: &str) -> String {
    fs::write(
            self.root.join("Cargo.toml"),
            format!("[workspace]{nl}members = [\"crates/core\", \"crates/private\"]{nl}[workspace.package]{nl}version = \"{v}\"{nl}"),
        )
        .unwrap();
    write_lock(self, v);
    git(&self.root, &["-c", "core.autocrlf=false", "add", "Cargo.toml", "Cargo.lock", "crates"]);
    git(&self.root, &[
      "-c",
      "user.name=Fixture",
      "-c",
      "user.email=fixture@example.invalid",
      "-c",
      "commit.gpgsign=false",
      "commit",
      "-qm",
      "fixture",
      "--allow-empty",
    ]);
    git(&self.root, &["rev-parse", "HEAD"])
  }

  fn save(&self, file: &str, v: &Value) {
    fs::write(self.root.join(file), v.to_string()).unwrap()
  }

  fn input(&self) -> Value {
    self.save("history.json", &history(&[]));
    self.save("preflight.json", &json!({"refs":format!("{}\trefs/heads/main\n",self.tip)}));
    json!({"eventBefore":self.tip,"main":self.tip,"refs":format!("{}\trefs/heads/main\n",self.tip),"pages":[{"page":1,"next":null,"items":[]}],"total":0,"known":[],"finalRefs":format!("{}\trefs/heads/main\n",self.tip)})
  }

  fn run(&self, input: &Value) -> String {
    self.invoke(input, &[])
  }

  fn invoke(&self, input: &Value, args: &[&str]) -> String {
    self.invoke_with_anchor(input, args, &self.base)
  }

  fn invoke_with_anchor(&self, input: &Value, args: &[&str], anchor: &str) -> String {
    let mut c = Command::new(env!("CARGO_BIN_EXE_release"))
      .args(args)
      .env("RELEASE_BASE_SHA", anchor)
      .env("RELEASE_CAPTURE", &self.root)
      .current_dir(&self.root)
      .stdin(Stdio::piped())
      .stdout(Stdio::piped())
      .spawn()
      .unwrap();
    c.stdin.take().unwrap().write_all(input.to_string().as_bytes()).unwrap();
    let o = c.wait_with_output().unwrap();
    if !o.status.success() {
      assert_eq!(o.status.code(), Some(2));
      assert!(o.stdout.is_empty());
      return "reject".into();
    }
    String::from_utf8(o.stdout).unwrap().trim().into()
  }
}
impl Drop for History {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.root).unwrap()
  }
}
#[test]
fn pending_after_cancel() {
  let h = History::new();
  assert_eq!(h.run(&h.input()), format!("tag {}", h.bump));
}
fn tagged(h: &History, complete: bool) -> Value {
  let mut s = h.input();
  s["refs"] = json!(format!("{}\trefs/heads/main\n{}\trefs/tags/v1.0.1\n", h.tip, h.bump));
  s["finalRefs"] = s["refs"].clone();
  h.save("preflight.json", &s);
  s["known"] = json!([{"sha":h.bump,"tag":"v1.0.1","state":"reserved"}]);
  let reserved = s["known"][0].clone();
  h.save("history.json", &history(std::slice::from_ref(&reserved)));
  if complete {
    fs::copy(saved().join("evidence/core-1.0.1.crate"), h.root.join("core-1.0.1.crate")).unwrap();
    let bot = json!({"login":"github-actions[bot]"});
    let lock = git(&h.root, &["show", &format!("{}:Cargo.lock", h.bump)]) + "\n";
    let body=json!({"version":"1.0.1","cargo_lock_sha256":digest(&lock),"layers":[["core"]],"crates":{"core":archive_digest("core-1.0.1.crate")}}).to_string();
    s["total"] = json!(1);
    s["known"] = json!([{"sha":h.bump,"tag":"v1.0.1","state":"completed","digest":digest(&body)}]);
    h.save("history.json", &history(&[reserved, s["known"][0].clone()]));
    s["pages"][0]["items"] = json!([{"tag_name":"v1.0.1","draft":false,"prerelease":false,"author":bot,"assets":[{"name":"release-manifest.json","body":body,"label":h.bump,"uploader":bot,"state":"uploaded"}]}]);
  }
  s
}
#[test]
fn reject_stale_or_inconsistent_evidence() {
  let h = History::new();
  for (key, value) in [
    ("main", json!(h.base)),
    ("main", json!("HEAD")),
    ("refs", json!(format!("{}{}", h.input()["refs"].as_str().unwrap(), h.input()["refs"].as_str().unwrap()))),
    ("refs", json!(format!("{}\trefs/heads/main\n{}\trefs/tags/v1.0.1^{{}}\n", h.tip, h.bump))),
  ] {
    let mut s = h.input();
    s[key] = value;
    assert_eq!(h.run(&s), "reject")
  }
  let mut s = tagged(&h, true);
  s["pages"][0]["items"][0]["assets"][0]["label"] = json!(h.tip);
  assert_eq!(h.run(&s), "reject");
  s = tagged(&h, false);
  s["refs"] = json!(format!("{}\trefs/heads/main\n{}\trefs/tags/v1.0.1\n", h.tip, h.tip));
  s["finalRefs"] = s["refs"].clone();
  h.save("preflight.json", &s);
  assert_eq!(h.run(&s), "reject");
}
#[test]
fn complete_once_then_next() {
  let mut h = History::new();
  h.tip = h.commit("1.0.2", "\n");
  assert_eq!(h.run(&tagged(&h, false)), format!("publish {}", h.bump));
  let mut s = tagged(&h, true);
  assert_eq!(h.run(&s), format!("tag {}", h.tip));
  s["refs"] =
    json!(format!("{}\trefs/heads/main\n{}\trefs/tags/v1.0.1\n{}\trefs/tags/v1.0.1^{{}}\n", h.tip, h.base, h.bump));
  s["finalRefs"] = s["refs"].clone();
  h.save("preflight.json", &s);
  assert_eq!(h.run(&s), format!("tag {}", h.tip));
}
#[test]
fn reject_crlf_and_rewind() {
  let mut h = History::new();
  let mut s = h.input();
  s["eventBefore"] = json!(h.tip);
  assert_eq!(h.run(&s), format!("tag {}", h.bump));
  s["finalRefs"] = json!(format!("{}\trefs/heads/main\n", h.tip));
  s["main"] = json!(h.bump);
  s["refs"] = json!(format!("{}\trefs/heads/main\n", h.bump));
  assert_eq!(h.run(&s), "reject");
  h.tip = h.commit("1.0.2", "\r\n");
  assert_eq!(h.run(&h.input()), "reject")
}
#[test]
fn namesake_registry_is_not_local() {
  let h = History::new();
  let mut m = json!({"workspace_root":"/ws","workspace_members":["a","b"],"packages":[{"id":"a","name":"top","targets":[{"kind":["lib"]}],"manifest_path":"/ws/crates/a/Cargo.toml","publish":null,"dependencies":[{"kind":null,"name":"log","source":"registry+https://example.invalid"}]},{"id":"b","name":"log","targets":[{"kind":["lib"]}],"manifest_path":"/ws/crates/b/Cargo.toml","publish":[]}]});
  assert_eq!(h.invoke(&m, &["dependencies"]), "ok");
  let dep = json!({"name":"log","rename":"alias","source":null,"path":"/ws/crates/b","kind":"build"});
  m["packages"][0]["dependencies"][0] = dep;
  assert_eq!(h.invoke(&m, &["dependencies"]), "reject");
  m["packages"][0]["dependencies"][0]["kind"] = json!("dev");
  assert_eq!(h.invoke(&m, &["dependencies"]), "ok");
  m["packages"][0]["publish"] = json!([]);
  assert_eq!(h.invoke(&m, &["dependencies"]), "reject");
}
#[derive(Default, Debug, Clone, Eq, PartialEq, Deserialize)]
struct Position {
  phase:    usize,
  selected: String,
}
#[derive(Default)]
struct Cli {
  state:             Position,
  repo:              Option<History>,
  mutated:           bool,
  forget_completion: bool,
  observed:          Rc<RefCell<Option<(String, Position, Position)>>>,
}
impl State<Cli> for Position {
  fn from_driver(d: &Cli) -> Result<Self> {
    Ok(d.state.clone())
  }
}
impl Driver for Cli {
  type State = Position;

  fn step(&mut self, step: &Step) -> Result {
    let h = self.repo.get_or_insert_with(History::new);
    let mut s = h.input();
    let mut phase = self.state.phase + 1;
    fn apply(step: &Step, h: &History, s: &mut Value, phase: &mut usize) -> Result {
      switch!(step {
      init=>{*phase=0;h.save("preflight.json",&json!({"refs":format!("{}\trefs/heads/main\n",h.bump)}));s["finalRefs"]=json!(format!("{}\trefs/heads/main\n",h.bump));s["main"]=json!(h.bump);s["refs"]=json!(format!("{}\trefs/heads/main\n",h.bump));},
      cancel=>{},
      equalRefs=>{},
      stale=>s["main"]=json!(h.bump),
      reserved=>*s=tagged(h,false),
      completed=>*s=tagged(h,true),
      replay=>*s=tagged(h,true)
      })
    }
    apply(step, h, &mut s, &mut phase)?;
    if self.forget_completion && phase == 6 {
      s = tagged(h, false);
    }
    let result = if self.mutated && phase == 2 { h.invoke_with_anchor(&s, &[], &h.tip) } else { h.run(&s) };
    let selected = match result.split_once(' ') {
      | Some((verb, sha)) => {
        assert_eq!(sha, h.bump);
        verb
      },
      | None => result.as_str(),
    };
    let expected_decision = match phase {
      | 0..=2 => decide(true, Evidence::Missing),
      | 3 => decide(false, Evidence::Missing),
      | 4 => decide(true, Evidence::Reserved),
      | _ => decide(true, Evidence::Complete),
    };
    let expected_verb = match expected_decision {
      | Decision::Tag => "tag",
      | Decision::Publish => "publish",
      | Decision::Advance => "none",
      | Decision::Reject => "reject",
    };
    let expected_state = Position { phase, selected: expected_verb.into() };
    if !self.mutated && !self.forget_completion {
      assert_eq!(selected, expected_verb);
    }
    self.state = Position { phase, selected: selected.into() };
    *self.observed.borrow_mut() = Some((step.action_taken.clone(), expected_state, self.state.clone()));
    Ok(())
  }
}
fn reject_quint_mutant<D, S>(
  driver: D,
  observed: Rc<RefCell<Option<(String, S, S)>>>,
  spec: &str,
  max_steps: usize,
  name: &str,
  expected: (&str, &S, &S),
) where
  D: Driver<State = S>,
  S: Clone + Debug + Eq, {
  let (expected_action, expected_state, actual_state) = expected;
  let config = ReplayConfig {
    test_name:  name.into(),
    gen_config: RunConfig {
      spec:        spec.into(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(max_steps),
      seed:        "0x561".into(),
    },
  };
  let err = run_test(driver, config).expect_err("mutant survived");
  let msg = err.to_string();
  assert!(msg.contains("State invariant failed"), "{name}: {err:#}");
  assert_eq!(
    observed.borrow().as_ref(),
    Some(&(expected_action.to_string(), expected_state.clone(), actual_state.clone())),
    "{name}: unexpected first divergence"
  );
}

#[quint_run(spec = "../specs/release.qnt", max_samples = 1, max_steps = 6)]
fn cancellation_replay() -> impl Driver {
  Cli::default()
}
#[test]
fn advancing_the_audit_base_loses_work() {
  let driver = Cli { mutated: true, ..Cli::default() };
  let observed = Rc::clone(&driver.observed);
  reject_quint_mutant(
    driver,
    observed,
    "../specs/release.qnt",
    6,
    "advancing_the_audit_base_loses_work",
    ("equalRefs", &Position { phase: 2, selected: "tag".into() }, &Position { phase: 2, selected: "none".into() }),
  );
}

#[test]
fn replaying_a_completed_release_is_detected() {
  let driver = Cli { forget_completion: true, ..Cli::default() };
  let observed = Rc::clone(&driver.observed);
  reject_quint_mutant(
    driver,
    observed,
    "../specs/release.qnt",
    6,
    "replaying_a_completed_release_is_detected",
    ("replay", &Position { phase: 6, selected: "none".into() }, &Position { phase: 6, selected: "publish".into() }),
  );
}
#[test]
fn reject_duplicate_draft_or_wrong_actor() {
  let h = History::new();
  let mut s = tagged(&h, true);
  let r = s["pages"][0]["items"][0].clone();
  for duplicate in [json!([r, r]), json!([])] {
    s["pages"][0]["items"] = duplicate;
    s["total"] = json!(s["pages"][0]["items"].as_array().unwrap().len());
    assert_eq!(h.run(&s), "reject");
  }
  s["total"] = json!(1);
  for (key, value) in
    [("draft", json!(true)), ("prerelease", json!(true)), ("author", json!({"login":"wrong"})), ("assets", json!([]))]
  {
    s["pages"][0]["items"] = json!([r]);
    s["pages"][0]["items"][0][key] = value;
    assert_eq!(h.run(&s), "reject");
  }
}

fn digest(s: &str) -> String {
  use sha2::{Digest, Sha256};
  format!("{:x}", Sha256::digest(s.as_bytes()))
}
fn write_lock(h: &History, v: &str) {
  for (name, decl) in [("core", "version.workspace = true"), ("private", "version = \"1.0.0\"\npublish = false")] {
    let dir = h.root.join("crates").join(name);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "").unwrap();
    fs::write(dir.join("Cargo.toml"), format!("[package]\nname = \"{name}\"\n{decl}\n")).unwrap();
  }
  fs::write(
    h.root.join("Cargo.lock"),
    format!(
      r#"version = 4
[[package]]
name = "core"
version = "{v}"
[[package]]
name = "private"
version = "1.0.0"
dependencies = ["core {v}"]
[[package]]
name = "core"
version = "1.0.0"
source = "registry+https://example.invalid"
"#
    ),
  )
  .unwrap();
}
#[test]
fn both_callers_keep_audited_base() {
  let h = History::new();
  git(&h.root, &["update-ref", "refs/remotes/origin/main", &h.base]);
  let mut s = h.input();
  s["base"] = json!(h.tip);
  assert_eq!(h.invoke(&s, &["tag"]), format!("tag {}", h.bump));
  let mut p = tagged(&h, false);
  p["base"] = json!(h.tip);
  assert_eq!(h.invoke(&p, &["publish", &h.bump]), format!("publish {}", h.bump));
  assert_eq!(h.invoke(&p, &["publish", &h.tip]), "reject");
  assert_eq!(h.invoke(&p, &["tag"]), "none");
}
#[test]
fn pages_and_preflight() {
  let h = History::new();
  let mut s = h.input();
  s["pages"] = json!([]);
  assert_eq!(h.run(&s), "reject");
  let mut s = h.input();
  s["pages"][0]["next"] = json!(2);
  assert_eq!(h.run(&s), "reject");
  let mut s = h.input();
  s["total"] = json!(1);
  assert_eq!(h.run(&s), "reject");
  let mut s = h.input();
  s["finalRefs"] = tagged(&h, false)["refs"].clone();
  assert_eq!(h.run(&s), "reject");
  let mut s = tagged(&h, true);
  let page = s["pages"][0]["items"].clone();
  s["pages"] = json!([{"page":1,"next":2,"items":[{"tag_name":"v0.1.0"}]},{"page":2,"next":null,"items":page}]);
  s["total"] = json!(2);
  assert_eq!(h.run(&s), "none");
  s["pages"][1]["page"] = json!(3);
  assert_eq!(h.run(&s), "reject");
}
#[test]
fn manifest_or_receipt_lost() {
  let h = History::new();
  let mut s = tagged(&h, true);
  s["pages"] = json!([{"page":1,"next":null,"items":[]}]);
  s["total"] = json!(0);
  assert_eq!(h.run(&s), "reject");
  s = tagged(&h, true);
  s["known"] = json!([]);
  assert_eq!(h.run(&s), "reject");
  s = tagged(&h, true);
  s["pages"][0]["items"][0]["assets"][0]["body"] = json!("{}");
  assert_eq!(h.run(&s), "reject");
}
#[test]
fn upload_failures() {
  let h = History::new();
  let run = |s: Value| h.invoke(&s, &["recovery"]);
  for (now, end) in [(840, 1030), (920, 920)] {
    assert_eq!(
      run(json!({"stage":"window","job":if now==840{900}else{1200},"reserve":60,"token":end,"now":now})),
      "stop"
    );
  }
  assert_eq!(run(json!({"stage":"window","job":900,"reserve":60,"token":1030,"now":839})), "within-window");
  assert_eq!(run(json!({"stage":"package-failed","index":1,"count":2,"receipt":true,"started":false})), "unsent 1");
  assert_eq!(
    run(json!({"stage":"response-lost","index":1,"count":3,"receipt":true,"started":true})),
    "reconcile 1 unsent 2"
  );
  assert_eq!(
    run(json!({"stage":"response-lost","index":1,"count":2,"receipt":false,"started":true})),
    "reconcile-only"
  );
  assert_eq!(run(json!({"stage":"exit","status":1,"stderr":""})), "reject");
  assert_eq!(run(json!({"stage":"exit","status":0,"stderr":"note"})), "success");
  assert_eq!(run(json!({"stage":"dispatch","pending":true})), "preserve-first-attempt");
}

#[test]
fn draft_requires_independent_bound_owner() {
  let h = History::new();
  let mut d = json!({"stage":"draft","author":"github-actions[bot]","draft":true,"id":91,"owner":42,"requester":13,"sha":h.bump,"tag":"v1.0.1","digest":"a".repeat(64),"approval":{"approved":true,"actor":42,"role":"admin","id":91,"sha":h.bump,"tag":"v1.0.1","digest":"a".repeat(64)}});
  d["approval"]["issued"] = json!(10);
  d["approval"]["expires"] = json!(20);
  h.save(
    "identity.json",
    &json!({"id":42,"role":"admin","repository":"fraktor-io/fraktor-rs","now":19,"authenticated":true}),
  );
  h.save("draft.json", &d);
  h.save("approval.json", &d["approval"]);
  assert_eq!(h.invoke(&d, &["recovery"]), "reviewed-draft");
  for now in [9, 20, 21] {
    h.save(
      "identity.json",
      &json!({"id":42,"role":"admin","repository":"fraktor-io/fraktor-rs","now":now,"authenticated":true}),
    );
    assert_eq!(h.invoke(&d, &["recovery"]), "reject");
  }
  h.save(
    "identity.json",
    &json!({"id":42,"role":"admin","repository":"fraktor-io/fraktor-rs","now":19,"authenticated":true}),
  );
  for (key, value) in [
    ("actor", json!(13)),
    ("role", json!("write")),
    ("id", json!(92)),
    ("digest", json!("b".repeat(64))),
    ("approved", json!(false)),
  ] {
    let mut bad = d.clone();
    bad["approval"][key] = value;
    assert_eq!(h.invoke(&bad, &["recovery"]), "reject")
  }
  d["requester"] = json!(42);
  h.save("draft.json", &d);
  assert_eq!(h.invoke(&d, &["recovery"]), "reject");
}

#[test]
fn mixed_lock_rejects_fixed_drift_stale_pin_and_external_change() {
  let mut h = History::new();
  let path = h.root.join("Cargo.lock");
  let clean = fs::read_to_string(&path).unwrap();
  for bad in [
    clean.replacen("1.0.0", "1.0.1", 1),
    clean.replace("core 1.0.1", "core 1.0.0"),
    clean.replace("example.invalid", "different.invalid"),
    clean.replacen("1.0.1", "1.0.0", 1),
  ] {
    git(&h.root, &["restore", "--source=HEAD", "--", "Cargo.toml"]);
    git(&h.root, &["checkout", "-q", "--detach", &h.bump]);
    fs::write(&path, bad).unwrap();
    git(&h.root, &["add", "Cargo.lock"]);
    git(&h.root, &[
      "-c",
      "user.name=Fixture",
      "-c",
      "user.email=fixture@example.invalid",
      "-c",
      "commit.gpgsign=false",
      "commit",
      "--amend",
      "-qm",
      "bad",
    ]);
    h.tip = git(&h.root, &["rev-parse", "HEAD"]);
    assert_eq!(h.run(&h.input()), "reject");
  }
}

#[test]
fn manifest_content_checked_even_with_matching_digest() {
  let h = History::new();
  for (key, bad) in [
    ("version", json!("1.0.2")),
    ("cargo_lock_sha256", json!("f".repeat(64))),
    ("layers", json!([["core", "core"]])),
    ("crates", json!({"core":"invalid"})),
  ] {
    let mut s = tagged(&h, true);
    let asset = &mut s["pages"][0]["items"][0]["assets"][0];
    let mut body: Value = serde_json::from_str(asset["body"].as_str().unwrap()).unwrap();
    body[key] = bad;
    let raw = body.to_string();
    asset["body"] = json!(raw);
    s["known"][0]["digest"] = json!(digest(&raw));
    h.save("history.json", &history(&[json!({"sha":h.bump,"tag":"v1.0.1","state":"reserved"}), s["known"][0].clone()]));
    assert_eq!(h.run(&s), "reject")
  }
}
#[test]
fn preflight_revokes_selection() {
  let h = History::new();
  let mut s = tagged(&h, false);
  s["finalRefs"] = json!(format!("{}\trefs/heads/main\n", h.tip));
  assert_eq!(h.invoke(&s, &["publish", &h.bump]), "reject");
  s = h.input();
  s["finalRefs"] = json!(format!("{}\trefs/heads/main\n", h.bump));
  assert_eq!(h.invoke(&s, &["tag"]), "reject");
  s = h.input();
  assert_eq!(h.invoke_with_anchor(&s, &["tag"], ""), "reject");
  s = tagged(&h, false);
  assert_eq!(h.invoke_with_anchor(&s, &["publish", &h.bump], ""), "reject");
}

fn saved() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/data")
}
fn archive_digest(file: &str) -> String {
  use sha2::{Digest, Sha256};
  format!("{:x}", Sha256::digest(fs::read(saved().join("evidence").join(file)).unwrap()))
}
#[test]
fn reserved_digest_cannot_complete() {
  let h = History::new();
  let mut s = tagged(&h, true);
  s["known"][0]["state"] = json!("reserved");
  h.save("history.json", &history(&[s["known"][0].clone()]));
  assert_eq!(h.run(&s), "reject");
}
fn fixture_commit(h: &History) -> String {
  git(&h.root, &["update-index", "--force-remove", "Cargo.toml", "Cargo.lock"]);
  git(&h.root, &["add", "Cargo.toml", "Cargo.lock", "crates", "tools", "examples"]);
  git(&h.root, &[
    "-c",
    "user.name=Fixture",
    "-c",
    "user.email=fixture@example.invalid",
    "-c",
    "commit.gpgsign=false",
    "commit",
    "-qm",
    "fixture",
  ]);
  git(&h.root, &["rev-parse", "HEAD"])
}
fn collision() -> History {
  let mut h = History::new();
  fs::remove_file(h.root.join("crates/private/Cargo.toml")).unwrap();
  for path in ["crates/core", "tools/client", "examples"] {
    let dst = h.root.join(path);
    fs::create_dir_all(dst.join("src")).unwrap();
    fs::copy(saved().join("fixture").join(path).join("Cargo.toml"), dst.join("Cargo.toml")).unwrap();
    fs::write(dst.join("src/lib.rs"), "").unwrap();
  }
  fs::copy(saved().join("before.toml"), h.root.join("Cargo.toml")).unwrap();
  fs::copy(saved().join("before.lock"), h.root.join("Cargo.lock")).unwrap();
  h.base = fixture_commit(&h);
  for file in ["Cargo.toml", "Cargo.lock"] {
    fs::copy(saved().join("fixture").join(file), h.root.join(file)).unwrap();
  }
  h.bump = fixture_commit(&h);
  h.tip = h.bump.clone();
  assert!(git(&h.root, &["show", &format!("{}:Cargo.toml", h.base)]).contains("1.0.4"));
  assert!(git(&h.root, &["show", &format!("{}:Cargo.toml", h.tip)]).contains("1.0.5"));
  h
}
#[test]
fn registry_collision_changes_display_not_identity() {
  let h = collision();
  assert_eq!(h.run(&h.input()), format!("tag {}", h.bump));
}

fn history(items: &[Value]) -> Value {
  let mut pages = vec![];
  for (i, r) in items.iter().enumerate() {
    pages.push(json!({"page":i+1,"next":(i+1<items.len()).then_some(i+2),"items":[r]}));
  }
  if pages.is_empty() {
    pages.push(json!({"page":1,"next":null,"items":[]}))
  }
  json!({"pages":pages,"total":items.len()})
}
#[test]
fn independent_history_and_crate() {
  let h = History::new();
  let s = tagged(&h, true);
  assert_eq!(h.run(&s), "none");
  let original: Value = serde_json::from_slice(&fs::read(h.root.join("history.json")).unwrap()).unwrap();
  let mut lost = original.clone();
  lost["pages"].as_array_mut().unwrap().pop();
  h.save("history.json", &lost);
  assert_eq!(h.run(&s), "reject");
  let mut forged = original.clone();
  forged["pages"][1]["items"][0]["digest"] = json!("b".repeat(64));
  h.save("history.json", &forged);
  assert_eq!(h.run(&s), "reject");
  h.save("history.json", &original);
  let file = h.root.join("core-1.0.1.crate");
  let mut bytes = fs::read(&file).unwrap();
  bytes[20] ^= 1;
  fs::write(&file, bytes).unwrap();
  assert_eq!(h.run(&s), "reject");
  fs::remove_file(&file).unwrap();
  assert_eq!(h.run(&s), "reject");
}
#[test]
fn query_after_lost_response() {
  let h = recovery_history();
  fs::copy(saved().join("evidence/core-1.0.1.crate"), h.root.join("core-1.0.1.crate")).unwrap();
  let sum = archive_digest("core-1.0.1.crate");
  h.save("intent.json", &json!({"name":"core","version":"1.0.1","digest":sum,"sha":h.bump,"index":1,"count":3}));
  let pending = json!({"name":"core","version":"1.0.1","status":404,"seq":1});
  let found = json!({"name":"core","version":"1.0.1","status":200,"seq":2,"sha":h.bump,"checksum":sum,"yanked":false});
  let run = |items: &[Value]| {
    h.save("registry.json", &history(items));
    h.invoke(&query(&h), &["recovery"])
  };
  assert_eq!(run(std::slice::from_ref(&pending)), "reconcile-only");
  assert_eq!(run(&[pending.clone(), found.clone()]), "confirmed-no-resend");
  for (key, value) in [
    ("sha", json!(h.tip)),
    ("checksum", json!("a".repeat(64))),
    ("yanked", json!(true)),
    ("seq", json!(1)),
    ("status", json!(500)),
  ] {
    let mut bad = found.clone();
    bad[key] = value;
    assert_eq!(run(&[pending.clone(), bad]), "reject");
  }
}

#[test]
fn independent_preflight_and_resolution() {
  let h = collision();
  let s = h.input();
  h.save("preflight.json", &json!({"refs":format!("{}\trefs/heads/main\n",h.base)}));
  assert_eq!(h.run(&s), "reject");
  for (file, sha) in [("before.json", &h.base), ("after.json", &h.bump)] {
    let graph: Value = serde_json::from_slice(&fs::read(saved().join(file)).unwrap()).unwrap();
    assert_eq!(h.invoke(&graph, &["graph", sha]), "ok");
    let mut changed = graph.clone();
    changed["resolve"]["nodes"]
      .as_array_mut()
      .unwrap()
      .iter_mut()
      .find(|node| node["dependencies"].as_array().unwrap().len() == 2)
      .unwrap()["dependencies"]
      .as_array_mut()
      .unwrap()
      .pop();
    assert_eq!(h.invoke(&changed, &["graph", sha]), "reject");
    let mut changed = graph;
    changed["workspace_members"].as_array_mut().unwrap().pop();
    assert_eq!(h.invoke(&changed, &["graph", sha]), "reject");
  }
}
#[derive(Default, Debug, Clone, Eq, PartialEq, Deserialize)]
struct RecoveryState {
  phase:  usize,
  result: String,
}
#[derive(Default)]
struct Recovery {
  state:               RecoveryState,
  repo:                Option<History>,
  mutant:              bool,
  ignore_substitution: bool,
  observed:            Rc<RefCell<Option<(String, RecoveryState, RecoveryState)>>>,
}
impl State<Recovery> for RecoveryState {
  fn from_driver(d: &Recovery) -> Result<Self> {
    Ok(d.state.clone())
  }
}
fn recovery_request(h: &History, phase: usize, mutant: bool) -> Value {
  let sum = archive_digest("core-1.0.1.crate");
  match phase {
    | 0 => json!({"stage":"package-failed","index":1,"count":3,"started":false,"receipt":true}),
    | 1 => json!({"stage":"response-lost","index":1,"count":3,"started":true,"receipt":true}),
    | 2..=4 => {
      fs::copy(saved().join("evidence/core-1.0.1.crate"), h.root.join("core-1.0.1.crate")).unwrap();
      h.save("intent.json", &json!({"sha":h.bump,"name":"core","version":"1.0.1","index":1,"count":3,"digest":sum}));
      let mut rows = vec![json!({"name":"core","version":"1.0.1","status":404,"seq":1})];
      if phase > 2 {
        rows.push(json!({"name":"core","version":"1.0.1","status":200,"seq":2,"sha":if phase==3&&!mutant{&h.tip}else{&h.bump},"checksum":sum,"yanked":false}));
      }
      h.save("registry.json", &history(&rows));
      query(h)
    },
    | 8 => {
      stage_artifact(h, "tail");
      query(h)
    },
    | _ => {
      let request = json!({"stage":"draft","author":"github-actions[bot]","draft":true,"id":91,"owner":42,"requester":13,"sha":h.bump,"tag":"v1.0.1","digest":sum,"approval":{"approved":true,"actor":42,"role":"admin","id":91,"sha":h.bump,"tag":"v1.0.1","digest":sum,"issued":10,"expires":20}});
      h.save("approval.json", &request["approval"]);
      h.save("draft.json", &request);
      h.save("identity.json",&json!({"authenticated":true,"repository":"fraktor-io/fraktor-rs","role":"admin","id":if phase==5{13}else{42},"now":if phase==7{20}else{19}}));
      request
    },
  }
}
impl Driver for Recovery {
  type State = RecoveryState;

  fn step(&mut self, step: &Step) -> Result {
    fn select_phase(step: &Step, p: &mut usize) -> Result {
      switch!(step {init=>*p=0,lost=>*p=1,absent=>*p=2,wrong=>*p=3,confirmed=>*p=4,impersonator=>*p=5,owner=>*p=6,expired=>*p=7,substituted=>*p=8})
    }
    let mut phase = 0;
    select_phase(step, &mut phase)?;
    let h = self.repo.get_or_insert_with(recovery_history);
    let request = recovery_request(h, phase, self.mutant);
    if phase == 8 && self.ignore_substitution {
      stage_artifact(h, "core")
    }
    let result = h.invoke(&request, &["recovery"]);
    if !self.mutant && !self.ignore_substitution {
      match phase {
        | 0 => assert_eq!(unsent(1, 3, true, false), Some(1)),
        | 1 => assert_eq!(unsent(1, 3, true, true), Some(2)),
        | 5 => assert!(!recoverable(true, true, false, true)),
        | 6 => assert!(recoverable(true, true, true, true)),
        | _ => {},
      }
    }
    let expected_result = match phase {
      | 0 => "unsent 1",
      | 1 => "reconcile 1 unsent 2",
      | 2 => "reconcile-only",
      | 4 => "confirmed-no-resend",
      | 6 => "reviewed-draft",
      | _ => "reject",
    };
    let expected_state = RecoveryState { phase, result: expected_result.into() };
    self.state = RecoveryState { phase, result };
    *self.observed.borrow_mut() = Some((step.action_taken.clone(), expected_state, self.state.clone()));
    Ok(())
  }
}
#[quint_run(spec = "../specs/recovery.qnt", max_samples = 1, max_steps = 8)]
fn recovery_trace() -> impl Driver {
  Recovery::default()
}
#[test]
fn recovery_origin_substitution_detected() {
  let driver = Recovery { mutant: true, ..Recovery::default() };
  let observed = Rc::clone(&driver.observed);
  reject_quint_mutant(
    driver,
    observed,
    "../specs/recovery.qnt",
    8,
    "recovery_origin_substitution_detected",
    ("wrong", &RecoveryState { phase: 3, result: "reject".into() }, &RecoveryState {
      phase:  3,
      result: "confirmed-no-resend".into(),
    }),
  );
}

#[test]
fn collision_completion_uses_saved_archive_and_all_members() {
  let h = collision();
  let mut input = h.input();
  let bytes = "cfg-if-1.0.5.crate";
  fs::copy(saved().join("evidence").join(bytes), h.root.join(bytes)).unwrap();
  let lock = git(&h.root, &["show", &format!("{}:Cargo.lock", h.bump)]) + "\n";
  let body=json!({"version":"1.0.5","cargo_lock_sha256":digest(&lock),"layers":[["cfg-if"]],"crates":{"cfg-if":archive_digest(bytes)}}).to_string();
  let reserved = json!({"sha":h.bump,"tag":"v1.0.5","state":"reserved"});
  let complete = json!({"sha":h.bump,"tag":"v1.0.5","state":"completed","digest":digest(&body)});
  h.save("history.json", &history(&[reserved, complete.clone()]));
  input["known"] = json!([complete]);
  input["refs"] = json!(format!("{}\trefs/heads/main\n{}\trefs/tags/v1.0.5\n", h.tip, h.bump));
  input["finalRefs"] = input["refs"].clone();
  h.save("preflight.json", &input);
  let bot = json!({"login":"github-actions[bot]"});
  input["pages"][0]["items"] = json!([{"tag_name":"v1.0.5","draft":false,"prerelease":false,"author":bot,"assets":[{"name":"release-manifest.json","body":body,"label":h.bump,"uploader":bot,"state":"uploaded"}]}]);
  input["total"] = json!(1);
  assert_eq!(h.run(&input), "none");
  fs::copy(saved().join("evidence/core-1.0.1.crate"), h.root.join(bytes)).unwrap();
  assert_eq!(h.run(&input), "reject");
}

fn recovery_history() -> History {
  let mut h = History::new();
  fs::write(h.root.join("Cargo.toml"),"[workspace]\nmembers=[\"crates/support\",\"crates/core\",\"crates/tail\",\"crates/private\"]\n[workspace.package]\nversion = \"1.0.1\"\n").unwrap();
  let mut lock = fs::read_to_string(h.root.join("Cargo.lock")).unwrap();
  for name in ["support", "tail"] {
    let dir = h.root.join("crates").join(name);
    fs::create_dir_all(dir.join("src")).unwrap();
    fs::write(dir.join("src/lib.rs"), "").unwrap();
    fs::write(dir.join("Cargo.toml"), format!("[package]\nname = \"{name}\"\nversion.workspace = true\n")).unwrap();
    lock.push_str(&format!("[[package]]\nname = \"{name}\"\nversion = \"1.0.1\"\n"));
  }
  fs::write(h.root.join("Cargo.lock"), &lock).unwrap();
  git(&h.root, &["add", "Cargo.toml", "Cargo.lock", "crates"]);
  git(&h.root, &[
    "-c",
    "user.name=Fixture",
    "-c",
    "user.email=fixture@example.invalid",
    "-c",
    "commit.gpgsign=false",
    "commit",
    "-qm",
    "release",
  ]);
  h.bump = git(&h.root, &["rev-parse", "HEAD"]);
  let mut crates = json!({});
  for name in ["support", "core", "tail"] {
    let file = format!("{name}-1.0.1.crate");
    fs::copy(saved().join("evidence").join(&file), h.root.join(&file)).unwrap();
    crates[name] = json!(archive_digest(&file));
  }
  h.save("release-manifest.json",&json!({"version":"1.0.1","cargo_lock_sha256":digest(&lock),"layers":[["support"],["core","tail"]],"crates":crates}));
  h
}
fn query(h: &History) -> Value {
  let raw = fs::read_to_string(h.root.join("release-manifest.json")).unwrap();
  json!({"stage":"query","sha":h.bump,"index":1,"manifestDigest":digest(&raw)})
}
fn stage_artifact(h: &History, name: &str) {
  let sum = archive_digest(&format!("{name}-1.0.1.crate"));
  h.save("intent.json", &json!({"sha":h.bump,"name":name,"version":"1.0.1","index":1,"count":3,"digest":sum}));
  let hit = json!({"name":name,"version":"1.0.1","status":200,"seq":1,"sha":h.bump,"checksum":sum,"yanked":false});
  h.save("registry.json", &history(&[hit]));
}
#[test]
fn same_sha_other_artifact_is_rejected() {
  let h = recovery_history();
  let input = query(&h);
  stage_artifact(&h, "core");
  assert_eq!(h.invoke(&input, &["recovery"]), "confirmed-no-resend");
  stage_artifact(&h, "tail");
  assert_eq!(h.invoke(&input, &["recovery"]), "reject");
}
#[test]
fn same_sha_wrong_count_is_rejected() {
  let h = recovery_history();
  stage_artifact(&h, "core");
  let mut i: Value = serde_json::from_slice(&fs::read(h.root.join("intent.json")).unwrap()).unwrap();
  i["count"] = json!(4);
  h.save("intent.json", &i);
  assert_eq!(h.invoke(&query(&h), &["recovery"]), "reject");
}

#[test]
fn replay_ignoring_substitution_diverges() {
  let driver = Recovery { ignore_substitution: true, ..Recovery::default() };
  let observed = Rc::clone(&driver.observed);
  reject_quint_mutant(
    driver,
    observed,
    "../specs/recovery.qnt",
    8,
    "replay_ignoring_substitution_diverges",
    ("substituted", &RecoveryState { phase: 8, result: "reject".into() }, &RecoveryState {
      phase:  8,
      result: "confirmed-no-resend".into(),
    }),
  );
}
#[test]
fn query_requires_each_bound_field_and_archive() {
  let h = recovery_history();
  stage_artifact(&h, "core");
  let input = query(&h);
  let intent: Value = serde_json::from_slice(&fs::read(h.root.join("intent.json")).unwrap()).unwrap();
  for (key, value) in [
    ("version", json!("1.0.2")),
    ("digest", json!("c".repeat(64))),
    ("name", json!("tail")),
    ("index", json!(2)),
    ("index", json!(3)),
    ("sha", json!(h.tip)),
  ] {
    let mut altered = intent.clone();
    altered[key] = value.clone();
    h.save("intent.json", &altered);
    assert_eq!(h.invoke(&input, &["recovery"]), "reject");
    if key == "index" {
      let mut shifted = input.clone();
      shifted[key] = value;
      assert_eq!(h.invoke(&shifted, &["recovery"]), "reject");
    }
  }
  stage_artifact(&h, "core");
  fs::copy(h.root.join("tail-1.0.1.crate"), h.root.join("core-1.0.1.crate")).unwrap();
  assert_eq!(h.invoke(&input, &["recovery"]), "reject");
}
#[test]
fn query_manifest_is_pinned_before_intent_and_registry() {
  let h = recovery_history();
  let request = query(&h);
  stage_artifact(&h, "tail");
  let file = h.root.join("release-manifest.json");
  let mut plan: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
  plan["layers"] = json!([["support"], ["tail", "core"]]);
  h.save("release-manifest.json", &plan);
  assert_eq!(h.invoke(&request, &["recovery"]), "reject");
  fs::remove_file(file).unwrap();
  assert_eq!(h.invoke(&request, &["recovery"]), "reject");
}

fn inventory_for(declaration: &str, source: &str) -> String {
  let h = collision();
  let dir = h.root.join("crates/core");
  fs::rename(dir.join("src/lib.rs"), dir.join(source)).unwrap();
  fs::write(dir.join("Cargo.toml"), format!("[package]\nname=\"cfg-if\"\nversion.workspace=true\n{declaration}\n"))
    .unwrap();
  let sha = fixture_commit(&h);
  let mut graph: Value = serde_json::from_slice(&fs::read(saved().join("after.json")).unwrap()).unwrap();
  graph["packages"].as_array_mut().unwrap().retain(|p| p["source"].is_null());
  h.invoke(&graph, &["inventory", &sha])
}

#[test]
fn regression_publish_declarations() {
  for decl in ["", "publish=true", "publish=[\"crates-io\"]"] {
    assert!(inventory_for(decl, "src/lib.rs").ends_with("public=1"), "{decl}");
  }
  for decl in ["publish=false", "publish=[]", "publish=[\"internal\"]"] {
    assert!(inventory_for(decl, "src/lib.rs").ends_with("public=0"), "{decl}");
  }
  for decl in ["publish=1", "publish=[\"crates-io\",1]"] {
    assert_eq!(inventory_for(decl, "src/lib.rs"), "reject");
  }
}

#[test]
fn regression_library_discovery() {
  assert!(inventory_for("", "src/main.rs").ends_with("public=0"));
  assert!(inventory_for("autolib=false", "src/lib.rs").ends_with("public=0"));
  assert!(inventory_for("autolib=false\n[lib]\npath=\"src/custom.rs\"", "src/custom.rs").ends_with("public=1"));
}

#[test]
fn regression_windows_metadata() {
  let h = collision();
  let mut graph: Value = serde_json::from_slice(&fs::read(saved().join("after.json")).unwrap()).unwrap();
  graph["workspace_root"] = json!(r"C:\ws");
  for pkg in graph["packages"].as_array_mut().unwrap().iter_mut().filter(|p| p["source"].is_null()) {
    let path = pkg["manifest_path"].as_str().unwrap().strip_prefix("/workspace/").unwrap();
    pkg["manifest_path"] = json!(format!(r"C:\ws\{}", path.replace('/', r"\")));
  }
  assert_eq!(h.invoke(&graph, &["graph", &h.bump]), "ok");
  let mut m = json!({"workspace_root":r"C:\ws","workspace_members":["a","b"],"packages":[
    {"id":"a","name":"top","targets":[{"kind":["lib"]}],"manifest_path":r"C:\ws\crates\a\Cargo.toml","publish":null,"dependencies":[{"name":"log","source":null,"path":"C:/ws/crates/b"}]},
    {"id":"b","name":"log","targets":[{"kind":["lib"]}],"manifest_path":r"C:\ws\crates\b\Cargo.toml","publish":null,"dependencies":[]}]});
  assert_eq!(h.invoke(&m, &["dependencies"]), "ok");
  for bad in [r"C:\ws\crates\..\a\Cargo.toml", r"C:\ws-other\crates\a\Cargo.toml", r"C:\ws\crates\a\other.toml"] {
    m["packages"][0]["manifest_path"] = json!(bad);
    assert_eq!(h.invoke(&m, &["dependencies"]), "reject");
  }
}
