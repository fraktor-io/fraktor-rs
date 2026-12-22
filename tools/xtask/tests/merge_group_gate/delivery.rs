// SPDX-License-Identifier: Apache-2.0
//! Drives the real heavy-dispatch handoff and `xtask quint-net watch`, one delivery phase per step.
use std::{
  collections::BTreeMap,
  fs,
  process::{Command, Output},
};

use gha_expr_domain::{eval_bool, Value as Expr};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tempfile::TempDir;

use super::{cli, install_gh, run_metadata, workflow, URL};

pub(crate) const GH_ECHO: &str = "#!/bin/sh\nprintf '%s\\n' \"$*\"\n";
pub(crate) const GH_FAILS: &str = "#!/bin/sh\nexit 1\n";
const GH_CAT: &str = "#!/bin/sh\nexec /bin/cat \"$@\"\n";
const HANDOFF: &str = "workflow run quint-net.yml --ref main -f run_url=";
const BOT: &str = "github-actions[bot]";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
pub(crate) struct DeliveryView {
  phase:    String,
  launches: i64,
  url:      String,
  first:    String,
  latest:   String,
  receipts: i64,
  actor:    String,
  trigger:  String,
}

pub(crate) struct Delivery {
  dir:      TempDir,
  dispatch: Value,
  guard:    String,
  fault:    &'static str,
  pub view: DeliveryView,
}

fn run_id(url: &str) -> String {
  let out = cli().args(["quint-net", "identify", url]).env("GITHUB_REPOSITORY", "o/r").output().unwrap();
  String::from_utf8(out.stdout).unwrap().trim().trim_start_matches("id=").to_owned()
}

impl Delivery {
  pub(crate) fn new(fault: &'static str) -> Self {
    let mut dispatch = workflow("heavy-dispatch.yml");
    match fault {
      | "drop_notify" => drop(dispatch["jobs"].as_object_mut().unwrap().remove("notify-quint")),
      | "relaunch" => {
        let run = &mut dispatch["jobs"]["notify-quint"]["steps"][0]["run"];
        *run = json!(format!("{}\ngh workflow run ci.yml --ref main -f hourly=true", run.as_str().unwrap()));
      },
      | _ => {},
    }
    let guard = workflow("quint-net.yml")["jobs"]["watch"]["if"].as_str().unwrap().to_owned();
    let guard = match fault {
      | "retry_actor" => guard.replace("github.actor", "github.triggering_actor"),
      | "open_dispatch" => guard.replace("github.actor == 'github-actions[bot]'", "true"),
      | _ => guard,
    };
    let text = str::to_owned;
    let view = DeliveryView {
      phase: text("idle"),
      first: text("pending"),
      latest: text("pending"),
      actor: text("bot"),
      trigger: text("bot"),
      ..DeliveryView::default()
    };
    Self { dir: tempfile::tempdir().unwrap(), dispatch, guard, fault, view }
  }

  /// Runs the part of the handoff that the delivery phase after `index` earlier steps stands for.
  pub(crate) fn advance(&mut self, index: usize) {
    match index {
      | 0 => {
        self.view.phase = "launch".to_owned();
        self.view.launches += 1;
        self.view.url = run_id(URL);
      },
      | 1 => self.hand_off(false),
      | 2 => self.hand_off(true),
      | 3 => self.watch_without_github(),
      | 4 => self.retry_by_a_human(),
      | 5 => self.start_later_attempt(),
      | 6 => self.watch_first_attempt(),
      | _ => {},
    }
  }

  fn hand_off(&mut self, retry: bool) {
    install_gh(self.dir.path(), if retry { GH_ECHO } else { GH_FAILS });
    for kind in ["quint", "ci"] {
      let Some(script) = self.notification(kind) else {
        self.view.phase = format!("notify-{kind} is not wired");
        return;
      };
      let url = if retry && self.fault == "replace" { "https://github.com/o/r/actions/runs/18" } else { URL };
      let mut command = Command::new("/bin/bash");
      command.env_clear().env("PATH", self.dir.path()).env("RUN_URL", url).args(["-ec", &script]);
      let out = command.output().unwrap();
      assert_eq!(out.status.success(), retry, "notify-{kind}: {}", String::from_utf8_lossy(&out.stderr));
      for call in String::from_utf8(out.stdout).unwrap().lines() {
        match call.strip_prefix(HANDOFF) {
          | Some(handed) => self.view.url = run_id(handed),
          | None => self.view.launches += 1,
        }
      }
    }
    self.view.phase = if retry { "retry" } else { "handoffFailed" }.to_owned();
  }

  /// The one script of the `notify` job, which must receive the URL that the dispatch job printed.
  fn notification(&self, kind: &str) -> Option<String> {
    let jobs = &self.dispatch["jobs"];
    let notify = jobs.get(format!("notify-{kind}"))?;
    let [step] = notify["steps"].as_array()?.as_slice() else {
      return None;
    };
    let wired = notify["needs"] == "dispatch"
      && step["env"]["RUN_URL"] == format!("${{{{ needs.dispatch.outputs.{kind} }}}}")
      && jobs["dispatch"]["outputs"][kind] == format!("${{{{ steps.{kind}.outputs.{kind} }}}}");
    wired.then(|| step["run"].as_str().unwrap().to_owned())
  }

  fn watch(&self, gh: &str) -> Output {
    install_gh(self.dir.path(), gh);
    let mut command = cli();
    command.current_dir(self.dir.path()).env("PATH", self.dir.path()).env("GITHUB_REPOSITORY", "o/r");
    command.args(["quint-net", "watch", URL]).output().unwrap()
  }

  fn watch_without_github(&mut self) {
    let out = self.watch(GH_FAILS);
    let error = String::from_utf8_lossy(&out.stderr);
    if out.status.code() == Some(1) && error.contains("cannot read repos/o/r/actions/runs/17/attempts/1") {
      self.view.phase = "watchFailed".to_owned();
    }
  }

  fn watch_allowed(&self, actor: &str, triggering_actor: &str) -> bool {
    let github = [
      ("event_name", "workflow_dispatch"),
      ("ref", "refs/heads/main"),
      ("actor", actor),
      ("triggering_actor", triggering_actor),
    ];
    let github = github.map(|(key, value)| (key.to_owned(), Expr::Str(value.to_owned())));
    eval_bool(&self.guard, &BTreeMap::from([("github".to_owned(), Expr::Object(BTreeMap::from(github)))])).unwrap()
  }

  fn retry_by_a_human(&mut self) {
    if self.watch_allowed(BOT, "human") {
      self.view.phase = "humanRetry".to_owned();
      self.view.trigger = "human".to_owned();
    }
    if self.watch_allowed("human", "human") {
      self.view.actor = "human".to_owned();
    }
  }

  fn start_later_attempt(&mut self) {
    let first = run_metadata("workflow_dispatch", true, "ci", "failure");
    let mut latest = first.clone();
    latest["run_attempt"] = json!(2);
    latest["status"] = json!("queued");
    latest["conclusion"] = Value::Null;
    let run = self.dir.path().join("repos/o/r/actions/runs/17/attempts");
    fs::create_dir_all(&run).unwrap();
    fs::write(self.dir.path().join("api"), "").unwrap();
    fs::write(run.join("1"), if self.fault == "latest" { latest } else { first }.to_string()).unwrap();
    self.view.phase = "poll".to_owned();
    self.view.first = "failure".to_owned();
    self.view.latest = "queued".to_owned();
  }

  fn watch_first_attempt(&mut self) {
    let out = self.watch(GH_CAT);
    if out.stdout == format!("id=17\nreport=true\nsha={}\n", "a".repeat(40)).as_bytes() {
      self.view.phase = "reported".to_owned();
      self.view.receipts += 1;
    }
  }
}
