// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A stage in a child process of this binary.
//!
//! A test kit that lets two panics meet ends its process. So the replay keeps the test kits in a
//! process of their own. When it ends, the walk differs from the model in `othersRun`, and the replay
//! goes on with the next walk.

use std::{
  env,
  io::{self, BufRead, BufReader, Write},
  panic::{self, AssertUnwindSafe},
  process::{Child, ChildStdin, ChildStdout, Command as Process, Stdio},
  sync::mpsc::{self, Receiver, RecvTimeoutError},
  thread,
  time::Duration,
};

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use quint_connect::Result;
use serde::{Deserialize, Serialize};

use super::{
  stage::{Command, Stage},
  support::text_of,
};

const IN_CHILD: &str = "FRAKTOR_TEST_KIT_QUEUE_DROP_STAGE";
/// Begins the lines of the child that are answers. The kits print, too.
const ANSWER: &str = "STAGE ";
/// No command takes so long.
const PATIENCE: Duration = Duration::from_secs(60);
/// How a test binary ends when one of its tests has failed.
const TEST_FAILED: i32 = 101;

/// What the test has seen so far. The fields have the names of the model.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Seen {
  pub(super) handed: usize,
  pub(super) dropped: usize,
  pub(super) shown: usize,
  pub(super) others_run: bool,
}

/// Whether this process is a child that shall serve as the stage.
pub(super) fn is_child() -> bool {
  env::var_os(IN_CHILD).is_some()
}

/// What the child answers.
#[derive(Deserialize, Serialize)]
struct Answer {
  seen: Seen,
  /// The panic that the command has let out. No command of a walk should.
  panic: Option<String>,
}

/// Performs the commands from the standard input and answers each one, until the input ends.
///
/// The calls that should fail are caught on the stage. A panic that gets out of a command fails a test
/// that should go on, so it counts as one more failure that the test shows.
pub(super) fn serve(others_run: impl Fn() -> bool) {
  let mut stage = Stage::default();
  for line in io::stdin().lines() {
    let command: Command = serde_json::from_str(&line.expect("the parent writes lines")).expect("a command");
    let panic = panic::catch_unwind(AssertUnwindSafe(|| stage.perform(command))).err().map(text_of);
    stage.shown += usize::from(panic.is_some());
    let seen = Seen { handed: stage.handed, dropped: stage.dropped(), shown: stage.shown, others_run: others_run() };
    let answer = serde_json::to_string(&Answer { seen, panic }).expect("an answer is plain data");
    writeln!(io::stdout().lock(), "\n{ANSWER}{answer}").expect("the parent reads the answers");
  }
}

struct Running {
  child: Child,
  commands: ChildStdin,
  answers: Receiver<String>,
}

impl Running {
  /// Starts this binary again, with nothing but the test `host`, which calls [`serve`].
  fn start(host: &str) -> io::Result<Self> {
    let mut child = Process::new(env::current_exe()?)
      .args(["--exact", host, "--nocapture"])
      .env(IN_CHILD, "1")
      .stdin(Stdio::piped())
      .stdout(Stdio::piped())
      .stderr(Stdio::null())
      .spawn()?;
    let commands = child.stdin.take().expect("the input is a pipe");
    let output = child.stdout.take().expect("the output is a pipe");
    Ok(Self { child, commands, answers: answers_in(output) })
  }

  /// The answer to `command`, or none when the process has ended.
  fn ask(&mut self, command: Command) -> Result<Option<Seen>> {
    let line = serde_json::to_string(&command)?;
    // A process that has ended takes no command, and gives no answer either.
    let is_sent = writeln!(self.commands, "{line}").and_then(|()| self.commands.flush()).is_ok();
    match self.answers.recv_timeout(TestTimeFactor::from_env().dilated(PATIENCE)) {
      | Ok(answer) => {
        let Answer { seen, panic } = serde_json::from_str(&answer)?;
        if let Some(text) = panic {
          writeln!(io::stderr(), "{command:?} lets a panic out: {text}")?;
        }
        Ok(Some(seen))
      },
      | Err(RecvTimeoutError::Timeout) => {
        Err(io::Error::other(format!("no answer to {command:?}, which was sent: {is_sent}")).into())
      },
      | Err(RecvTimeoutError::Disconnected) => {
        let status = self.child.wait()?;
        if status.success() || status.code() == Some(TEST_FAILED) {
          return Err(io::Error::other(format!("the stage came to its end by itself at {command:?}: {status}")).into());
        }
        writeln!(io::stderr(), "{command:?} ends the process: {status}")?;
        Ok(None)
      },
    }
  }
}

impl Drop for Running {
  /// Leaves no process behind. One that has ended already is only collected.
  fn drop(&mut self) {
    drop(self.child.kill());
    drop(self.child.wait());
  }
}

/// The answers of a child, until it ends.
fn answers_in(output: ChildStdout) -> Receiver<String> {
  let (sender, answers) = mpsc::channel();
  thread::spawn(move || {
    let lines = BufReader::new(output).lines().map_while(io::Result::ok);
    for answer in lines.filter_map(|line| line.strip_prefix(ANSWER).map(str::to_owned)) {
      if sender.send(answer).is_err() {
        return;
      }
    }
  });
  answers
}

/// The stage of a replay. A process that has ended is replaced when the next walk begins.
pub(super) struct StageProcess {
  host: &'static str,
  running: Option<Running>,
  pub(super) seen: Seen,
}

impl StageProcess {
  pub(super) fn new(host: &'static str) -> Self {
    Self { host, running: None, seen: Seen::default() }
  }

  pub(super) fn perform(&mut self, command: Command) -> Result {
    if matches!(command, Command::Clear) && self.running.is_none() {
      self.running = Some(Running::start(self.host)?);
    }
    let Some(running) = self.running.as_mut() else {
      return Ok(());
    };
    match running.ask(command)? {
      | Some(seen) => self.seen = seen,
      | None => {
        self.running = None;
        self.seen.others_run = false;
      },
    }
    Ok(())
  }
}
