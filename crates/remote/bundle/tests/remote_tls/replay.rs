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

//! Replay of `crates/remote/adaptor-std/specs/interface/remote_tls_session_contract.qnt` on both adaptors (#2802).

use std::sync::{Arc, Mutex};

use fraktor_remote::{StdRemoteBundle, TokioRemoteBundle};
use fraktor_remote_adaptor_std::tls::SslSettings;
use fraktor_remote_port::tls::{TlsError, TlsSession};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde::Deserialize;
use serde_json::{json, Value};

use super::{
  certificates::Certificates,
  quint_replay::{drive, drive_broken, is_cache_mode, replay_cached, Picks, Replayed},
  session::{
    frame, tls_settings, Abandoned, Attempt, Connector, Engines, FailedSession, PendingHandshake, Refusal, Session,
    Stack,
  },
};

/// A value of a sum type without fields.
#[derive(Deserialize)]
struct Variant {
  tag: String,
}

impl Variant {
  fn pick(picks: &Picks<'_>, name: &str) -> String {
    picks.get::<Self>(name).tag
  }
}

/// What the transport asked the engine provider.
#[derive(Default)]
struct Asked {
  client: bool,
  server: bool,
}

/// Both adaptors, configured by the bundle for `tls-tcp`.
pub(crate) fn stacks() -> [Stack; 2] {
  let settings = tls_settings();
  [
    Stack::Std(StdRemoteBundle::bind_config("127.0.0.1", 0, &settings).expect("bind config")),
    Stack::Tokio(TokioRemoteBundle::bind_config("127.0.0.1", 0, &settings).expect("bind config")),
  ]
}

struct Harness {
  certificates: Certificates,
  connector: Connector,
  asked: Arc<Mutex<Asked>>,
  outcome: &'static str,
  session: Option<Session>,
  /// The session that failed, until its receiver has read again.
  failed: Option<FailedSession>,
  delivered: usize,
  connections: usize,
  waiting: Option<PendingHandshake>,
  /// How the last pending handshake ended.
  abandoned: &'static str,
}

impl Harness {
  fn new(stack: Stack) -> Self {
    Self {
      certificates: Certificates::new(),
      connector: Connector::new(stack),
      asked: Arc::default(),
      outcome: "Idle",
      session: None,
      failed: None,
      delivered: 0,
      connections: 0,
      waiting: None,
      abandoned: "NoHandshake",
    }
  }

  fn verifier(
    &self,
    verdict: &str,
    mark: impl Fn(&mut Asked) + Send + Sync + 'static,
  ) -> impl Fn(&str, &TlsSession) -> Result<(), TlsError> + Send + Sync + 'static {
    let (asked, accepts) = (Arc::clone(&self.asked), verdict == "Accepts");
    move |_, _| {
      mark(&mut asked.lock().expect("asked"));
      if accepts {
        Ok(())
      } else {
        Err(TlsError::SessionRefused("verdict of the walk".to_owned()))
      }
    }
  }

  /// Connects two nodes with the same settings, whose engines come from [`RustlsEngineProvider::from_settings`].
  ///
  /// [`RustlsEngineProvider::from_settings`]: fraktor_remote_adaptor_std::tls::RustlsEngineProvider::from_settings
  fn connect(&mut self, settings: &SslSettings, certificates: [&str; 2], verdicts: [&str; 2]) {
    let ([server, client], [client_verdict, server_verdict]) = (certificates, verdicts);
    let certificates = &self.certificates;
    let server = match server {
      | "TrustedServer" => &certificates.server,
      | "UntrustedServer" => &certificates.stranger,
      | "WrongName" => &certificates.other_name,
      | other => panic!("unknown server certificate `{other}`"),
    };
    let client = match client {
      | "TrustedClient" => certificates.engines(settings, &certificates.client),
      | "UntrustedClient" => certificates.engines(settings, &certificates.stranger),
      | "NoCertificate" => certificates.anonymous_engines(settings),
      | other => panic!("unknown client certificate `{other}`"),
    };
    *self.asked.lock().expect("asked") = Asked::default();
    let server = certificates
      .engines(settings, server)
      .with_server_verifier(self.verifier(server_verdict, |asked| asked.server = true));
    let client: Engines =
      Arc::new(client.with_client_verifier(self.verifier(client_verdict, |asked| asked.client = true)));
    let Attempt { client, server, session } = self.connector.connect(Arc::new(server), &client);
    self.outcome = match (&client, &server) {
      | (Ok(()), Ok(())) => "Open",
      | (Err(Refusal::Tls(TlsError::Failed(_))), Err(_)) => "ClientRefusedCertificate",
      | (Err(Refusal::Tls(TlsError::SessionRefused(_))), Err(_)) => "ClientRefusedSession",
      | (Ok(()), Err(Refusal::Tls(TlsError::Failed(_)))) => "ServerRefusedCertificate",
      | (Ok(()), Err(Refusal::Tls(TlsError::SessionRefused(_)))) => "ServerRefusedSession",
      | other => panic!("no outcome of the spec: {other:?}"),
    };
    (self.session, self.failed) = (session, None);
    self.delivered = 0;
    self.connections += 1;
  }

  /// A peer that stops in the middle of its first message, on the listener of `connect`.
  fn accept(&mut self) {
    let certificates = &self.certificates;
    let engines = certificates.engines(&SslSettings::default(), &certificates.server);
    self.waiting = Some(self.connector.accept(Arc::new(engines)));
  }

  fn abandon(&mut self, end: impl FnOnce(PendingHandshake) -> Abandoned) {
    let Abandoned { server, is_closed } = end(self.waiting.take().expect("a pending handshake"));
    self.abandoned = match (&server, is_closed) {
      | (Err(Refusal::Tls(TlsError::HandshakeInterrupted)), true) => "Interrupted",
      | (Err(Refusal::Socket), true) => "Cancelled",
      // The handshake is over, but its peer still waits.
      | (Err(_), false) => "Waiting",
      | _ => panic!("no end of a pending handshake: {server:?}"),
    };
  }

  /// What the peer of the pending handshake sees.
  fn pending(&self) -> &'static str {
    match &self.waiting {
      | None => self.abandoned,
      | Some(waiting) if waiting.is_waiting() => "Waiting",
      | Some(_) => "Closed",
    }
  }

  fn deliver(&mut self) {
    let session = self.session.as_mut().expect("an open session");
    let body = format!("frame {}", self.delivered).into_bytes();
    if self.delivered == 0 {
      session.write(b"PEKK\x02");
    }
    session.write(&frame(&body));
    assert_eq!(session.next_frame(), (2, body));
    self.delivered += 1;
  }

  /// The receiver stops waiting while the alert for a bad record is held up.
  fn fail_during_alert(&mut self) {
    self.failed = Some(self.session.take().expect("an open session").fail_during_alert());
    self.outcome = "FailedUnread";
  }

  fn read_again(&mut self) {
    match self.failed.take().expect("a failed session").read_again() {
      | Some(Err(Refusal::Tls(TlsError::Failed(_)))) => self.outcome = "Failed",
      // The read waits for the peer.
      | None => {},
      | other => panic!("no end of a failed session: {other:?}"),
    }
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => {
        // A walk may end with an open session.
        drop(self.session.take());
        (self.outcome, self.delivered, self.connections) = ("Idle", 0, 0);
        self.failed = None;
        (self.waiting, self.abandoned) = (None, "NoHandshake");
        *self.asked.lock().expect("asked") = Asked::default();
      },
      | "accept" => self.accept(),
      | "interrupt" => self.abandon(PendingHandshake::interrupt),
      | "cancel" | "mutantLeakHandshake" => self.abandon(PendingHandshake::cancel),
      | "reconnect" | "mutantBlockListener" | "mutantSkipVerification" => {
        self.connect(&SslSettings::default(), ["TrustedServer", "TrustedClient"], ["Accepts", "Accepts"]);
      },
      | "deliver" => self.deliver(),
      | "end" | "mutantLoseFrames" => {
        // The frames that the receiver got, counted when it saw the end.
        self.delivered = self.session.take().expect("an open session").close().expect("a clean end");
        self.outcome = "Ended";
      },
      | "failDuringAlert" => self.fail_during_alert(),
      | "readAgain" | "mutantForgetFailure" => self.read_again(),
      // The mutants change the state after a handshake that is the one of `connect`.
      | "connect"
      | "mutantTrustAnyServer"
      | "mutantTrustWithoutHostname"
      | "mutantIgnoreHostname"
      | "mutantAlwaysCheckHostname"
      | "mutantAlwaysAskClient"
      | "mutantTakeAnonymousClient"
      | "mutantIgnoreVerdict"
      | "mutantAskTooEarly"
      | "mutantDeliverRefused" => {
        let pick = |name| Variant::pick(picks, name);
        let settings = SslSettings {
          hostname_verification: picks.get("hostnameVerification"),
          require_mutual_authentication: picks.get("mutualAuthentication"),
          ..SslSettings::default()
        };
        self.connect(&settings, [&pick("server"), &pick("client")], [&pick("clientVerdict"), &pick("serverVerdict")]);
      },
      | other => panic!("the driver does not know the action `{other}`"),
    }
  }

  fn observe(&self) -> Value {
    let asked = self.asked.lock().expect("asked");
    json!({ "state": {
      "outcome": { "tag": self.outcome, "value": null },
      "clientAsked": asked.client,
      "serverAsked": asked.server,
      "delivered": self.delivered,
      "connections": self.connections,
      "pending": { "tag": self.pending(), "value": null },
    } })
  }
}

/// The walks of one replay.
const WALKS: usize = 60;

fn config(step: &str) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_tls_session {step}"),
    gen_config: RunConfig {
      spec: "../adaptor-std/specs/interface/remote_tls_session_contract.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(WALKS),
      max_steps: Some(12),
      seed: "0x2802".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_tls_session_matches_quint_spec() {
  let expected =
    ["accept", "cancel", "connect", "deliver", "end", "failDuringAlert", "init", "interrupt", "readAgain", "reconnect"]
      .map(str::to_owned)
      .into();
  for stack in stacks() {
    let (driver, log) = drive("step", Harness::new(stack));
    let outcome = if is_cache_mode() {
      replay_cached(driver, "remote_tls_session_contract/step")
    } else {
      run_test(driver, config("step"))
    };
    let actions = log.assert_followed(outcome);
    assert_eq!(actions, expected);
  }
}

/// Each row breaks one rule. Every walk of it that parts from the code must do so at the action that breaks the
/// rule, and only on what the rule governs. A walk whose handshakes the rule does not concern does not part.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_tls_session_rejects_each_mutant() {
  let session = &["state.outcome", "state.clientAsked", "state.serverAsked"];
  for (step, action, governed) in [
    ("mutantStepTrustAnyServer", "mutantTrustAnyServer", session.as_slice()),
    ("mutantStepTrustWithoutHostname", "mutantTrustWithoutHostname", session),
    ("mutantStepIgnoreHostname", "mutantIgnoreHostname", session),
    ("mutantStepAlwaysCheckHostname", "mutantAlwaysCheckHostname", session),
    ("mutantStepAlwaysAskClient", "mutantAlwaysAskClient", &["state.outcome", "state.serverAsked"]),
    ("mutantStepTakeAnonymousClient", "mutantTakeAnonymousClient", &["state.outcome", "state.serverAsked"]),
    ("mutantStepIgnoreVerdict", "mutantIgnoreVerdict", &["state.outcome", "state.serverAsked"]),
    ("mutantStepAskTooEarly", "mutantAskTooEarly", &["state.clientAsked", "state.serverAsked"]),
    ("mutantStepDeliverRefused", "mutantDeliverRefused", &["state.delivered"]),
    ("mutantStepSkipVerification", "mutantSkipVerification", &["state.clientAsked", "state.serverAsked"]),
    ("mutantStepLoseFrames", "mutantLoseFrames", &["state.delivered"]),
    (
      "mutantStepBlockListener",
      "mutantBlockListener",
      &["state.outcome", "state.clientAsked", "state.serverAsked", "state.connections"],
    ),
    ("mutantStepLeakHandshake", "mutantLeakHandshake", &["state.pending"]),
    ("mutantStepForgetFailure", "mutantForgetFailure", &["state.outcome"]),
  ] {
    for stack in stacks() {
      let (driver, log) = drive_broken(step, Harness::new(stack));
      let entry_id = format!("remote_tls_session_contract/{step}");
      let outcome = if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(step)) };
      log.assert_rejected(outcome, WALKS, &[action], governed);
    }
  }
}
