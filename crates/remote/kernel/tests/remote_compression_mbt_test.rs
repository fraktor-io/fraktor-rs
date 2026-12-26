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

//! 1:1 MBT replay of `crates/remote/kernel/specs/interface/remote_compression_contract.qnt` against
//! `PeerCompression` (#2404). The model's state of a session past 126 advertisements is reached
//! through the product API.

extern crate fraktor_remote_testkit;

mod support {
  mod quint_list;
  mod remote_mbt;

  pub(super) use quint_list::int_list;
  pub(super) use remote_mbt::{call, load, mismatch};
}

use fraktor_remote_kernel::kernel::compression::{CompressionTable, DecompressionTable, PeerCompression};
use fraktor_remote_kernel_domain::compression_table::{InboundTableVersions, TableVersion};
use serde_json::{json, Value};
use support::{call, int_list, load, mismatch};

const LOCAL_UID: u64 = 1;
const UID_A: u64 = 10;
const UID_B: u64 = 20;

fn unit(tag: &str) -> Value {
  json!({ "tag": tag, "value": { "#tup": [] } })
}

fn disabled() -> Value {
  json!({ "version": -1, "entries": [] })
}

fn table(table: &DecompressionTable<i64>) -> Value {
  json!({ "version": table.version().value(), "entries": table.entries() })
}

fn version(value: i64) -> Option<TableVersion> {
  u8::try_from(value).ok().and_then(TableVersion::from_wire)
}

fn peer(arg: &str) -> u64 {
  match arg {
    | "uidA" => UID_A,
    | "uidB" => UID_B,
    | other => panic!("unexpected peer {other}"),
  }
}

/// The fields of a record literal such as `{ uid: uidA, version: 1, index: 0 }`.
fn field<'a>(record: &'a str, name: &str) -> &'a str {
  let start = record.find(&format!("{name}:")).expect("record field") + name.len() + 1;
  let rest = &record[start..];
  let end = if rest.trim_start().starts_with("List(") {
    rest.find(')').expect("list end") + 1
  } else {
    rest.find([',', '}']).expect("field end")
  };
  rest[..end].trim()
}

struct Harness {
  compression: PeerCompression<i64>,
  read: Value,
  written: Value,
}

impl Harness {
  fn new(uid: u64) -> Self {
    Self { compression: PeerCompression::new(uid), read: unit("NoRead"), written: unit("NoWrite") }
  }

  fn before_wrap() -> Self {
    let mut harness = Self::new(UID_A);
    let inbound = harness.compression.inbound_mut();
    for advertised in 1..=126_i64 {
      let next = inbound.advertise(vec![advertised - 80]).expect("idle tables advertise");
      inbound.confirm(next);
    }
    harness
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    match name {
      | "initFresh" => *self = Self::new(UID_A),
      | "initBeforeWrap" => *self = Self::before_wrap(),
      | "advertise" => {
        assert!(
          self.compression.inbound_mut().advertise(int_list(args[0])).is_some(),
          "{action}: idle tables advertise"
        );
        self.read = unit("NoRead");
      },
      | "acknowledge" => {
        if let Some(acked) = version(args[0].parse().expect("version")) {
          self.compression.inbound_mut().confirm(acked);
        }
        self.read = unit("NoRead");
      },
      | "retryAdvertisement" => {
        let resend = self.compression.inbound_mut().on_resend_tick();
        assert_eq!(
          resend,
          self.compression.inbound_mut().versions().is_advertising(),
          "{action}: a resend is reported exactly while the advertisement goes on"
        );
        self.read = unit("NoRead");
      },
      | "readFrame" | "readWith" => {
        let query = args[0];
        let (uid, table_version, index) =
          (peer(field(query, "uid")), field(query, "version").parse().expect("version"), field(query, "index"));
        let index: i64 = index.parse().expect("index");
        // The wire carries a u16 id; a negative model id stands for one past every table.
        let wire_index = u16::try_from(index).unwrap_or(u16::MAX);
        self.read = match self.compression.inbound_mut().decompress(uid, version(table_version), wire_index) {
          | Ok(Some(value)) => json!({ "tag": "Resolved", "value": {
            "query": { "uid": uid, "version": table_version, "index": index }, "value": value } }),
          | Ok(None) => json!({ "tag": "Missing", "value": { "uid": uid, "version": table_version, "index": index } }),
          | Err(_) => json!({ "tag": "Unknown", "value": { "uid": uid, "version": table_version, "index": index } }),
        };
      },
      | "beginInstall" => {
        let record = args[2];
        let version = version(field(record, "version").parse().expect("version")).expect("cyclic version");
        let dictionary = int_list(field(record, "entries")).into_iter().zip(0_u32..).collect();
        let origin = if args[1] == "true" { LOCAL_UID } else { LOCAL_UID + 1 };
        let table = CompressionTable::new(origin, version, dictionary);
        if self.compression.on_advertisement(peer(args[0]), table, LOCAL_UID) {
          self.written = unit("NoWrite");
        }
      },
      | "finishInstall" => {
        assert!(self.compression.outbound_mut().finish_install().is_some(), "{action}: an install finishes");
        self.written = unit("NoWrite");
      },
      | "writeFrame" => {
        let symbol: i64 = args[0].parse().expect("symbol");
        let (version, id) = self.compression.outbound().compress(&symbol);
        let index = id.map_or(-1, i64::from);
        self.written =
          json!({ "tag": "Written", "value": { "symbol": symbol, "version": version.value(), "index": index } });
      },
      | "changePeer" | "changePeerWith" => {
        self.compression.on_new_incarnation(peer(args[0]));
        self.read = unit("NoRead");
        self.written = unit("NoWrite");
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.observe()
  }

  fn observe(&self) -> Value {
    let inbound = self.compression.inbound();
    let versions = inbound.versions();
    let mut old: Vec<Value> = inbound.old().iter().map(table).collect();
    if old.len() < usize::from(InboundTableVersions::KEEP_OLD_TABLES) {
      old.push(disabled());
    }
    let outbound = self.compression.outbound();
    let entries = |table: &CompressionTable<i64>| {
      let mut dictionary = table.dictionary().to_vec();
      dictionary.sort_by_key(|(_, id)| *id);
      json!({
        "version": table.version().value(),
        "entries": dictionary.into_iter().map(|(entry, _)| entry).collect::<Vec<_>>(),
      })
    };
    json!({
      "compression": {
        "uid": self.compression.peer_uid(),
        "tablesUid": inbound.origin_uid(),
        "inbound": {
          "active": table(&inbound.active()),
          "old": old,
          "nextVersion": versions.next_version().value(),
          "advertising": versions.is_advertising(),
          "next": inbound.advertised().as_ref().map_or_else(disabled, table),
          "resends": versions.resends(),
        },
        "outbound": entries(outbound.table()),
        "installing": outbound.installing().is_some(),
        "offered": outbound.installing().map_or_else(disabled, entries),
        "acked": outbound.acked().map_or(-1, |acked| i64::from(acked.value())),
        "read": self.read,
        "written": self.written,
      }
    })
  }
}

#[test]
fn remote_compression_runs_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_compression_traces.json")) {
    let mut harness = Harness::new(UID_A);
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

fn divergence(fixture: &str, run: &str) -> (usize, String, Value, Value) {
  let traces = load::<Value>(fixture);
  let mut harness = Harness::new(UID_A);
  let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("the mutant diverges");
  (diff.step, diff.action, diff.actual["compression"].clone(), diff.expected["compression"].clone())
}

#[test]
fn remote_compression_rejects_each_mutant() {
  let (step, action, actual, expected) =
    divergence(include_str!("remote_compression_bug_decode_unknown_index_traces.json"), "bugDecodeUnknownIndexTest");
  assert_eq!((step, action.as_str()), (1, "readWith({ uid: uidA, version: 126, index: 2 }, true, false, true)"));
  assert_eq!((actual["read"]["tag"].clone(), expected["read"]["tag"].clone()), (json!("Unknown"), json!("Resolved")));

  let (step, action, actual, expected) = divergence(
    include_str!("remote_compression_bug_keep_tables_when_peer_changes_traces.json"),
    "bugKeepTablesWhenPeerChangesTest",
  );
  assert_eq!((step, action.as_str()), (2, "changePeerWith(uidB, false)"));
  assert_eq!((actual["tablesUid"].clone(), expected["tablesUid"].clone()), (json!(20), json!(10)));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_compression_keep_fourth_table_traces.json"), "retainedTablesAndWrapTest");
  assert_eq!((step, action.as_str()), (2, "acknowledge(127)"));
  assert_eq!(actual["inbound"]["old"].as_array().map(Vec::len), Some(3));
  assert_eq!(expected["inbound"]["old"].as_array().map(Vec::len), Some(4));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_compression_unknown_as_missing_traces.json"), "retainedTablesAndWrapTest");
  assert_eq!((step, action.as_str()), (9, "readFrame({ uid: uidA, version: 0, index: -1 })"));
  assert_eq!((actual["read"]["tag"].clone(), expected["read"]["tag"].clone()), (json!("Unknown"), json!("Missing")));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_compression_skip_wrap_traces.json"), "retainedTablesAndWrapTest");
  assert_eq!((step, action.as_str()), (2, "acknowledge(127)"));
  assert_eq!(
    (actual["inbound"]["nextVersion"].clone(), expected["inbound"]["nextVersion"].clone()),
    (json!(0), json!(128))
  );

  let (step, action, actual, expected) =
    divergence(include_str!("remote_compression_decode_without_promoting_traces.json"), "advertiseAndReadNewTableTest");
  assert_eq!((step, action.as_str()), (3, "readFrame({ uid: uidA, version: 1, index: 1 })"));
  assert_eq!(
    (actual["inbound"]["active"]["version"].clone(), expected["inbound"]["active"]["version"].clone()),
    (json!(1), json!(0))
  );

  let (step, action, actual, expected) =
    divergence(include_str!("remote_compression_decode_old_uid_traces.json"), "newPeerClearsTablesTest");
  assert_eq!((step, action.as_str()), (7, "readFrame({ uid: uidA, version: 1, index: 0 })"));
  assert_eq!((actual["read"]["tag"].clone(), expected["read"]["tag"].clone()), (json!("Missing"), json!("Resolved")));

  let (step, action, actual, expected) =
    divergence(include_str!("remote_compression_mix_version_and_dictionary_traces.json"), "installSnapshotTest");
  assert_eq!((step, action.as_str()), (4, "writeFrame(40)"));
  assert_eq!(
    (actual["written"]["value"]["version"].clone(), expected["written"]["value"]["version"].clone()),
    (json!(0), json!(7))
  );
}
