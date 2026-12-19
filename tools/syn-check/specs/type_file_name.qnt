// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// #1605. One observation is one CLI invocation. Each declaration carries the
// expected spelling independently of the checker's case conversion.
module type_file_name {
  type Decl = { kind: str, name: str, parent: str, full: str, short: str }
  pure val journal: Decl = {
    kind: "trait", name: "JournalPort", parent: "journal", full: "journal_port.rs", short: "port.rs",
  }
  pure val readJournal: Decl = {
    kind: "trait", name: "ReadJournalPort", parent: "read_journal", full: "read_journal_port.rs", short: "port.rs",
  }
  pure val durable: Decl = {
    kind: "trait", name: "DurableStateStorePort", parent: "durable_state",
    full: "durable_state_store_port.rs", short: "store_port.rs",
  }
  pure val snapshot: Decl = {
    kind: "trait", name: "SnapshotStorePort", parent: "snapshot", full: "snapshot_store_port.rs", short: "store_port.rs",
  }
  pure val server: Decl = {
    kind: "enum", name: "HTTPServer", parent: "http", full: "http_server.rs", short: "server.rs",
  }
  pure val record: Decl = {
    kind: "struct", name: "Value2Id", parent: "value", full: "value2_id.rs", short: "id.rs",
  }
  pure val types = Set(journal, readJournal, durable, snapshot, server, record)
  var decl: Decl
  var leaf: str
  var visibility: str
  var extra: bool
  var wrongName: bool
  var wrongExtra: bool
  var multiple: bool
  var status: int

  // A second declaration is always a public enum named Extra.
  // Filename findings are warnings; only the type-per-file finding fails the check.
  action inspect(d: Decl, file: str, vis: str, second: bool): bool = all {
    decl' = d, leaf' = file, visibility' = vis, extra' = second,
    wrongName' = (vis == "pub" and file != d.full),
    wrongExtra' = (second and file != "extra.rs"),
    multiple' = (vis == "pub" and second),
    status' = if (vis == "pub" and second) 1 else 0,
  }
  action init = inspect(journal, journal.full, "pub", false)
  action step = {
    nondet d = types.oneOf()
    nondet file = Set(d.full, d.short, "extra.rs", "other.rs").oneOf()
    nondet vis = Set("pub", "pub(crate)", "").oneOf()
    nondet second = Bool.oneOf()
    inspect(d, file, vis, second)
  }

  val invariant = all {
    (visibility == "pub" and leaf == decl.short) implies wrongName,
    (leaf == decl.full or visibility != "pub") implies not(wrongName),
    (visibility == "pub" and not(wrongName)) implies (leaf == decl.full),
    (extra and leaf != "extra.rs") == wrongExtra,
    multiple == (extra and visibility == "pub"),
    status == (if (multiple) 1 else 0),
    (status == 0) iff not(multiple),
  }

  run namesTest = init.expect(not(wrongName))
    .then(inspect(journal, journal.short, "pub", false)).expect(wrongName)
    .then(inspect(readJournal, readJournal.short, "pub", false))
    .then(inspect(readJournal, readJournal.full, "pub", false))
    .then(inspect(durable, durable.short, "pub", false))
    .then(inspect(durable, durable.full, "pub", false))
    .then(inspect(snapshot, snapshot.short, "pub", false))
    .then(inspect(snapshot, snapshot.full, "pub", false))
    .then(inspect(server, server.short, "pub", false))
    .then(inspect(server, server.full, "pub", false))
    .then(inspect(record, record.short, "pub", false))
    .then(inspect(record, record.full, "pub", false))
    .then(inspect(journal, journal.short, "pub(crate)", false)).expect(not(wrongName))
    .then(inspect(journal, journal.short, "", true)).expect(wrongExtra and not(multiple))
    .then(inspect(journal, journal.full, "pub", true)).expect(multiple and wrongExtra)
    .then(inspect(journal, "extra.rs", "pub", true)).expect(multiple and wrongName and not(wrongExtra))
    .then(inspect(journal, "other.rs", "pub", true)).expect(multiple and wrongName and wrongExtra)
}
