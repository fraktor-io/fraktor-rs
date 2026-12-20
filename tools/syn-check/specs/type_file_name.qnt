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
  var severity: str
  var wrongName: bool
  var wrongExtra: bool
  var multiple: bool
  var nameFinding: str
  var extraFinding: str
  var status: int

  pure def wrongNameFor(d: Decl, file: str, vis: str): bool = vis == "pub" and file != d.full
  pure def wrongExtraFor(file: str, second: bool): bool = second and file != "extra.rs"
  pure def multipleFor(vis: str, second: bool): bool = vis == "pub" and second

  pure def classify(wrong: bool, level: str): str =
    if (wrong) level else "clean"

  pure def statusOf(multiple: bool, level: str, nameWrong: bool, extraWrong: bool): int =
    if (multiple or (level == "error" and (nameWrong or extraWrong))) 1 else 0

  // A second declaration is always a public enum named Extra.
  action inspect(d: Decl, file: str, vis: str, second: bool, level: str): bool = all {
    decl' = d, leaf' = file, visibility' = vis, extra' = second, severity' = level,
    wrongName' = wrongNameFor(d, file, vis),
    wrongExtra' = wrongExtraFor(file, second),
    multiple' = multipleFor(vis, second),
    nameFinding' = classify(wrongNameFor(d, file, vis), level),
    extraFinding' = classify(wrongExtraFor(file, second), level),
    status' = statusOf(multipleFor(vis, second), level, wrongNameFor(d, file, vis), wrongExtraFor(file, second)),
  }
  action init = inspect(journal, journal.full, "pub", false, "warn")
  action step = {
    nondet d = types.oneOf()
    nondet file = Set(d.full, d.short, "extra.rs", "other.rs").oneOf()
    nondet vis = Set("pub", "pub(crate)", "").oneOf()
    nondet second = Bool.oneOf()
    nondet level = Set("warn", "error").oneOf()
    inspect(d, file, vis, second, level)
  }

  val invariant = all {
    severity == "warn" or severity == "error",
    wrongName == wrongNameFor(decl, leaf, visibility),
    wrongExtra == wrongExtraFor(leaf, extra),
    multiple == multipleFor(visibility, extra),
    (visibility == "pub" and leaf == decl.short) implies wrongName,
    (leaf == decl.full or visibility != "pub") implies not(wrongName),
    (visibility == "pub" and not(wrongName)) implies (leaf == decl.full),
    (extra and leaf != "extra.rs") == wrongExtra,
    multiple == (extra and visibility == "pub"),
    nameFinding == classify(wrongName, severity),
    extraFinding == classify(wrongExtra, severity),
    status == statusOf(multiple, severity, wrongName, wrongExtra),
    (status == 0) iff not(multiple or (severity == "error" and (wrongName or wrongExtra))),
  }

  run namesTest = init.expect(not(wrongName) and status == 0 and nameFinding == "clean")
    .then(inspect(journal, journal.short, "pub", false, "warn"))
    .expect(wrongName and nameFinding == "warn" and status == 0)
    .then(inspect(readJournal, readJournal.short, "pub", false, "warn"))
    .then(inspect(readJournal, readJournal.full, "pub", false, "warn"))
    .then(inspect(durable, durable.short, "pub", false, "warn"))
    .then(inspect(durable, durable.full, "pub", false, "warn"))
    .then(inspect(snapshot, snapshot.short, "pub", false, "warn"))
    .then(inspect(snapshot, snapshot.full, "pub", false, "warn"))
    .then(inspect(server, server.short, "pub", false, "warn"))
    .then(inspect(server, server.full, "pub", false, "warn"))
    .then(inspect(record, record.short, "pub", false, "warn"))
    .then(inspect(record, record.full, "pub", false, "warn"))
    .then(inspect(journal, journal.short, "pub(crate)", false, "warn")).expect(not(wrongName))
    .then(inspect(journal, journal.short, "", true, "warn")).expect(wrongExtra and not(multiple) and status == 0)
    .then(inspect(journal, journal.full, "pub", true, "warn")).expect(multiple and wrongExtra and status == 1)
    .then(inspect(journal, "extra.rs", "pub", true, "warn")).expect(multiple and wrongName and not(wrongExtra))
    .then(inspect(journal, "other.rs", "pub", true, "warn")).expect(multiple and wrongName and wrongExtra)
    .then(inspect(journal, journal.short, "pub", false, "error"))
    .expect(wrongName and nameFinding == "error" and status == 1)
    .then(inspect(journal, journal.full, "pub", false, "error")).expect(not(wrongName) and status == 0)
    .then(inspect(journal, journal.short, "", true, "error"))
    .expect(wrongExtra and extraFinding == "error" and not(multiple) and status == 1)
    .then(inspect(journal, journal.short, "", true, "warn"))
    .expect(wrongExtra and extraFinding == "warn" and not(multiple) and status == 0)
}
