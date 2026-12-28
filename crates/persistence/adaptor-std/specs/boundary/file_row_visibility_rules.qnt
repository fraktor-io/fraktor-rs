// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What a file plugin promises to a live query that follows the global offsets of its rows. A reader never
// goes back below the last offset it has read, so a row that turns up there is lost to it.
//
// `LeveldbJournal` numbers its events inside the actor that writes them, so no two writes overlap there.
// `JournalPort` lets callers without an actor overlap their writes (#3062).
//
// Pekko: no counterpart.
module file_row_visibility_rules {
  // fraktor-added: the broken promises, kept once they are broken.
  type Contract = {
    // The reader has passed a finished row without getting it.
    missed: bool,
    // The reader has got a row whose write was not finished.
    early: bool,
    // The reader cannot get a finished row, though no unfinished write holds it back.
    hidden: bool,
  }

  // fraktor-added: no promise is broken yet.
  pure val initial: Contract = { missed: false, early: false, hidden: false }

  // fraktor-added: what holds after a step of the plugin or of the reader.
  pure def rests(c: Contract, missed: bool, early: bool, hidden: bool): Contract =
    { missed: c.missed or missed, early: c.early or early, hidden: c.hidden or hidden }

  // fraktor-added: all promises are kept.
  pure def contractHolds(c: Contract): bool = not(c.missed or c.early or c.hidden)
}
