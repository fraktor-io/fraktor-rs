// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Typed `Props::all_mailboxes` head-to-tail order and multiplicity (#1473),
// modeling Apache Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/Props.scala`
//   (`Props.empty`, `withMailboxFromConfig`, `withDispatcherDefault`,
//    `withDispatcherFromConfig`, `withDispatcherSameAsParent`,
//    `allOf[MailboxSelector]`)
//
// Scope & check size: a single `Props` chain (up to 8 nodes) interleaving
// repeated mailbox selectors with dispatcher settings, bounded by `max_steps`
// in `quint-verify/typed_props_all_mailboxes.json`.
module typed_props_all_mailboxes {
  pure val MailboxBounded16 = "m_b16"
  pure val MailboxBounded32 = "m_b32"
  pure val MailboxFromConfig = "m_cfg"
  pure val DispatcherDefault = "d_default"
  pure val DispatcherFromConfig = "d_cfg"
  pure val DispatcherSameAsParent = "d_parent"

  pure val MaxChainLen = 8

  var entries: List[str]
  var mailboxes: List[str]

  pure def isMailbox(entry: str): bool =
    entry.in(Set(MailboxBounded16, MailboxBounded32, MailboxFromConfig))

  pure def collectMailboxes(chain: List[str]): List[str] =
    chain.select(isMailbox)

  action init = all {
    entries' = [],
    mailboxes' = [],
  }

  action prependEntry(entry: str): bool = all {
    entries.length() < MaxChainLen,
    val nextEntries = [entry].concat(entries)
    all {
      entries' = nextEntries,
      mailboxes' = collectMailboxes(nextEntries),
    },
  }

  action withMailboxBounded16: bool = prependEntry(MailboxBounded16)
  action withMailboxBounded32: bool = prependEntry(MailboxBounded32)
  action withMailboxFromConfig: bool = prependEntry(MailboxFromConfig)
  action withDispatcherDefault: bool = prependEntry(DispatcherDefault)
  action withDispatcherFromConfig: bool = prependEntry(DispatcherFromConfig)
  action withDispatcherSameAsParent: bool = prependEntry(DispatcherSameAsParent)

  action step = any {
    withMailboxBounded16,
    withMailboxBounded32,
    withMailboxFromConfig,
    withDispatcherDefault,
    withDispatcherFromConfig,
    withDispatcherSameAsParent,
  }

  val mailboxesMatchFilter =
    mailboxes == entries.select(isMailbox)

  val mailboxesOnlyContainSelectors =
    mailboxes.indices().forall(i => isMailbox(mailboxes[i]))

  val mailboxesLengthBounded =
    mailboxes.length() <= entries.length()

  val headMailboxMatchesFirst =
    (entries.length() > 0 and isMailbox(entries[0])) implies
      (mailboxes.length() > 0 and mailboxes[0] == entries[0])

  val invariant = all {
    mailboxesMatchFilter,
    mailboxesOnlyContainSelectors,
    mailboxesLengthBounded,
    headMailboxMatchesFirst,
  }

  run interleavedRepeatedMailboxesTest =
    init
      .then(withDispatcherDefault)
      .then(withMailboxBounded16)
      .then(withDispatcherFromConfig)
      .then(withMailboxFromConfig)
      .then(withMailboxBounded16)
      .then(withDispatcherSameAsParent)
      .then(withMailboxFromConfig)

  run consecutiveDuplicateMailboxesTest =
    init
      .then(withMailboxBounded16)
      .then(withMailboxBounded16)
      .then(withDispatcherDefault)
      .then(withMailboxBounded32)
      .then(withMailboxBounded16)
}
