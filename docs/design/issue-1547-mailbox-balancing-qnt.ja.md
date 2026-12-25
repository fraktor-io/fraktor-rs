# ControlAware 優先順序と BalancingDispatcher 共有消費の Quint 仕様（#1547）

[English](./issue-1547-mailbox-balancing-qnt.md) | 日本語

固定の原典：Pekko v2.0.0（`9fbd2283b1cf701c90a1223bf621942c191db61f`）。
- `actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala`（`ControlAwareMessageQueueSemantics` L897–916、`UnboundedControlAwareMailbox` L934–951、`BoundedControlAwareMailbox` L957–1055）
- `actor/src/main/scala/org/apache/pekko/dispatch/BalancingDispatcher.scala`（共有 `messageQueue`・`SharingMailbox.cleanUp`・`team` L46–125）
- `actor-tests/src/test/scala/org/apache/pekko/actor/ActorMailboxSpec.scala`（L292–316、L440–460）

## 方針

`#1547` の方針に従い、状態空間を小さく保ち 1:1 MBT を組みやすくするため 2 本の新規 `.qnt` に分離した：

1. **`crates/actor/bundle/specs/interface/control_aware_mailbox_contract.qnt`**（`quint-verify/control_aware_mailbox_contract.json`）
   - `controlQueue` と `normalQueue` の 2 本のキューを持ち、有界モード（`CAP = 3`）では Pekko `BoundedControlAwareMailbox.MessageQueue`（L973–1040）と同じく 2 キュー合計サイズで容量制限し、満杯超過は `deadLetters` へ送る。
   - `dequeue` は `controlQueue` が空でない限り必ず `controlQueue` 先頭を取り出し、空のときのみ `normalQueue` 先頭を取り出す。
   - 不変条件：`sizeWithinCapacity`・`controlPriorityRespected`・`controlFifoPreserved`・`normalFifoPreserved`・`noMessageLostOrDuplicated`。
   - 負の対照 3 本：`bugNormalBeforeControlTest`（通常を先に取り出す）・`bugExceedsCapacityTest`（有界上限超過）・`bugControlLifoTest`（制御メッセージの LIFO 取り出し）。

2. **`crates/actor/bundle/specs/balancing_mailbox.qnt`**（`quint-verify/balancing_mailbox.json`）
   - 複数アクター（`A1`, `A2`, `A3`）が 1 本の共有キュー `queue` を消費する。
   - `unregister(who)` は Pekko `SharingMailbox.cleanUp`（`BalancingDispatcher.scala:78-104`）どおり共有キューを破棄せず残りのチームメンバーが継続消費する。
   - 不変条件：`noDoubleConsumption`（同一メッセージの二重消費禁止）・`noLostMessages`（取りこぼし禁止・`queue ∪ consumed ∪ deadLetters == produced` かつ互いに素）・`queueWithinCapacity`・`perActorFifoOrder`。
   - 負の対照 2 本：`bugDoubleConsumeTest`（2 アクターが同一メッセージを二重消費）・`bugUnregisterScrapsQueueTest`（1 アクター離脱で共有キューを破棄）。

## 登録

- `quint-verify/control_aware_mailbox_contract.json`（1 件 1 ファイル）
- `quint-verify/balancing_mailbox.json`（1 件 1 ファイル）

## 見直しと MBT への接続（claude / claude-opus-5-5）

### balancing_mailbox.qnt はこの PR に入れない

fraktor には、共有のキューを複数のアクターが消費する実装がまだありません（`DispatcherKind::Balancing` は設定の検査で名前を見るだけ、#258）。オーナーの決め「.qnt と MBT は 1:1」により、再生の相手が無い `balancing_mailbox.qnt` と `quint-verify/balancing_mailbox.json` はこの PR から外しました。Neon のコミット 1c65b6a48 に残っており、#258 の実装の PR で再生と一緒に入れます（#258・#1547 にその旨を書いた）。上の「方針」の2は、その PR で扱います。

### control_aware_mailbox.qnt の見直し（quint-modeling の手順）

- **恒真でないか**：不変条件ごとに、壊した版を変異として作り（下の表）、どれも `quint run --invariant=invariant`（seed 0x1547、5000 本×20 手）で違反することを確かめた。元の仕様は同じ条件で違反しない。
- **本番の関数との対応**：fraktor の `BoundedControlAwareQueue`・`ControlAwareQueue`（`crates/actor/kernel/src/kernel/dispatch/`）は、制御と通常の2本の `VecDeque` を持ち、`dequeue` は制御を先に取り、有界は2本の合計で容量を見て、満杯なら `Err` で返す（その上の mailbox が dead letters に送る）。原典の有界版は `pushTimeOut` だけ待ってから dead letters に送るが、モデルは待ちを持たない。
- **足した run**：`controlFifoTest`。既存の run は制御メッセージを1通しか積まないので、制御メッセージの中の順を配送で見分けられなかった。
- **検査の大きさ**：元の形では、Apalache の深い検査（10 手）が約190秒かかり、上限の90秒を超えた。そこで段数を下げる前に状態の持ち方を見直した。取り出した記録と dead letters を、伸びるリストから数と最後の番号に替えた。「失わない・二重にしない」の検査を、集合ではなく添字で書いた。`MAX_ID` を 7 から 5 にした。`1.to(nextId - 1)` は Apalache が受け付けない範囲なので、定数の範囲に替えた。それでも 10 手は約84秒、9 手は約39秒なので、`full_max_steps` を 9 にした。キューをリストでない形で持って 10 手に戻す作業は #1691 で追う。
- **番号ごとの保存（PR #1699 のレビュー）**：数の式だけでは、消えたメッセージと二重になったメッセージが打ち消し合う。たとえば、満杯で拒んだ 4 の番号で次の制御メッセージを入れると、4 はキューと dead letters の2か所にあり、5 はどこにも無いのに、数は合う。そこで、手ごとの不変条件 `enqueuedOwnNumber` を足した。受け入れた追加は、渡された番号（`nextId - 1`）をキューの末尾に置く。拒んだ追加は dead letters に数え、取り出しは先頭を取る。空のキューから始めて、どの手も番号を1か所にだけ置くので、番号ごとの保存はこれで帰納的に成り立つ。
  - 番号ごとに居場所を持つ形（集合、または番号から居場所への写像）も試した。同じ負荷の下で、9 手の深い検査が約42秒から約104〜143秒に延び、上限の90秒を超えたので採らなかった。`enqueuedOwnNumber` の形では、9 手は約41秒で元と変わらない。
  - 負の対照として、バグの action `enqueueControlBugReusesRejectedId` と run `bugReusesRejectedIdTest` を足した。同じ変え方の変異 `control_reuses_rejected_id` も足した。変異は `boundedOverflowToDeadLettersTest` に当てる。この run の末尾には取り出しを1つ足し、変異が入れた 4 を本物の 5 と食い違わせて退ける。

### Rust の再生

`crates/actor/kernel/src/kernel/dispatch/control_aware_mailbox_mbt_test.rs`（`message_queue` の試験の下）が、`scripts/quint_fixtures/control_aware_mailbox.py` の fixture を、`init` は容量3の `BoundedControlAwareQueue`、`initUnbounded` は `ControlAwareQueue` で再生する。`Envelope` が kernel の中の型なので、kernel の試験として置いた（CI の kernel-no-std ジョブ）。各段で、取り出したメッセージ、最後の追加が拒まれたか、キューの数を比べる。正の run 4本が通る（バグの action を使う run 3本は外し、理由は `mbt-replays/control-aware-mailbox.json`）。

| 変異 | 当てる run | 退ける段 |
|:---|:---|:---|
| `normal_before_control` | `priorityAndFifoTest`、`controlFifoTest` | 制御が待つ中の取り出しで、変異は通常、本物は制御 |
| `control_exceeds_capacity` | `boundedOverflowToDeadLettersTest` | 満杯での制御の追加で、変異は受け入れ、本物は拒む |
| `control_lifo` | `controlFifoTest` | 1通目の取り出しで、変異は 3、本物は 1 |
| `control_reuses_rejected_id` | `boundedOverflowToDeadLettersTest` | 最後の取り出しで、変異は拒んだ 4、本物は 5 |
