# 任意の anchor から作る公開の `ActorSelection(anchorRef, path)`（#1306）

[English](./issue-1306-actor-selection-from-anchor.md) | 日本語

- 対象 issue: [#1306](https://github.com/fraktor-io/fraktor-rs/issues/1306)（#1269 から切り出し）
- 原典: Apache Pekko `v2.0.0`
- 移すケース: `ActorSelectionSpec.scala` の未移植の6件（send messages directly、send messages with correct sender、drop messages which cannot be delivered、compare equally、print nicely、have a stringly serializable path）。forward to selection は移植済み。

## 1. 原典の根拠

| 項目 | 原典 | 振る舞い |
|---|---|---|
| `ActorSelection.apply(anchorRef, path: String)` | `actor/src/main/scala/org/apache/pekko/actor/ActorSelection.scala:180` | `path.split("/+")` を要素の版に渡す |
| `ActorSelection.apply(anchorRef, elements: Iterable[String])` | 同 `:188-201` | 空の要素を捨て、`?` か `*` を含めば `SelectChildPattern`、`..` は `SelectParent`、ほかは `SelectChildName`。`ActorSystem` も `ActorContext` も取らない |
| `deliverSelection` | 同 `:208-262` | 要素が空なら `anchor.tell`。`..` は `getParent`、子は anchor のセルから引く。ワイルドカードで広がった後の未解決は dead letters に送らない |
| `InternalActorRef.getParent` | `actor/src/main/scala/org/apache/pekko/actor/ActorRef.scala`（`LocalActorRef.getParent = actorCell.parent`） | 止まったアクターも、自分を作った親を返す。後から同じパスにできた別の世代は返さない |

## 2. 設計

### 2.1 公開の口

`ActorSelection::from_path(anchor: ActorRef, path: &str)` と `ActorSelection::from_elements(anchor, elements: impl IntoIterator<Item = impl AsRef<str>>)`。`from_path` は `/` で分けて `from_elements` に渡す。空の要素を捨てるので、`/+` で分けたのと同じ要素の列になる。

### 2.2 anchor から系の表を引く

原典の anchor（`InternalActorRef`）は自分の provider を持つ。fraktor では #1681 が入れた `ActorRef::system_tables()` で、anchor の行き先（mailbox の executor、boundary の gate、dead letters の持ち主、router の head）から系の `SharedTables` を弱参照で引き、`SharedTables::anchored_selection` で選択を作る。系の文字列のパスの選択と同じ作り方なので、boundary・gate・dead letters・木の弱参照は系のものになる。

- `ActorRef` にも `SharedTables` にも状態は足さない。選択が持つのは弱参照だけなので、系の寿命を延ばさない。
- 表が引けないとき（系が終わった、表を持たない参照）は、何もしない boundary と閉じた gate で作る。等価・ハッシュ・表示・`to_serialization_format` は原典どおりに動き、空のパスの送信は anchor に直接届く。

### 2.3 止まった anchor の `..`

`ActorTree::parent_of` はパスで親を引くので、止まった anchor の親が作り直されていると、後の世代を返していた。原典の `getParent` は作った親を返し、それが止まっていれば dead letters に行く。参照は作られたときに作った親の鍵（識別子と世代）を持ち（`ActorRef::with_parent`）、`parent_of` はパスで引いた参照がその鍵と一致するときだけ親と認める（#1952）。

はじめは識別子の大小（親が子より先に作られる）で判定していたが、識別子はパスの予約より前に割り当てるので、多スレッドで作成と停止が重なるとすり抜けた。#1952 で作った親の鍵との一致に替えた。

### 2.4 何もいない anchor

`resolve_actor_ref` が何もいないパスに返す空の参照と dead letters は、原典の `EmptyLocalActorRef`（`DeadLetterActorRef` もその子）に当たる。セルを持たないので walk せず、`specialHandle` が選択を DeadLetter にする（Identify なら `ActorIdentity(None)` を返す）。空でないパスの選択は、anchor のパスを受け手にした未解決として dead letters に送る（`ActorRef::is_empty_local`）。

### 2.5 セルを持たない参照

セルを持たない参照（ask の返信アドレス、function reference）を anchor にした、または途中でそれに当たった空でないパスの選択は、原典の `deliverSelection` の `case _` どおり、残りの要素を付けた `ActorSelectionMessage` をその参照に渡す（#1919。`ActorRef::has_cell` で分ける）。仕様は `crates/fraktor-actor/specs/selection_cellless_anchor.qnt`、再生は `selection_cellless_anchor_mbt_test.rs`。scatter-gather の router が選ぶ routee は、原典では参照でなく routee（`ScatterGatherFirstCompletedRoutees`）なので、`Routee::Custom` として渡し、選択の起点にはならない（#2033）。

## 3. 試験と仕様

- 原典のケース: `crates/fraktor-actor/tests/actor_selection_spec.rs` の6件。
- 単体: `crates/fraktor-actor-kernel/src/kernel/actor/actor_selection_test.rs`（`/` の正規化、系が落ちた後、guardian と弱参照から戻した参照、止まった anchor、作り直された親、router の head）。
- 仕様: `crates/fraktor-actor/specs/selection_incarnation.qnt` に `makeSelectionFromRef`・`sendDirect`・`sendToParent` と負の対照 `bugSendToParent` を足した。再生は `selection_incarnation_mbt_test.rs`。
