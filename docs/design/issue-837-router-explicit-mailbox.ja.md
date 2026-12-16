# #837 ルーターの明示 mailbox を head と routee で使う

[English](./issue-837-router-explicit-mailbox.md) | 日本語

`Props::with_mailbox` で選んだ mailbox を、ルーターの head と Pool の routee の両方に適用する。各アクターの dispatcher で mailbox の要件を検証してから生成する。対象は [#837](https://github.com/fraktor-io/fraktor-rs/issues/837)。

## Pekko v2.0.0 の生成処理

| 処理 | Pekko v2.0.0 の動作と参照箇所 |
| --- | --- |
| 生成入口 | システム直下の `actorOf` は guardian の `attachChild` を呼ぶ。親コンテキストの `actorOf` も `attachChild` と同じ `makeChild` を通り、同じ provider に Props を渡す。 [ActorSystem.scala:944–959](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala#L944-L959)、[Children.scala:59–66](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L59-L66)、[Children.scala:314–337](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/dungeon/Children.scala#L314-L337) |
| Props の組み立て | head の `Deploy` は dispatcher だけを差し替える。routee の `Deploy` は router 指定だけを外す。このため mailbox 指定はどちらにも残る。head のアクタークラスは `RouterActor`。 [ActorRefProvider.scala:739–743](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L739-L743)、[Props.scala:187–198](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/Props.scala#L187-L198)、[RoutedActorCell.scala:37–41](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala#L37-L41)、[RoutedActorCell.scala:157–162](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala#L157-L162) |
| 選択と検証 | provider は head、routee の順に各 dispatcher の設定で `getMailboxType` を呼ぶ。明示 mailbox は dispatcher の mailbox 種別より優先される。選んだキューが dispatcher とアクタークラスの要件を満たすか検証する。 [ActorRefProvider.scala:745–762](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L745-L762)、[Mailboxes.scala:157–200](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L157-L200) |
| Pool と Group | Pool は routee 用の Props で子を生成する。Group はパスから既存アクターへの ActorSelection を作る。Pekko の provider は Group でも routee 用に組み立てた Props を検証する。 [RoutedActorCell.scala:114–126](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala#L114-L126)、[RouterConfig.scala:211–223](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/routing/RouterConfig.scala#L211-L223)、[ActorRefProvider.scala:749–754](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala#L749-L754) |
| 容量 | 有界 mailbox は選んだ mailbox の設定から容量を読み、欠けた設定は `default-mailbox` から補う。Stash の容量は明示 mailbox、各 dispatcher、`default-mailbox` の順に解決する。明示名が `default-mailbox` のときは dispatcher を優先する。 [Mailboxes.scala:276–283](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L276-L283)、[Mailboxes.scala:314–321](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailboxes.scala#L314-L321)、[Mailbox.scala:957–965](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/dispatch/Mailbox.scala#L957-L965)、[Stash.scala:148–151](https://github.com/apache/pekko/blob/v2.0.0/actor/src/main/scala/org/apache/pekko/actor/Stash.scala#L148-L151) |

## Fraktor の生成処理

`verify_configuration` と `try_spawn_router` は、head の mailbox を解決する箇所で指定を落としていた。どちらにも元の Props の mailbox 名を渡す。head には `RouterHeadActor` の生成関数と head 用 dispatcher を使い、mailbox 名を Props に保存する。Pool の routee には既存の `Props::without_router` が返す Props を渡す。routee のアクター要件はその Props に属する。

head の Props を共有するために、生成関数を設定し直す内部メソッドを Props に置く。routed endpoint は先に mailbox を必要とするため、キュー生成には元の Props から mailbox 名を渡す。キュー種別、容量、要件判定には #696 の mailbox 選択と #660 の容量解決を使う。

Group で今回扱う生成対象は head。既存 routee の設定は、そのアクターを生成したときに決まる。Group の routee 用 Props に関する provider 検証の差は #421 の扱いに従う。いまの [`docs/pekko-differences/`](../pekko-differences/) にこの差の項目は無い。

## 容量の変更と回帰テスト

head dispatcher が mailbox 容量 3、stash 容量 5 を設定し、明示 mailbox が容量 17 と 19 を設定した場合、head も routee も `(17, 19)` になる。明示 mailbox に stash 容量がなければ、head と routee は各 dispatcher の stash 容量を使う。head のキュー種別と容量が変わると、管理メッセージの処理順と、あふれたときに dead letters へ送られる件数が変わりうる。

#834 の初回 CI では、システム直下と親コンテキストの両テストで、従来の期待値 `(3, 5)` に対して `(17, 19)` が観測された。#837 では両テストを新しい契約に合わせ、同じ明示 mailbox が routee にも届くことを確かめる。 [#834 の初回 CI](https://github.com/fraktor-io/fraktor-rs/actions/runs/47195050823)

Quint では router の作成を1手で表し、#696 の選択関数を head と Pool routee に適用する。生成拒否、容量、3通の配送順を観測する。Rust では各トレースをシステム直下と親コンテキストの両方で再生する。ローカルの Rust ビルド停止中のため、Rust の RED と修正後の結果は CI で確認する。

Quint 0.35.0 の `quint run` を seed `0x837` で実行した。正常形は10ケースを完走した。4つの負の対照はすべて `Invariant violated` を返した。

| 負の対照 | 最初の反例 |
| --- | --- |
| `withoutHeadMailbox` | head が明示の control-aware mailbox を使わず、dispatcher の FIFO と容量 `(3, 5)` を使う。 |
| `withoutHeadCheck` | head の dispatcher が有界の control-aware mailbox を要求しているのに、FIFO の head を生成する。 |
| `withoutRouteeDispatcherCheck` | routee の dispatcher が要求する control-aware mailbox を満たさずに生成する。 |
| `withoutRouteeActorCheck` | routee が要求する control-aware mailbox を満たさずに生成する。 |

`python3 scripts/mailbox_selection_fixtures.py` で正常トレースと反例を再生成する。`--check` は再生成結果を fixture と照合する。Rust の再生は [router_mailbox_selection_mbt_test.rs](../../crates/fraktor-actor-kernel/src/kernel/executor/router_mailbox_selection_mbt_test.rs) に置く。
