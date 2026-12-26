# ゴール G0issue192：actor の ProviderSelectionSpec／ActorWithBoundedStashSpec／FunctionRefSpec の移植

## 目的

Pekko v2.0.0 の `actor-tests` の3つの Spec（ProviderSelectionSpec、ActorWithBoundedStashSpec、FunctionRefSpec）を Rust へ移植し、対応する本体（ProviderSelection、DispatchSettings と bounded stash、FunctionRef）を `fraktor-actor` の kernel に足して、台帳の対象ノードを green にする。

設計は [docs/design/issue-192-specs.md](../design/issue-192-specs.md) にあり、独立レビュー（要修正、高3件・中11件・低7件）と再レビュー（条件つき承認）を通った。再レビューの条件は、実装の最初のコミットの前に設計へ反映した：mailbox の容量を dispatcher へフォールバックさせない（N1。原典で3段フォールバックをするのは stash の容量だけである）、FunctionRef の derive から Copy を外す（N2）。実装段の注意（N3、N4）も設計へ注記し、実装はその形にした：除去した FunctionRef への送信は生成時に持たせた dead letters 経路で分け、Terminated の sender 差し替えの見分けは watcher が function ref の登録表にあるかで行う。

## 対象ノード

| id | Rust の統合テスト | 原典のケース数 |
|:---|:---|---:|
| `actor-tests/src/test/scala/org/apache/pekko/actor/ProviderSelectionSpec.scala` | `crates/actor/bundle/tests/provider_selection_spec.rs` | 4 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/ActorWithBoundedStashSpec.scala` | `crates/actor/bundle/tests/actor_with_bounded_stash_spec.rs` | 5 |
| `actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala` | `crates/actor/bundle/tests/function_ref_spec.rs` | 9 |
3ノードとも green である。FunctionRefSpec は9件のうち8件を移植し、残り1件（下記の E3）を除外として台帳へ記録した。

## 移植の忠実さの判断

- E1（ProviderSelectionSpec）：原典のケースは HOCON の設定文字列を `Settings` 経由で読み、選択の `fqcn` と `hasCluster` と、設定から読んだ provider クラスが一致することを確かめる。移植は設定ファイルを持たないため、数えている4件すべてを、HOCON の代わりの型付き入力（設定文字列そのもの）で、原典と同じことを確かめる形にした。ケースの除外ではない。
- E2（ActorWithBoundedStashSpec）：原典のケースは dispatcher と mailbox の定義を HOCON で与える。移植は設定ファイルを持たないため、数えている5件すべてを、HOCON の代わりの型付き入力（`DispatchSettings` と `MailboxDefinition`）で、原典と同じ容量の解決と振る舞いを確かめる形にした。ケースの除外ではない。
- ケースに出てこない振る舞い（bounded mailbox の `pushTimeOut > 0` による待機（原典のテスト設定では 500ms））は移していない。通常の tell の即時あふれは #246 で対応し、`pushTimeOut > 0` の待機は下記の既知のずれとして #256 へ引き継ぐ。

## 既知のずれ

- E2（bounded mailbox への普通の tell のあふれ）：即時あふれ（`pushTimeOut = 0`）時の DeadLetter 配送は [issue #246](https://github.com/fraktor-io/fraktor-rs/issues/246) で対応した。原典の `pushTimeOut > 0`（待機後の時間切れ、テスト設定では 500ms・既定では 10 秒）は未対応であり、[issue #256](https://github.com/fraktor-io/fraktor-rs/issues/256)（#234 の段 5）へ引き継ぐ。「作らない・除外」として書くものではなく、台帳の `cases.excluded` にも入れない（オーナー決定、2026-11-26）。
- H2（定義に無い dispatcher／mailbox の名前）：移植は定義に無い名前を無制限のまま受け入れているが、原典は `ConfigurationException` で拒む。一時的な互換の判断（green の SupervisorMiscSpec を守るため）であり、[issue #247]( https://github.com/fraktor-io/fraktor-rs/issues/247 ) で直す。台帳の `cases.excluded` には入れない（オーナー決定、2026-11-26）。
- M7（他のセルの FunctionRef の除去）：忠実さの判断として書く。他のセルの FunctionRef の除去は、原典の `require` に対応して panic にする形で移した。黙って何もしない形は採らなかった。除去のあとの判定も、登録表ではなくパスの親との比較で行う。

## 除外の承認

- E3（FunctionRefSpec の「not be found」）：原典は、登録されていない FunctionRef をパスから解決しても FunctionRef に戻らないことを、Java の直列化（serialize-messages = on）の往復で確かめている。fraktor には宛先のパスからの解決もメッセージの直列化も無い。宛先のパスからの解決か、メッセージの直列化が入ったら見直す。 このケースはケースの除外にあたり、オーナー本人（j5ik2o）がオーナー承認で「今は除外として承認する」と回答した（2026-11-26）。台帳の FunctionRefSpec ノードに、承認者と承認日を添えて除外1件として記録した。

## 成果物

- 本体：`crates/actor/bundle/src/kernel/actor/` の `provider_selection.rs`（`ProviderSelection::from_setting`）、`dispatch_settings.rs`（`CapacityLimit`、`DispatchSettings`、`MailboxDefinition`）、`stash_overflow_exception.rs`、`function_ref.rs`（`FunctionRef` newtype）。あわせて `ActorContext::try_stash`、`Props::with_mailbox`、`ActorSystem` と `ActorContext` の function ref の watch 系メソッドを足した。DeadLetter の観測手段は、当初この issue で新設したが、main へ先に入った #191 の DeadLetter 移植に合わせてそちらを使う形へ改めた（型と dead letters ハンドルの経路は #191 のものを使い、この issue の発行箇所は #191 の `publish_dead_letter` にそろえた。閉じた FunctionRef の境界だけは、原典の `deadLetterMessageHandler` のとおり包まずに生のまま dead letters ハンドルへ渡し、recipient は deadLetters 自身になる）
- 移植テスト：`provider_selection_spec.rs`（4件）、`actor_with_bounded_stash_spec.rs`（5件）、`function_ref_spec.rs`（8件）
- 原典の外のテスト：`provider_selection_property_test.rs`（任意文字列とモデルの照合）、`bounded_stash_property_test.rs`（VecDeque の参照モデルとの照合）、`function_ref_model_test.rs`（登録表モデルとの照合）、本体の単体テスト3件
- Quint：`crates/actor/kernel/specs/interface/bounded_stash_contract.qnt`、`crates/actor/kernel/specs/interface/function_ref_contract.qnt`（ProviderSelection には書かない。設計の判断）
- 台帳：3ノードを green にした。FunctionRefSpec は E3 の除外1件を含む

## 進め方

red（失敗するテスト、`E0432` で本体が無いことによる失敗）→ green の順に進めた。

## 検証

Mac mini（`~/muse-work/fraktor-rs-192`）で実行した。

| コマンド | 結果 |
|:---|:---|
| `cargo fmt --check` | 通過 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 通過 |
| `cargo test --workspace` | 1202件、失敗0 |
| `bash scripts/quint-check-specs.sh` | bounded_stash は 5 passing、function_ref は 11 passing、どちらも `No violation found` |
| syn-check（`crates/*/`） | 違反0 |
| `npm run check:aislop` | 受理済みの指摘と一致 |
| `uv run --with pytest --with pyyaml python -m pytest ledger/tools` | 189件、全件通過 |
| `uv run --with pyyaml python3 ledger/tools/report_ledger_1to1.py check` | 検査1から5がすべて OK |
| `python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` | 0 で終了（906ファイル） |
