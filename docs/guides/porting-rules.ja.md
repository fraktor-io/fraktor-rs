# Pekko 移植の規約

[English](porting-rules.md) | 日本語

Pekko v2.0.0 のテストを正とする規約の要約です。型の写し方や設計規則の詳細は [porting-and-design.ja.md](porting-and-design.ja.md) を参照してください。

## 移植の作法

- 速さより Pekko v2.0.0 の意味論を優先し、速さのために意味論を弱めたり変えたりしない。Rust で忠実に写せる JVM・Scala の癖は伺わずに写し、外す・弱めるときだけ伺う。Pekko のテストと文書が許す範囲で非決定性を狭めることは、公開 API の約束として文書化・保証しない限り乖離ではないが、内部構造から偶然生じた強さ（単一スレッド実行器での同期的な全順序など）は構造的乖離として直す。性能は計測して報告するだけとし、進行を止めるのは正しさの基準だけとする。
- Scala・Java の型や構文と Rust の対応は [porting-and-design.ja.md](porting-and-design.ja.md#3-失敗null例外の型の写し方) を引く。
- テスト先行。red を確認していない実装は書かない。
- 実装中にテストファイルを書き換えて通さない。テストに誤りがある場合は原典 Spec に照らして先に見直す。
- 移植したテストを弱めない（アサーション削除、ケースの丸め、近似は意味論がプラットフォーム依存の場合だけ。その場合も除外提案を人間に出す）。
- untyped（classic）を先に作り、typed はその上に作る。
- GPL・LGPL・AGPL 系のコード（OpenJDK のソースを含む）を写さず、Java から逐語的に移さない（[coding-rules.ja.md](coding-rules.ja.md)・[porting-and-design.ja.md](porting-and-design.ja.md)）。
- 一時的なずれは issue を立て `docs/pekko-differences/<issue>-<slug>.yaml` に足してから入れる。一覧に無いずれは入れない。

## 台帳とゴール

- 進捗の正は `ledger/nodes.yaml`。ノードはテストクラス 1 件。`id` は Pekko リポジトリ相対パス。
- 状態遷移は `unported -> red -> green` の順。`do_not_port` とケース除外は人間だけが決める。エージェントは提案までとし、承認なく台帳に書かない。
- 承認済みの除外は対象ノードの `cases.excluded` に `approved_by` と `approved_at` の両方を記録する。`do_not_port` と `not_built`（理由・代替例・承認つきの `cases.not_built`）も人間だけが決める。定義は `docs/decisions/ledger-schema-draft.md`。
- ケース数は近似でなく実数を数えて `cases` に記録する。
- 完了判定は `python3 ledger/tools/rollup.py --ledger ledger/nodes.yaml --goal <ゴールID>` の終了コードで行う。
- `rust.cases_outside_test_file` や `rust.tests_not_counted` を持つノードでは、主ファイルの各テストに `// 見出し: ケース` か節見出し＋`// "ケース"` で原典に一意に結び、`tests_not_counted` は実在する主ファイル関数を 1 本ずつ書く（#463）。

## クレート構成と所有権モデル

- ライブラリ本体の Pekko モジュールは `crates/` のクレートに対応させる。crate の構成（#931）、Port & Adaptor、製品コードと試験の決まりは [coding-rules.ja.md](coding-rules.ja.md) に従う。ルールの正はチェッカー側。
- **Pekko のソースファイルごとのモジュール（#1077）**：Pekko の 1 つのソースファイルから 2 つ以上の公開型を移植するときは、それらの型を、そのファイル名を snake case にしたサブモジュールの末端に置く（例：`FSM.scala` の型は `fsm.rs` を入口にした `fsm/` の下に置く）。公開型を 1 つだけ移植するソースファイルは、パッケージのモジュールの末端に置く。置き方はそのファイルの最初の型を移植するときに決める。これで、パッケージは `tools/syn-check` の `package-cohesion` の上限に収まる（[tools/syn-check/README.md](../../tools/syn-check/README.md#package-cohesion-と-cohesionlock)）。
- **所有権モデル（accepted）**：
  - 既定は executor の単独所有＋ハンドル型。`ActorRef` の等しさとハッシュは id と世代で決まる。複数スレッドの dispatcher では配送ごとの登録表ロックを避けるため送り先に `Arc<Mailbox>` を持ってよい（上限はセルアクター 1 件につき 1 個、スケジュール予約ごとに 1 回だけクローンし、処理メッセージごとにはクローンしない）。`Context` は保持させず処理時に `&mut` で貸し出す。
  - `Arc` / `Rc` は共有せざるを得ない場所（制御プレーン、スレッド境界の送信端、`Weak` 戻り辺）に限る。`Rc` はシャード内のみ。メールボックスから dispatcher・system・dead letters への戻り辺は `Weak` または ID を使い（承認済みの例外は 1 つ：プールで動くメールボックスは、閉じるまで `ExecutorLink` で自分の実行器とシステムを強く持つ。2026-12-26、#101）、クローズ時にキューを dead letters へ吐き出して `Envelope` 送信元との循環を切り、終了試験で解放（`Weak::upgrade().is_none()`）を確かめる。
  - 親子・DeathWatch・購読は、共有ポインタではなく所有テーブル／登録表で表す。

## Spec 移植の基準

- 置き場所は検証対象クレートの `tests/` 配下に、ノード 1 件＝ファイル 1 件（actor のテストは `crates/actor/bundle/tests/`）。ファイル冒頭に出典（基準タグとリポジトリ相対パス。例：`Pekko v2.0.0: actor-tests/src/test/...`）をコメントで残す。
- Pekko 側のテスト名・ケース分割に対応が追える命名にする。
- 時間依存（sleep や eventually 等）は実時間待ちにせず、port 越しの仮想時間で書ける形を優先する。実時間待ちが避けられない場合は `FRAKTOR_TEST_TIME_FACTOR` を適用する。
- テストは本番の API を呼び出し、検証したい意味論をテスト内の私有実装で再現しない。

## kernel に足す新しい型

PR が `crates/*/kernel/src/` にテスト以外の型を足すときは、PR 本文で型ごとに次の問いに答える。**その型は、実行時の関心事のどれに依存するか。** 実行時の関心事は次のとおり。

- [ ] 共有する可変状態
- [ ] 内部可変性（`Cell`・`RefCell`・ロック・アトミック）
- [ ] トレイトオブジェクト
- [ ] 時計・乱数・I/O の port
- [ ] アクターや実行ホストのハンドル（`ActorRef`・`ActorContext`）

どれにも依存せず、不変条件か純粋な判定を持つ型は、kernel ではなく `crates/<group>/domain` に Lean 4 の証明と一緒に置く。[ドメインオブジェクトの配置](porting-and-design.ja.md#6-モジュール構造命名境界構造規約)（#3844）

## 等価性レビューの観点

移植したテストと実装を Pekko v2.0.0 原典と突き合わせる際は、原典の `file:line`（設計原則の指摘は [coding-rules.ja.md](coding-rules.ja.md) の該当ルール）を根拠に次の 4 観点を確認する。

1. **移植の忠実さ**：ケースの取りこぼしがないこと（数えた実数との一致）、アサーションの削除・緩和や待機条件の丸めがないこと、原典が厳密検証する箇所を近似にしていないこと。
2. **振る舞いの互換**：API の形・意味論・エラーや境界条件（空・最大値・あふれ）の扱いが原典と一致すること。
3. **テスト合わせの禁止**：テストを通すためのハードコードや特定ケースだけの分岐、原典に無い無断の独自仕様がないこと。
4. **設計原則（rich-domain-model / domain-primitive）**：ドメイン型が公開フィールドだけのデータ袋にならず、生成時検証と振る舞いを型の `impl` に持っていること（[coding-rules.ja.md](coding-rules.ja.md)）。
