# 試験・Spec 移植・Quint / MBT・シフトレフト

[English](testing-and-verification.md) | 日本語

原典 Spec の移植、台帳の数え方、Quint と MBT、バグのシフトレフト、ライセンス帰属に関する開発規約をまとめる。

## 1. 原典 Spec 移植で落ちるケースと `#[ignore]`

- 原典の Spec が同じインスタンスを再利用する場合は、Rust の試験でも同じインスタンスを使う。たとえば、同じストリームの設計図を複数回実体化する試験では、設計図を毎回作り直すと再利用の可否を検証できない。再利用できない場合は、原典のケースと差を issue に記録する。[ストリームの設計図の再利用](../design/issue-2504-stream-blueprint-reuse.ja.md)
- 原典の Spec を移植して落ちるケースは、対応する `bug` issue を起票し、`#[ignore = "<開いている bug の issue の URL>"]` を付けて `main` に入れてよい。
- 理由の無い `#[ignore]`（`cfg_attr` 内の `ignore` を含む）は付けない（`scripts/check_ignored_tests.py` で機械検査される）。
- その `bug` を直す PR は、**同じ PR 内で**該当の `#[ignore]` を外す（CI の `Ignored tests name no issue this PR closes` で機械検査される）。
- 足す `#[ignore]` の理由が issue を名指しするなら、その issue は開いているものにする。PR の作成からマージまでの間にその issue が閉じたら、同じ検査が PR と merge_group で落とす（差分が足した ignore だけを見る。#1923）。issue を名指ししない理由（`requires quint CLI on PATH` など）は、この検査の対象外。
- 台帳上、`#[ignore]` の残るケースは移植済みに数えない。
  - 出どころ：オーナー（2026-12-06「pekkoのspecを写す。ignoreで。」）、オーナー（2026-12-06、#1557）

### 実時間を待つ試験には時間倍率を適用する

`thread::sleep`、`expect_no_message_within`、`try_await_result` などの実時間の待機とタイムアウトには、`TestKitSettings::dilated` などで `FRAKTOR_TEST_TIME_FACTOR` を適用する。呼び出す API が内部で倍率を適用する引数はその API に任せる。`Duration::ZERO` と仮想時計の前進は倍率適用の対象外。

時間に依存する試験を変更した場合や試験を高速化した場合は、`FRAKTOR_TEST_TIME_FACTOR=2.0` でも変更した試験が安定して通ることを確認する。fast gates の [時間倍率の検査](../../scripts/check_test_time_factor.py) は、倍率が適用されない待機に生の `Duration` を渡す箇所を検出する。

本リポジトリのローカル検証および CI における保証範囲は `1.0`〜`3.0` とする（既定 `1.0`、ローカル検証 `2.0`、CI `3.0`、#100）。

- **`1.0` 未満は CI 保証対象外**：`1.0` 未満の値はタイマーホイールの tick（10 ms）やスケジューリング遅延より待機時間を縮めるため、本リポジトリの時間に依存する試験では成功を保証しない。
- **Pekko 準拠の検証**：環境変数 `FRAKTOR_TEST_TIME_FACTOR` および API での明示指定（`TestTimeFactor::new`・`TestKitSettings::with_time_factor`）はいずれも原典 Apache Pekko v2.0.0（`TestKitExtension.scala:35-37`、`TestKitSettings.scala:69-71`）と同様に有限の正値（`> 0.0`、`1.0` 未満を含む）をそのまま受理し、非正値（`0`・負数）・非有限値（`NaN`・無限大）・不正文字列は panic で拒否する。
- **上限と `Duration` オーバーフロー**：`3.0` を超える有限値も乗算自体は行うが、試験スイート全体の完走は保証外とする。`dilated` の乗算結果が `Duration::MAX` を超える場合（例：`1e300` や `Duration::MAX` の乗算）は panic させず `Duration::MAX` に飽和する。

### スケジューラを手動で駆動する試験

実システムの配送を調べるときは、試験で進められる `fraktor_actor_port::Clock` を `ActorSystem::set_clock` で設定し、`ActorSystem::scheduler()` に仕事を登録する。時計を期限より先に進めてから、`run_one` または `run_until_idle` で系を駆動する。この系のタイマーホイールはスレッドが動かさないので、次にいつ駆動しても、遅延は登録の呼び出しから数える。

たとえば tick が 10 ms の系では、時刻 0 ms に `schedule_once_message` で 50 ms 後の配送を登録する。設定した時計を 60 ms に進めて `run_until_idle` を呼ぶとメッセージが届く。期限は tick に切り上がるので、時計は遅延より 1 tick 多く進める。時計の設定、登録、駆動のコードは `ControlledClock` と `World` を参照。[手で駆動する系の試験](../../crates/actor/bundle/tests/hand_driven_timing_test.rs)

ホイールをスレッドが動かす系と、系に属さない `LightArrayRevolverScheduler` では、Pekko と同じく、登録の呼び出しは仕事を待ち行列に入れるだけになる。遅延は、仕事を待ち行列から取り出す step で数え始める。

コールバックを単独で試すときは、テストキットの `ManualScheduler::new()` で独立したスケジューラを作る。そのインスタンスの `schedule_once` にコールバックを登録すると、その時計の登録時刻から遅延を数える。同じインスタンスの `time_passes` は、自分の時計を進め、その間に期限を迎えた登録済みのコールバックを呼び出し中に実行する。

## 2. 台帳の数え方

- **2 段の数え方**：
  - **ケース数（ケース単位）**：原典との差を観測するケースと `#[ignore]` の残るケースだけを、移植済みのケースに数えない。
  - **ノードの `green`（ノード単位）**：差を観測するケースか `#[ignore]` の残るケースが 1 件でもあるノード、および対象機能そのものに一時的なずれがあるノードは `green` にしない。
  - 出どころ：オーナー（2026-12-06、#1609・`docs/pekko-differences/README.ja.md`）
- **部品か系か**：
  - 原典が部品だけで動かすケースは、移植も部品だけで動かしていれば数える。
  - 原典がアクターシステム・実トランスポート・実スケジューラを通すケースは、移植もそこを通るときだけ数える。その部分の仕事を試験が手で行うもの（例：ハンドシェイクのメッセージを一方から他方へ運ぶ、タイマーのコールバックを呼ぶ）は、通ったことにならない。動いている系のスケジューラの後ろに仮想の時計を置くのはよい。
  - 「その部分」は、ケースが振る舞いを確かめている部分を指す。部品が自分で持つタイマーは部品の一部である。原典が部品だけで動かすケースでは、試験がそのタイマーを発火させても、仮想の時計を進めてもよい。動いている系に属する部品を確かめるケースでは、系が「その部分」に当たる。
  - 試験が手で回す系（`run_until_idle`）も、この規則では系とみなす。どのスレッドで動かすかは、下の「複数スレッドの系での再生」が定める。
  - 新しい移植と変更する移植に適用し、既存の移植では見つけたときに直す。
  - 出どころ：Pekko の実行モデルと意味論を保つというオーナーの決定（2026-12-23）から導いた。
- **`kind: fixture` の基準**：
  - 原典 v2.0.0 でケースが 0 件、かつ他テストが継承するだけの土台（基底クラス・trait・ヘルパ）のノードは `kind: fixture` として分母から外す対象となる（TCK、テスト記述があるもの、CompileOnly・文書・Java API には適用しない）。
  - 合格率の分母が変わるため、ノードを `kind: fixture` に変更する前に人間の承認を得る（[docs/decisions/ledger-schema-draft.ja.md](../decisions/ledger-schema-draft.ja.md)）。1 件ずつ確認して根拠を PR に書く。
  - 出どころ：オーナー承認（2026-11-25、オーナー承認）、`docs/decisions/ledger-schema-draft.md`

## 3. Quint と MBT

MBT のレイヤ別定義基準（案 B）・成立条件・`mbt-replays/*.json` 拡張スキーマ・構造品質厳守ゲートの正本は [docs/design/mbt-definition-and-gate.ja.md](../design/mbt-definition-and-gate.ja.md) とする。構造・運用詳細は [coding-rules.ja.md](coding-rules.ja.md)および [docs/design/issue-1341-registry-split.ja.md](../design/issue-1341-registry-split.ja.md) を参照する。

- **バグ修正時の MBT 徹底**：
  - 状態遷移・順序・ロック・再入・並行に関わる修正や移植では、既存の `crates/*/specs/*.qnt` へ追記するか新規作成し、Rust の再生（`*_mbt_test` または fixture 再生）と負の対照（修正前の振る舞いを表す壊した版を Rust の再生が退けること）を同じ PR に入れる。
  - 出どころ：オーナー（2026-12-04「バグ修正作業でもmbt徹底してください」「バグ修正したところはmbtも追加してほしい」）
- **`.qnt` と MBT は 1:1**：
  - 実行可能な `.qnt` は、対応する Rust の MBT 再生と 1 対 1 で接続する。仕様のライブラリや検証ツールの入力は、上記の定義基準に従う。
  - 出どころ：オーナー（2026-12-03「qntファイル分のmbtがすべてないとダメ」、2026-12-04「qntファイルとmbtは1:1にしてください」）
- **複数スレッドの系での再生**：
  - ディスパッチャが仕事を始めることに頼る振る舞い（例：メッセージが届いた後にメールボックスがスケジュールされること）では、少なくとも 1 本の再生を複数スレッドの系で行い、手で系を回さない（`run_until_idle`・`run_one` を呼ばない）。手で回すと、本番では誰もスケジュールしない仕事まで動くので、起こし忘れが見えない。
  - この再生は、仮想時間の再生に加えて行う。`no_std` の kernel では、スレッドを用意する adaptor か bundle の crate の試験（`crates/actor/adaptor-std/tests/` や `crates/actor/bundle/tests/` など）に置く。
  - 新しい再生と、変更で手を入れる再生に適用する。既存の再生を一斉に直す必要はない。
  - 出どころ：Pekko の実行モデルと意味論を保つというオーナーの決定（2026-12-23）から導いた。
- **`.qnt` の執筆原則**：
  - Pekko v2.0.0 のテストと文書が約束する振る舞いを Quint に記述する。状態遷移や順序を持たない振る舞いを修正・追加する場合も、対応する値や判定を `.qnt` に記述する。
  - 原典のケースと Quint の対応は、領域の `specs/requirements/<領域>/links.yaml` で記録する。原典のケースは `ledger/nodes.yaml` のノード ID とケース名で指定する。ケース除外や環境差で範囲から外す場合は、理由と承認の根拠を記録する。
  - Pekko 互換の振る舞いを表す `.qnt` の作成・更新は、原則として Pekko v2.0.0 原典のコードとテストのみを読んで書く（実装側の癖を仕様に持ち込まない）。
  - ただし、Pekko に対応物が無い Rust 固有の経路（例：`crates/actor/adaptor-tokio/specs/interface/tokio_tick_shutdown_contract.qnt` の Tokio worker 上の Future drop）や、並行・再試行の不具合修正で失敗経路を既存 `.qnt` に追加する場合は、対象の Rust 実装の経路を確認してモデル化してよい。そのうち原典に無い固有経路である場合に限り、原典に無い固有経路である旨を `.qnt` のコメントおよび PR 本文（または設計文書）に明記する。
  - 新しく作る `.qnt` と変更する `.qnt` の冒頭に、対応する Pekko v2.0.0 のファイルと行、意図して変えた点とその理由を書く。仕様の全体または一部について Pekko に対応物が無ければ、そのことを書く。[原典と意図した違いの書き方](../design/spec-kind.ja.md#11-pekko-のソースと意図した違い)を参照する。
  - 出どころ：開発原則（2026-11-29、オーナー承認 2026-12-01）、`docs/guides/coding-rules.md`。`.qnt` 冒頭の記載はオーナー（2026-12-23）
- **Quint の合格条件（4 点）**：
  - Quint が通ったことだけを合格の根拠にせず、設計文書または PR 本文に次を示す。(a) わざと壊した版（ミュータント）で各不変条件ごとに `[violation]`（反例）を返すこと（不変条件が変異を検出することの証拠。非空虚性が必要な場合は前提の到達可能性を別途確認する）、(b) 各 action が実行の中で 1 回以上起きること、(c) 状態・action と本番コードの関数・状態の対応表、(d) 検査の規模（上限と除外・見られない範囲）。
  - 出どころ：オーナー注意（2026-11-28）、オーナー承認（2026-12-01）
- **負の対照の照合**：
  - 負の対照（修正前の振る舞いを表す変異）は、変異ごとに最初に食い違う action とその差を名指して照合する。「どこかで失敗した」だけでは退けたとみなさない。
  - 出どころ：開発規約（#980、`docs/guides/coding-rules.md`）
- **MBT 対象外・MBT 証拠の PR 本文表記**：
  - PR が閉じる `bug` issue ごとに英語で 1 行記載する。MBT がある場合は `MBT #N: <target ID, run, or test name>`、文面・値だけの直しで状態を持たない場合（#877 の C 区分）は `MBT Exempt #N: <reason>` と書き、通常の回帰試験を入れる。
  - 出どころ：CI 規約（#877、`.github/workflows/bug-pr-mbt.yml`）
- **登録は 1 件 1 ファイル**：
  - 新しい登録は `ledger/mbt-targets/<ID>.json`・`mbt-replays/<再生 ID>.json`・`quint-verify/<.qnt 名>.json` に 1 件 1 ファイルで追加する。まとめたファイル（`mbt-targets.json` 等）は廃止済み（#1417）であり追記しない。
  - 出どころ：設計・実装（2026-12-06、#1341・#1417・#1458、`docs/design/issue-1341-registry-split.md`）
- **新規 MBT 再生の `quint-connect` 標準化（#2158）**：
  - 後方互換シムや無言の既得権凍結（サイレントな grandfathering）は禁止する。既存 fixture の消化中にやむを得ず残す一時的な後方互換・凍結機構（`mbt-replays/frozen-fixtures.lock` など）は、負債が埋没しないよう `tools/syn-check` と同じく毎回の実行で項目ごとの `warning[...]` 診断と GitHub Actions の `::warning::` アノテーションを継続出力し、残件が 0 になった時点で必ず削除する。
  - `mbt-replays/*.json` に新規追加する MBT 登録は、静的な JSON fixture を事前コミットするのではなく `"mode": "quint-connect"`（試験実行時の仕様駆動 ITF トレース生成・再生）を使う。
  - 既存の `"mode": "fixture"` 登録は `mbt-replays/frozen-fixtures.lock` に厳密非増加で一時凍結し、変更時移行（migrate-on-touch）を適用する。凍結中の fixture JSON または凍結登録の意味フィールド（`spec`・`test`・`mode`・`fixture`/`fixtures`・`generator`）を変更するときは、`"mode": "quint-connect"` へ移行して `frozen-fixtures.lock` から削除するか、承認済み例外として明示登録する。残件があるあいだ `xtask mbt-replay-policy` は毎回の通過時に凍結行ごとの `warning[legacy-fixture-compat]` と GitHub Actions の `::warning::` を出力し、0 件になった後もファイルが残っていれば削除されるまで `warning[empty-legacy-compat-lock]` を出し続ける。
  - `frozen-fixtures.lock` 外で許可する例外は `fixture_exception_kind` が `simulation`・`cli-replay`・`negative-control` のいずれかに限られ、空でない 1 行の `fixture_exception_reason`・リポジトリ内に実在する再生成ツール `generator`・[docs/verification/mbt-fixture-exceptions.ja.md](../verification/mbt-fixture-exceptions.ja.md)（および機械照合対象の英語版 `docs/verification/mbt-fixture-exceptions.md`）との 1 対 1 一致を必須とする。毎回の差分で `xtask mbt-replay-policy` が強制する。
- `scripts/quint_run_fixtures.py` を使う凍結済みまたは承認済み例外の fixture 仕様は、`scripts/quint_fixtures/<name>.py` に仕様ごとに `FIXTURE` を 1 つ定義し（アクターの既定パスは `actor_fixture`、別パスは `Fixture(spec=..., out=..., ...)`）、`python3 scripts/quint_run_fixtures.py <name>`（照合時は `--check`）で再生成する。
- **変異テスト（`cargo-mutants`）の位置づけ**：
  - `cargo-mutants` と `.qnt` の壊した版・手書きの変異は目的に応じて使い分ける。`cargo-mutants` は重いため必須 CI には入れず、PR では差分のみ、全体は手動または定時で実行する。
  - 出どころ：オーナー（2026-12-05、#1007・#1016）

### 観測可能な境界で並行処理を照合する

製品コードを変えずに途中の状態で停止できない並行プリミティブは、実物を駆動し、観測できる境界ごとに照合する。たとえばスレッド間の通知では、途中の atomic 操作で停止させるための型引数を足さず、実物の待ちや完了を観測する。[PR #2443](https://github.com/fraktor-io/fraktor-rs/pull/2443)

- PR 本文と試験コメントに、すべての run の各段を、そこで止めて照合できる段、次に観測できる段とまとめて照合する段、実物では起こせない段に分けて示す。再生から外す run には理由と、`quint test` や Apalache で検証する範囲を書く。
- 固定時間の sleep は実際の到達を確認できる同期や観測に置き換える。修正前の実装や変異した実装を使い、最初に食い違った段と状態を記録する。
- 通常どおり `mbt-replays/` と `ledger/mbt-targets/` に登録する。この方法は自前の並行モデルの照合に使う。Pekko のケースを除外する場合は、[移植時の除外基準](porting-and-design.ja.md#4-javascala-固有ケースの除外基準)に従う。

### `quint-connect` の壊した仕様はすべての実行例で判定する

`quint-connect` 0.1.2 は、機械によって変わる順番で実行例を再生し、最初の食い違いで止まる。負の対照の合否が、どの実行例で止まったかに左右されてはならない（#2311、#2323）。

- **原因**：Quint は実行例ごとに 1 つの ITF ファイルを一時ディレクトリへ書く。`src/trace/iter.rs` はそれを並べ替えず、`std::fs::read_dir` が返す順に読む。`src/runner/mod.rs` の `run_test` は、一致しない段や状態が最初に見つかった時点で戻る。順番を決めるのはファイルシステムである。同じ種ならどの機械でも同じ実行例ができるが、最初の食い違いが出る実行例は機械で変わりうる。
- **影響**：正しい仕様の合否は変わらない。すべての実行例が一致したときだけ通るからである。壊した仕様の合否は、試験が最初の食い違いだけを見ていて、実行例ごとに食い違い方が違うときに変わる。
- **負の対照は次のどちらかの形にする**：
  - **すべての実行例を再生する。** 実行例ごとに最初の食い違いを記録して次の実行例へ進み、全部を、受け入れる食い違いごとに理由を書いた一覧と比べる。一覧に無い食い違いと、一度も食い違わない壊した仕様は失敗にする。手本は [replay.rs](../../crates/edge/kernel/tests/edge_kernel/replay.rs)。壊した規則を乱数の実行例で見つけたいとき、または規則の破れ方が何通りもあるときに選ぶ。
  - **名前つきの `run` を 1 本ずつ再生する。** `TestConfig` に `max_samples: Some(1)` を指定し、実行例を 1 つにする。短い決まった手順で、壊した規則がただ 1 通りに現れるときに選ぶ。
- **残る制約**：再生が落ちたとき、最初に報告される実行例は機械で変わりうる。正しい仕様でも同じである。原因を決める前に、すべての実行例の結果を見る。

### キャッシュした ITF トレースを手元にそろえる

キャッシュを使う再生（`FRAKTOR_MBT_MODE=cache`）は `itf-cache/traces/` を読む。各トレースの SHA-256 は `itf-cache/manifests/` に記録してある。次のコマンドは `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- itf-cache <コマンド>` で実行する。すべてのオプションは「[ITF トレースのキャッシュ](../../tools/xtask/README.ja.md#itf-トレースのキャッシュ)」にある。

- **トレースが足りない**：`fetch` を実行する。認証情報がなければ公開ミラーから取る。どの取得元にもないトレースを Quint で作るなら `--generate-missing` を、何も送信しないなら `--offline` を付ける。
- **`[HASH_MISMATCH]` が出た**：手元のトレースか取得したトレースが、記録したものと違う。コマンドは代わりのファイルを書いていない。通すためにハッシュを書き換えてはならない。仕様を変えたのなら `generate` で項目を作り直す。そうでなければ手元のファイルを消して `fetch` を実行する。
- **仕様を書き換えた変異を加える**：`generate --mutant-edits <json-path> <entry-id>` を実行する。書き換えは項目の `mutant_edits` に残るので、仕様を手で直さなくても同じトレースを作れる。`--mutant-spec` は、文字列の置き換えでは表せない変異だけに使う。
- **トレースが大きい**：`size-cap` は 1 MiB を超えるトレースを失敗にする。段数か標本数を減らして小さくする。新しいトレースの行は一覧に加えられない。

### Quint の目安と CI の打ち切りを確認する

- `quint-verify/<仕様名>.json` の `timeout_sec` は 1 仕様の執筆時の目安で、未指定なら 60 秒。シャードで実行する検証は目安の 80%（既定では 48 秒）を超えると警告し、120 秒と登録値の大きいほうで打ち切る。Full は `full_max_steps` と `full_timeout_sec` を使い、未指定時は `max_steps` と `timeout_sec` に戻る。Full の警告は打ち切り時間の半分を超えたときに出る。[Quint Verify](../../.github/workflows/quint-verify.yml)・[時間の警告の定義](../../scripts/quint_time_margin.py)
- 変更した仕様は CI の Full と同じ段数で確認し、段数と実行環境を所要時間と一緒に記録する。所要の変化を見るときは、同じ環境・条件で変更前後を交互に実行して比較する。
- 新しい不変条件が割り当てられた時間に収まらなければ、状態や量化の範囲を小さくするか、仕様を分ける。その条件を追加するために打ち切り時間を延ばさない。既存の検証漏れを今回補えない場合は、対応する要求を残し、`links.yaml` の GAP をその不足を追う issue に結ぶ。
- 代入の右辺の論理式は `x' = (a or b)` のように括弧で囲む。正しい仕様の `[ok]` と、負の対照が狙った不変条件で出す `[violation]` を出力で確認する。[優先順位と終了コードの注意点](../verification/spec-ambiguities-and-pitfalls.ja.md#quint-の代入では右辺の論理式を括弧で囲む)

### Quint の仕様のレビューで確かめること

確かめることは、仕様の `// spec-kind:` の行で決まる。もとになる規則は[仕様の種別](../design/spec-kind.ja.md)にある。

API の仕様（`interface`）：

1. 冒頭に書いた Pekko の行は、それぞれの約束を裏づけているか。先に `*Spec` の試験の行を見る。
2. 変更は、約束を弱めたり消したりしていないか。前の約束が間違っていたことは、Pekko のどの行で分かるか。
3. 再生は何を除いているか。その理由は何か。「fraktor が違うから」は理由にならない。
4. `CAUTION` に書いた承認は、オーナーがその違いについて出したものか。`xtask qnt-spec-lint` が検査するのは、`docs/pekko-differences/` の項目にその issue と日付があることだけである。

内部の仕様（`boundary`・`impl`）：

1. 従う Pekko のファイルと行を書いているか。Pekko にない構造は、作る前にオーナーに相談する。
2. 各ステップは、そこで実際に起きることを契約に伝えているか。
3. `quint test` で再生する正の run は、どれも `.expect(... invariant)` で終わっているか。

新しい仕様を、理由を書いて一覧に載せるとき：その理由は[設計で認めた場合](../design/spec-kind.ja.md#51-新しい仕様を一覧に載せてよい場合)に当たるか。認めるのは、緊急のバグ修正、開いている別の PR が変えている契約、契約を結ぶと制限時間に収まらない `quint verify`、一覧にある仕様の移動（`moved from <前のパス>`）の 4 つである。「契約がまだない」は理由にならない。契約は同じ PR で書ける。424 行のモデル `router_deadline_booking.qnt` で試したとき、契約は 67 行で書けた。

出どころ：オーナー（2026-12-24）

## 4. バグのシフトレフト

分類・型・検査の詳細は [シフトレフトの定義](../design/bug-shift-left.md) と [ルールと強制手段の対応表](../../AGENTS.ja.md#ルールと強制手段の対応表)を参照する。

### `bug` と `enhancement` の分類境界

`bug` ラベルおよび 4.1 節のシフトレフト還流を適用するのは、次の 2 種類に限る。

1. **製品クレート（`crates/*`）の欠陥**：公開挙動・不変条件・メモリ／並行安全性・Apache Pekko v2.0.0 互換性に影響するもの。
2. **実際の運用・CI・公開成果物の障害**：`main` CI の破損、失敗時の無言グリーン、必須チェックの誤通過、公開文書やバッジの破損。

次の作業には `bug` ではなく `enhancement`（必要に応じて `ci`・`area:formal-verification`・`security` を併用）を使う。

1. **内部チェッカー／リンターの堅牢化**：現在の CI やリポジトリ運用で発生していない理論上の構文エッジケースや仮説的な回避策に対する `tools/xtask`・`tools/syn-check`・ワークフロー静的パーサの強化。
2. **移植・移行サブタスクおよび分割作業**：Python から Rust の `xtask` への移行、ファイル改名負債の消化、リファクタ分割など。親 Issue が `bug` であっても、移行・リファクタ・堅牢化の子 Issue へ `bug` ラベルを機械的に継承しない。

### `bug` Issue のシフトレフト手順

- Quint で表す振る舞いの不具合を起票するときは、同じ失敗を起こす変異を対象の `.qnt` で試し、結果を issue に書く。不変条件が破れなかった場合や対応する仕様がない場合は、仕様の不足を受け入れ条件に加える。修正では、該当する不変条件が失敗を検出する負の対照を残す。
- 文面・値だけの修正で状態遷移や判定ロジックを持たない場合は 4 分類の対象外とし、通常の回帰試験で確かめる。Quint と Lean の範囲外にある不具合は 4.1 節の原則 3 に従って検証する。`unsafe` 同期層の不具合には Miri を使う。
- `bug` issue を閉じる PR では、そのバグをいちばん早く捕まえられた段（`設計`／`Spec`／`Quint`／`静的検査`／`試験の強さ`／`レビュー`／`CI・運用`）と、その段に足す検査を検討し、同じ PR に入れるか別 issue に切り出す（直して終わりにしない）。
- 不具合を直すときは、同じ原因を持つほかの入口を一度探し、調べた範囲を PR 本文に書く。出どころ：Pekko との比較（2026-12-23）。
- PR 本文に見出し `## Shift-Left Analysis` を英語で置く（PR 本文はすべて英語で書く）。閉じる bug ごとに、`Stage #N:` の行には次のいずれかの段を 1 つだけ書く：`Design`、`Spec`、`Quint`、`Static Analysis`、`Test Strength`、`Review`、`CI/Ops`。別の行に、`Added check #N:` と PR 差分のファイルパス（バッククォートで囲む）か別 issue 番号を書く。検査を追加しない場合は `Reason not added #N:` に理由を書く。[PR 本文の検査](../../scripts/bug_pr_shift_left.py)
  - 出どころ：オーナー（2026-12-06「バグはその問題だけに閉じるのではなく、シフトレフトすることで未然に防げなかったのかを考えてください」）

## 4.1. バグから Quint・Lean 4・MBT・静的検査へ還流する 3 原則

バグ修正の知見を単発のテスト追加で終わらせず、仕様・証明・実経路テスト・静的検査へ還流するための 3 原則を定める。この原則は 4 節の基準で `bug` に分類される Issue にのみ適用し、`enhancement`（チェッカー堅牢化・移行・リファクタ）に対して 4.1 節の連鎖的な子 Issue を発生させない。

### 原則 1：網を逃れた原因の 4 分類と同一 PR 還流

バグを修正する PR 本文と作業報告には、既存の検証網をすり抜けた原因を次の 4 類で分類して記載する。

| 分類 | 網を逃れた原因 | 修正 PR での還流先 |
|---|---|---|
| ① | 仕様の中間状態・異常遷移の抜け | 対象 `.qnt` の状態・遷移・不変条件を拡張し、負の対照を追加する |
| ② | 純粋判定がロック・手続きコードに埋まっていた、または分離済み純粋関数の Lean 証明が不足していた | 未分離なら `*-domain` クレートへ切り出し、境界条件を含む定理を Lean 4 で証明する |
| ③ | MBT がモックや内部ヘルパを呼び出し、本番公開 API・実ランタイム配線を通っていなかった | 本番公開 API・実ランタイム配線を通る実経路 MBT へ置き換える |
| ④ | Quint・Lean の外（実スレッド割り込み・ロック順序・メモリオーダリング・`unsafe`） | 原則 3 のとおり `tools/syn-check` または Miri 検査へ落とし込む |

①〜③に当たる場合は、単発の回帰テストを追加するだけでは完了とせず、同一 PR 内でその分類に対応する還流先（上の表の該当行）まで実施する。なお、文面・表示・値だけの修正で状態遷移や判定ロジックを持たない場合（3 節の `MBT 対象外`・`#877` の C 区分）は 4 分類の対象外とし、その旨と通常の回帰テスト（原典 Spec との照合）を記載する。

### 原則 2：`.qnt` 作成・更新時の Rust 固有異常遷移 3 観点チェックリスト

Actor・Executor・Stream などの `.qnt` を新規作成・更新するときは、正常系に加えて次の 3 観点を点検し、該当する異常遷移と不変条件を仕様と負の対照へ組み込む。

1. `pop` 後から完了前までの中間状態（`in-flight` / `deferred callback`）
2. キュー投入後の未実行 `Drop`（shutdown・cancel・panic による破棄）
3. コールバック内の再入（re-entry）

原典 Pekko に無い Rust 固有の経路を足すときは、3 節の執筆原則どおり `.qnt` のコメントと PR 本文へその旨を明記する。

### 原則 3：Quint・Lean の外（④）の受け皿

④に当たる不具合は、本体クレートの外部クレート依存を増やさずに（`loom` 等の新規追加は行わない）、次の 2 経路へ落とし込む。

- ロック保持中の `Drop` や危険な再入パターン：`tools/syn-check` の静的禁止則へ追加する。
- `unsafe` 同期層（`lock_cell` 等）：Miri 検査へ落とし込む。

- 出どころ：オーナー直接承認（2026-12-10 10:37 JST、#2254）

## 4.2. 内部検査ツールの設計原則

内部検証ツール（`tools/xtask`・`tools/syn-check`・`tools/xtask/workflows-domain`）は浅く決定的で保守負荷の低い構造に保ち、チェッカー保守が製品クレートの開発を圧迫しないようにする。

- **生の `syn` AST 上で `rustc` を再実装しない（`#1982`）**：
  - **避けるパターン**：`tools/xtask` や `tools/syn-check` の中で、生の `syn` AST に対して Rust の名前解決・glob import（`use foo::*`）・マクロ展開・`cfg`/`cfg_attr` 評価・式を跨ぐデータフロー解析を再現する実装（`tools/xtask/xtask/src/trace_read*` など）。
  - **守る構造**：実行された試験が出力するランタイム観測・構造化証跡を優先するか、静的検査が局所的な構文チェックで完結する単一の固定ハーネス規約を採用する。
- **ステップ全文ダイジェストではなく構造不変条件でワークフローを検査する（`#1983`）**：
  - **避けるパターン**：`tools/xtask/workflows-domain` に新規のステップ全文 YAML SHA-256 ダイジェスト（`tools/xtask/workflows-domain/src/contract.rs` のような固定）や、GitHub Actions 式・シェルの完全エミュレータを追加する実装。
  - **守る構造**：構造不変条件（必須ゲートの配線、`!cancelled()` / `always()` の伝播、Action SHA 固定、`pull_request_target` と `actions/checkout` の併用禁止）を検査し、ワークフロー YAML 自体は固定エントリポイントのスクリプトや `xtask` コマンドを呼び出す薄い構成に保つ。

## 4.5. 形式検証で未然に防いだ不具合件数（N/M）の記録と集計

定義・スキーマ・除外基準の正本は [docs/design/formal-verification-catches.md](../design/formal-verification-catches.md) にある。

- **記録単位**：並行 PR で競合しないよう、`ledger/formal-verification-catches/<id>.json` に 1 件 1 ファイルで記録する（単一ファイルへの追記は禁止）。意図的な負の対照テスト（`is_negative_control: true`）・タイムアウト・ランナー障害・単なる構文整形ミスは `N`・`M` のいずれにも混ぜない。
- **記録のタイミング**：開発中（`dev`）・PR CI（`ci-pr`）・マージキュー（`ci-merge-group`）で形式検証（`quint-test` / `quint-run` / `quint-verify` / `mbt` / `lean`）が実欠陥を捕捉したとき、およびマージ後に欠陥が発覚したとき（`post-merge`、`prevented_before_merge: false`）に、一次証拠（コミット SHA・CI run/job URL・再現コマンド・テスト名等）付きで追加する。
- **検証・集計・候補抽出コマンド**：
  - スキーマ検証（`scripts/check_fast_gates.sh` 連動）：`uv run python3 scripts/formal_verification_catches.py check`
  - 定期報告・PR 添付用の `N/M` 集計：`uv run python3 scripts/formal_verification_catches.py report --format markdown`（機械処理は `--format json`、期間指定は `--since YYYY-MM-DD --until YYYY-MM-DD`）
  - CI 失敗 run からの候補抽出：`uv run python3 scripts/formal_verification_catches.py extract-candidates --repo fraktor-io/fraktor-rs --limit 30 --format markdown`
  - 出どころ：オーナー直接指示（2026-12-09 09:15 JST、#2155）

## 5. ライセンスヘッダーと原典の帰属

- 新しい `crates/**/*.rs` には `Apache-2.0` の SPDX ヘッダーを付ける。Pekko の原典を参照するファイルは `uv run python3 tools/license-headers/license_headers.py --apply --kind pekko --source <原典パス> <path>` で付け、原典を参照しない自作ファイルは `docs/design/original-apache.tsv` に行を足して `--kind original-apache <path>` で付ける。`--source` の無い `--kind pekko` は、Pekko の根拠が無いファイルを拒否する（#4168）。`MIT` を含む式は書かない。
- `docs/design/issue-206-file-origin.tsv` は PR ごとに作り直さない・書き足さない（競合時は `main` 側を採る）。変えた `.rs` の原典帰属は fast gates の `tools/license-headers/check_changed_origins.py` が `base` と比較して検査する。
- 原典の帰属表示は消さない・替えない。
- push 前に `uv run python3 tools/license-headers/license_headers.py --check --manifest docs/design/issue-206-file-origin.tsv` を通す。
  - 出どころ：オーナー裁定・CI 導入（2026-12-06、#1316、`AGENTS.md`）
