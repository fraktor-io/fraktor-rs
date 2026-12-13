# #225　別ファイルに移したケースを台帳と実行結果で照合する

対象は main `3204849`。CI は台帳の記載とファイルを照合し、TAKT は別ファイルのテストを実行した証拠を確かめる。主ファイルで数えないテストは理由とともに名指しし、既存13ノードの記録も同じ PR で整える。

## PR #223 が定めた契約と現在の動作

内部 API を呼ぶ移植テストは、クレート内の `src/**/*_test.rs` に置ける。各要素は原典の「見出し: ケース名」と移植先パスの組で、欄の省略は空配列と同じ。原典のケース名はテストの直前にコメントする。ported と passing は主ファイルと別ファイルの合計である。現行仕様はこの例外を含むノードの already_green による自動記録を禁じている。[PR #223](https://github.com/fraktor-io/fraktor-rs/pull/223)・[台帳仕様47、242–249行](../decisions/ledger-schema-draft.md)・[移植規約](../../.takt/facets/knowledge/fraktor-porting-rules.md)

- `ledger/tools/pekko_baseline.py:248–251` の cmd_check_ledger は check_nodes（186行、基準タグ）と check_lineage（216行、退役と引き継ぎ）を呼ぶ。YAML に欄が残ってもどちらも参照しない。issue で6例とも終了値0だったのはこの入口と relocate_nodes、report_ledger_1to1 の計3本である。[issue #225](https://github.com/fraktor-io/fraktor-rs/issues/225)
- `verify_red.py:349–352,385–407` は前の応答から対象を決めて結合テストを1本実行し、_classify（328行）へ渡す。別ファイルの成功数は得られない。FrequencySketch の原典の見出しは count_original_cases（243行）の対応外でもあり、件数の偶然の不一致を自動記録の禁止に使えない。
- `verify_green.py:231–249` はクレート全体を実行する。仕様248行の実行範囲の説明と実装が異なる。クレートの終了値だけでは指定した単体テストが登録され、無視されずに通ったことを確認できない。

## ケースの数え方

次の式を、主ファイルを登録した全ノードに適用する。別ファイルの欄が無ければ長さは0なので、欄そのものの削除も検出できる。

```text
ported = 主ファイルの #[test] 関数の数
       − 主ファイルで数えない関数の数（rust.tests_not_counted）
       ＋ rust.cases_outside_test_file の要素数
       ＋ 主ファイルと異なるファイルにある cases.carried の要素数
```

`rust.tests_not_counted` は省略可能な配列とし、各要素に次の3項目を必須とする。整数やワイルドカードによる一括指定は認めない。

| 欄 | 値と検査 |
|---|---|
| test | 主ファイル内のモジュール相対の関数名。例は `group1_properties::cuts_match_the_flat_model_and_share_the_arrays`。実在する #[test] 関数1個との完全一致を要求する。同じ関数を2回引けない。 |
| kind | `auxiliary`（原典外の補助）、`deferred`（決定により今は数えない）、`split`（同じ原典ケースの2本目以降）。 |
| reason | 人が判断した issue 番号またはリポジトリ内の決定記録と、その判断がこの関数に当たる理由。空欄や「数合わせ」は違反。split は同じ原典ケースと、主ファイルで数える代表関数も記す。一時的な差による deferred は差の一覧の該当する open 行、部分引き継ぎは台帳仕様の該当節を参照する。検査は参照の形式とローカルの決定記録・一時的な差の行の実在を確認し、当該関数を数えない根拠になるかはレビューで確認する。 |

欄の省略と空配列は等価。明示した null、不正な型・種類・未登録の関数名は診断する。抽出には Rust の構文上の属性を使い、字下げした関数も数える。コメントや文字列中の属性表記を数えない。パスは実体を解決して比較する。carried は既存の lineage 検査を通し、rust_test が主ファイルなら加算0、別ファイルなら実在を確認してそのケースを1回足す。主ファイル未登録で carried のみなら既存の部分引き継ぎ規則を適用する。未着手で全件数が未確定の行に 0 の入力を要求しない。主ファイル未登録の outside や tests_not_counted は違反。

確定した件数は非負整数とし、両辺が確定していれば `passing ≤ ported ≤ total`。green は全件数が必須で、全行に `passing = ported` と `total = ported + 承認済み excluded 件数 + 承認済み not_built 件数` を適用する。承認と重複の既存検査を通った要素だけを使う。ported に入らない主ファイルの関数は excluded や not_built に自動で加えない。

## 別ファイルのケースを同定する

`rust.cases_outside_test_file` の各要素は `{case, file, test}`。従来の2要素には同じ PR で test を補う。test はそのファイル内のモジュール相対の関数名。直前コメントとこの名前が同じ #[test] 関数を指すことを確認する。file は crate の src 配下の実在する *_test.rs へのリポジトリ相対パスで、主ファイルとは異なること。crate のライブラリ入口から mod 宣言（インライン mod、通常の外部 mod、実例の #[cfg(test)] #[path = "…"] mod tests; を含む）をたどり、そのファイルに至るテストビルドのモジュール経路を一意に得る。未接続の写し、経路不明、解決後に src 外へ出るパスは拒否する。

1行形式では行頭の字下げ、コメントの `//` と両端の空白を除いた全文が `A must: overflow` と等しいことを求める。説明文や引用符で包んだ1行は対象外。分割形式は同じ関数の直前の連続コメント群に、完全な `under "A must"` と独立した `"overflow"` のケース名行を求める。別関数・空行をまたがない。見出しとケース名を最初の `: ` で分けて両端の空白を除き、文字列の組として比較する。

outside が非空なら、基準 commit のノード ID が指す Scala 原典の見出しとケース宣言をスコープごとに読む。今回扱う文法は `"A" must {` 内の `"overflow" in {`。コメントやヘルパー内の文字列を除き、全ケースを説明できたときだけ台帳の total と照合する。不明な構文や原典欠落では失敗する。同じ見出しと名前を outside 内で重ねず、主ファイルで数えるケース、carried.name、excluded.name、not_built.name とも重ねない。区分の名前が見出しを省いていれば原典の同名候補から一意に解決できる場合だけ採る。主ファイルのケースは直前の完全な組、または実例の節見出し `// --- "FrequencySketch must" ---` と各テストの直前の引用ケース名から照合する。各主テストの帰属が不明なら拒否する。物理的にも同じファイル・関数を二つの outside 要素に使えない。

## 入口ごとの処理（muse）

- **check-ledger** は cmd_check_ledger で現役全行の静的違反を従来のタグ・lineage 診断に加える。終了は正常0、違反1。ノード ID、欄、期待と実測を示す。台帳の読取は重複キーを拒む既存ローダに揃え、verify 系の経路でも同じ入力を拒否する。新しい任意引数 `check-ledger --pekko PATH` は最優先、未指定時は source_root()（PEKKO_ORIGINAL_ROOT、次に ./pekko）。原典照合が必要な行があれば source_tag による commit と作業ツリー検証を一度行う。明示した PATH が不正なら別の場所を探さない。CI は既存の npm ci 後かつ **python tests より前** に tools/pekko-source/prepare_pekko_source.sh を1回実行する。既に新しい aislop があれば同スクリプトの npm ci は省かれる。続く実台帳テストと Pekko baseline ステップは同じ checkout を使う。
- **verify_red.main** は既存の原典確認のあと、cargo と mark_red の前に応答のノードを一意に引き、登録済みの crate・主ファイルとの一致と対象行の静的検査を行う。異常なら classification=`ledger_rejected`。正しくても outside、tests_not_counted、carried のいずれかが非空なら、生の cargo 件数を自動記録に使えないため `manual_verification_required`。どちらも write_result で旧結果を差し替え、stdout に同じ分類・理由を出す。台帳を書かず現行 workflow の最後の when(true) で ABORT。原典の拒否は既存の source_rejected。主ファイル未登録で例外のない新規移植は従来の応答経路で検証する。
- **record_already_green.main** も already_green を記録する直前に最新の対象行と例外欄を再確認する。実行後の追加・破損を見つけたら recorded=false、ledger_rejected=true。workflow の record-already-green にこの場合の ABORT を source_ok の分岐より先に置く。
- **verify_green.main** は resolve_crate の優先順を保つ。保存応答に node があればその1行（ID や crate の不一致は拒否）、台帳の一意な red から選んだときはその1行、明示 --crate または crate しかない応答ではそのクレートの現役登録行すべてを静的に見る。他クレートまで走査して違反を転嫁しない。台帳読取失敗・対象不整合・静的違反の JSON は all_pass=false、ledger_rejected=true。verify_green の workflow はこの値を最初に見て ABORT する。通常のテスト失敗は ledger_rejected=false で develop、全ゲート通過は equivalence-review。
- **verify_green の実行証拠**は上で解決したモジュール経路と test を連結した完全修飾名を使う。cargo test -p <crate> --lib -- --list の test エントリを `::` で分け、モジュール列と関数名の全成分が一致するものを1個だけ要求する。無登録・別モジュール・複数候補は台帳の対応誤りとして ABORT。各該当名に --lib <完全修飾名> -- --exact を実行し、終了0、対象の成功1件、失敗・無視0件を要する。フィルタで外れた他テストは構わない。既存のクレート全体の test、clippy、fmt、syn_checker、aislop もすべて実行結果に残す。

## 固定例（Sonnet）

記録書式と件数規則は本実装と同じ PR で docs/decisions/ledger-schema-draft.md の該当節（242–249行）に反映する。CI が直接呼ぶ ledger/tools/pekko_baseline_test.py、verify_red_test.py、verify_green_test.py に入口テストを置く。記録直前の再検査は verify_red_test.py 内の record_already_green の既存テストに足し、両 workflow の分岐順も検証する。基準 commit が正しい一時原典 S.scala に A must と B must を作り、各見出しに overflow と normal を1件ずつ置く。クレート c の tests/s.rs は各 normal の2関数、src/a_test.rs と src/b_test.rs は各 overflow に対応する a_overflow、b_overflow。lib.rs から両方の mod を宣言する。A のコメントは1行、B は分割形式。台帳は total=ported=passing=4、green、outside には両関数を名前付きで載せる。

| 正常例から1か所ずつ変える（最終行は連動した変更） | check-ledger の診断 |
|---|---|
| A の file を missing_test.rs にする | ファイル欠落 |
| A の要素を3件目として複製 | ケースと関数の重複、2＋3≠4 |
| A の overflow を ghost にする | 原典とコメントの不一致。コメントも ghost に変えた別例では原典だけで拒否 |
| 欄を消す | 2＋0≠4 |
| A の file に主ファイルを書く | 配置違反 |
| 配列を整数2にする | 型違反 |
| 欄を消し ported と passing を2に下げる | green で 2＋0＋0≠total 4 |

7行すべてで check-ledger は1、verify_red は ledger_rejected、verify_green は ledger_rejected=true で ABORT。台帳のバイト列は不変。正しい非空例は順に0、manual_verification_required、2件の --exact が各1件成功し既存ゲートも通れば all_pass=true。通常の already_green 用には別の原典で、見出しなしの `"one" in {` 等4件と主ファイルの対応する4関数を用意する。欄省略と空配列の両方で0、already_green、true。must 見出しのまま全4件を主へ移す対照例は count_original_cases が None なので unexpected_pass。

追加の境界例も独立に固定する。

- outside を null、要素の必須鍵を欠落、A の1行コメントを XA must にする、a_overflow のコメントを別の #[test] に移す、未接続の *_test.rs に関数ごと写して file を差し替える。すべて静的に拒否する。
- A を excluded、not_built、carried、主ファイルに重ねる4例。最後の例は ported と total をともに5にしても原典4件との照合で落ちる。非 green で ported=5、total=4 も拒否する。
- 正常な別ファイル carried 1件なら +1、主ファイルに同居する場合は +0。補助1本の名前・根拠が正しければ −1。未記載、名前重複、対象不在、根拠欠落、数だけの指定では拒否する。
- list に frequency_sketch_… と fast_frequency_sketch_… の両方がある例はそれぞれ自分の1件だけに一致する。未登録、完全名違い、終了0でも成功0件・ignored は失敗。台帳の拒否と cargo 失敗では遷移先も確かめる。
- 同一クレート内の別行だけを壊し、応答の対象行が正常ならノード指定は通り、--crate では拒否する。原典未準備・明示パス誤り・基準 commit 違いは check-ledger が1を返す。重複 YAML キーには既存の拒否を維持する。

## 同じ PR で直す台帳の記録

main の現役1,271行中、主ファイルを登録した78行を対象にした。green の全69行で件数式が成立し、除外・作らない区分が非空の行も既存の承認検査を通った。FrequencySketchSpec は 20＋2＝22。両 outside の test には frequency_sketch_value_test.rs:223 の `frequency_sketch_detect_width_overflow_that_would_have_been_missed_by_int_arithmetic`、fast_frequency_sketch_test.rs:121 の `fast_frequency_sketch_detect_width_overflow_that_would_have_been_missed_by_int_arithmetic` をそれぞれ記す。数値は変わらない。下表の「差引」は実装時に1関数ずつ tests_not_counted に登録する内訳である。省略した関数の範囲は main 3204849 のものに限る。将来その範囲に加わった関数を自動では引かない。

| ノード | 主 − 差引 ＋ 外部carried ＝ 移行後ported | 同じ PR に入れる根拠と対象 |
|---|---|---|
| ActorLifeCycleSpec | 7−1＝6 | #430 の have_a_non_null_context_after_termination（a096364）。 |
| ActorSystemSpec | 3−3＋1＝1 | 部分引き継ぎ規則により主の3本を deferred として明記。下記参照。 |
| ActorWithBoundedStashSpec | 6−1＝5 | 9cfe324（#192）で加えた bounded_stash_stop_counts_the_queued_backlog_against_the_mailbox_capacity は補助。 |
| ByteStringSpec | 62−19−1＝42 | #190 設計 §4.3 の group1_properties 内の19関数は補助。a_byte_string::behave_as_expected::as_byte_buffers_unsafe は #428（原典 L2280）。 |
| EventStreamSpec | 18−2＝16 | an_event_stream_must_be_able_to_log_unhandled_messages は #318、an_event_stream_must_not_allow_initializing_a_terminated_unsubscriber_twice は #431（a096364）。 |
| FunctionRefSpec | 11−3＝8 | #192 の function_ref_created_in_post_stop_ends_with_its_parent、function_ref_watched_through_both_tables_is_told_once、removed_function_ref_subscribed_to_dead_letters_does_not_loop は補助。 |
| HotSwapSpec | 12−5＝7 | eb8a2bf の Additional case と明記した5関数（hot_swap_spec.rs:501–末尾）は補助。 |
| ListenerSpec | 2−1＝1 | f101d6d の subscribe_same_listener_twice_delivers_once_per_path は補助（同ファイル189行）。 |
| LocalActorRefProviderSpec | 8−3−1＝4 | #318 で3本を deferred、malformed names の2本目は split。ported/passing を6から4に訂正。 |
| LoggingAdapterTest | 4−3＝1 | #432 の must_format_message、must_call_mdc_for_every_log、must_support_mdc_null（a096364）。 |
| PropsCreationSpec | 6−1＝5 | #193 の creator_captured_arguments_agree_with_the_actors_records は補助。 |
| SupervisorMiscSpec | 7−1＝6 | #84 の a_failed_named_child_creation_does_not_report_pre_start_success は補助。 |
| TestFSMRefSpec | 6−1＝5 | #390 の allows_access_to_state_data（5eaad7b）。 |

**ActorSystemSpec。** v2.0.0 の331–337行は /user の Kill と終了、353–374行は停止戦略と子の Terminated、376–392行は子の例外の Escalate と系の終了を確かめる。main の actor_system_spec.rs の shuts_down_when_user_fails、allows_configuration_of_the_guardian_supervisor_strategy、shuts_down_when_user_escalates に対応する。3本目の decider は #631 で追加された `Directive::Escalate` を返す。#398 は解消済み。別ファイルの Using の1件は原典345–351行。#335 設計は主の3件を移植対象としたが、台帳仕様263行は「suite の残りが揃うまでは carried 件数に保つ」と定め、lineage.carried_count_problems は unported の ported=passing=len(carried) を要求する。72aa4b3 が主ファイルだけを登録した時点で、1を3や4に変えるとこの検査に反する。数値の訂正は不要。3本についてこの決めを明記する。suite 完成時には再検証して、部分移植に伴う差引を外す。

**LocalActorRefProviderSpec。** v2.0.0 の76・89・102行は root・user・system のそれぞれについて、送り手とメッセージを含む警告全文を待つ。main の local_actor_ref_provider_spec.rs:99–135 にある3本はいずれも guardian_reports_unhandled で共通の接頭辞だけを待つ。584db2c の1件だけの差引は2件不足する。3本とも #318 とし、原典167行からの malformed names は rejects_malformed_actor_names_with_suitable_messages を代表とし、rejects_a_null_actor_name_with_a_suitable_message を2本目に記す。原典133行の並行作成は引き続き未移植。台帳の total は8、status は unported のまま、triage.reason に3件の内訳を書く。

## 残りと確認範囲

1. レビュー15。字下げは今から扱う。現データにない独自のテスト属性、コメントと関数の間の属性列の拡張は実例が出た段階で固定する。不明な構文による対応付けは拒否し、ignored の成功扱いを禁じる。
2. レビュー16。outside に使う入れ子の Scala 見出し、見出しなし、Java の原典への対応は次の実例と合わせる。未対応の文法で照合を省略しない。
3. レビュー17。補助テストと未移植ケースの数が相殺する潜在例は、件数だけでは発見できない。差引の実名・根拠を残し、outside を持たない既存ノードの全ケースを一対一で監査する作業は別に扱う。

レビュー18–21で確認されたのは、旧3コマンドの6例素通り、試作した静的検査の6例拒否、実 cargo の完全名指定での1件成功、既存ローダの重複キー拒否である。改訂後の実装の合否は上の入口テストで確認する。テスト前の未決事項は0件。Quint は用いない。台帳・原典・ファイルと実行結果の照合、既存 ABORT への分岐順、書き込み直前の再検査は具体的な入出力で固定できる。
