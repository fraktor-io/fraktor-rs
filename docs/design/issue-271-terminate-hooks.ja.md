# #271 系の終了時にもアクター自身の停止処理を通す

[English](./issue-271-terminate-hooks.md) | 日本語

対象は通常の終了と、移植したケースと「作らない」ケースが混在するノードの完了判定である。以下の Rust と Python の行は main `0ca2c2f`（#464 マージ後）、Scala の行は Apache Pekko v2.0.0 による。

## 1. #271 の変更前

`crates/actor/bundle/src/kernel/actor_system/actor_system_value.rs:635–643` の `ActorSystem::terminate` は executor を借りて `stop_all` する。拡張の初期化失敗（354–365）と所有者の Drop（663–667）もここを通る。以下、E は同じ kernel の `executor/executor_value.rs` を指す。

- E3527–3570 は配送境界を閉じ、各 mailbox を閉じてセルを取り出し、一括で drop する。セルの破棄は Rust のデストラクタを走らせるだけである。拡張 A がアクターを起動したあとで拡張 B が失敗すると、A のアクターの終了処理が抜ける。
- 個別の `Executor::stop`（E2477–2492）はセルへ `SystemMessage::Terminate` を積む。`handle_terminate`（E2512–2527）は子を止めて待ち、最後の子の通知（E2628）または子が空ならその場で `finish_terminate` に進む。E2540–2587 の `run_post_stop` は E2695–2717 でコンテキストを渡す。その後で親、watcher に知らせ、表から個体を外す。
- guardian 経由は途中まで個別停止を使う。E1635–1649 は二度目の要求を捨て、E2584–2586 は最後のトップレベルの終了で一括破棄を予約する。E3235–3238 と E3597–3605 が予約を消費する。後者には例外が捕捉されず実行器が壊れた場合の後始末もある。
- `ledger/tools/verify_green.py:250–295,363–371` は #225 で対象行を選び `ledger_case_check.check_nodes` を呼ぶ。`ledger_case_check.py:296–332` は green の合計に承認済みの両区分をすでに足すが、red の時点で戻る。原典件数との照合も `original_cases` が渡された場合だけ（375–384、389 行以降のタグ検査は outside のある行だけ）。台帳内で数字が合えば、outside のない混在行から原典の一件が丸ごと抜けても通り得る。
- `ledger/tools/lineage.py:120–153` は green で `total == ported + len(excluded)` を要求する。有効な not_built が一件あるだけで正しい引き継ぎを拒む。`verify_red.py:328–336` の already_green と `rollup.py:81–141` の完了判定はすでに not_built を数える。

## 2. 原典の約束

`actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:1120–1148` の terminate は設定に応じて CoordinatedShutdown を起動する。その最終 phase のタスクが finalTerminate を呼ぶ（同ディレクトリの `CoordinatedShutdown.scala:238–266`）。直接 finalTerminate に進む設定でも、既定では dead letter listener に停止を要求して user guardian を止める。listener と user の完了順はここでは決まらない。

`dungeon/FaultHandling.scala:180–211,345–348` は毎回すべての子に stop を送り、最後の子を待つ。247–275 行で生きたインスタンスの aroundPostStop を呼び、非致命的な例外は Error として出す。finally で function refs を止め、dispatcher から外し、親、watcher の順に知らせる。従って通常終了では各生存インスタンスの最終 postStop が一度、子から親の順で観測される。兄弟間の全順序は自由であり、開始に失敗してインスタンスがない場合や、再起動中の preRestart に由来する postStop は別に扱う。

FunctionRef の寿命は、所有するセルのフック内からも観測できる。`dungeon/Children.scala:81–95,115–120` の addFunctionRef は参照をセルの表に登録し、stopFunctionRefs は呼ばれた時点の表を取り出して各参照を止める。`ActorRef.scala:865–873,958–964` では通常のメッセージをその場で messageHandler に渡し、stop がハンドラを dead letters 用に差し替える。したがって、`dungeon/FaultHandling.scala:254–266` の aroundPostStop 内から生存中の既存参照へ一通送れば、postStop の開始 → handler の実行 → フックから復帰 → 参照の停止 → 親・watcher への通知の順になる。

LocalActorRefProvider の実体は `ActorRefProvider.scala` にある。620–627 行で system が user を、root が system を watch する。346–377 行の SystemGuardian は user の Terminated で登録先に TerminationHook を送り、登録先ごとの Done または死亡で待ち集合から外す。空になってから logger を止めて自分を止める。さらに系の registerOnTermination は別の通知である。`actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemSpec.scala:215–235,237–251,253–264` は登録 1…10 の出力が 10…1、whenTerminated の完了時には callback 実行済み、結果が rootGuardian の終了であることを観測する。同じ場所の `ActorLifeCycleSpec.scala:61–80` は最後の Kill の出力が ("postStop", id, 3) 一通で、その後は無音であることを確認する。親子順の根拠は上記の子の死亡通知である。参考モデル `supervision_b.qnt:1946–1976` と notes/supervision_b.md の guardian の節も、hook 応答待ちと system guardian 自体の失敗を別の経路としている。

## 3. 直したあとの形

`ActorSystem::terminate(&mut self)` の同期契約を保つ。新しい内部入口 `Executor::terminate_system(&mut self)` を一度の lend の中で呼ぶ。停止中の phase と各 guardian の完了を Executor 自身が所有する。次の表の「完了」は通知を出せる時点を表す。

| 段階 | 要求と完了条件 |
| --- | --- |
| 通常 → user 停止中 | listener を take して stop する。最上位の新規生成を閉じ、top_level_actors の各個体へ通常の stop を送る。すでに user が停止中でも明示 terminate なら残った枝に再送する（#348 の Recreate で停止が取り消された場合）。空なら直ちに次へ進む。 |
| user 完了 | 最後の子の finish_terminate 後、user の watcher に一度知らせる。Pekko の TerminationHook 待ちに相当する場所はここ。現行 Rust に登録 API はなく、待ち集合は空である。 |
| system 停止中 | system 直属のセルは Executor::stop、セルのない参照は stop_function_ref に渡す。E925–935 の function_ref は function_parents に載らないので、system 直属を登録時に所有者と関連づける。E2940–2952 の add_function_ref はすでに所有者を記録する。E3011–3037 と child_ended_under に従い、閉じた参照でも残った子の完了まで待つ。listener に先に stop を送った分も含め、開いた参照と停止待ちの子がともに空になれば system の watcher に一度知らせる。 |
| root 完了 | root 直下に残るセル・参照についても通常の停止と子の完了を待ち、root を通知する。その後に配送境界、手動実行器、予約、タイマー、表を閉じる。ここで初めて is_terminated が真になる。 |

function ref の閉鎖と所有関係の解消には二つの時点がある。E2981–2988 の `close_function_ref` は配送境界を閉じて function_refs から参照を外すが、function_parents の (参照, 所有者) は残す。子が空なら E3011–3023 のその場で、子を待つなら E2592–2598 の `child_ended_under` が最後の子の終了を受けた時点で、同じ完了処理から所有関係を一度だけ外す。所有する function ref が入れ子の場合も、閉じた内側の参照の所有関係が残る間は外側の完了を保留し、内側の完了で外側の待ちを再評価する。system の完了条件には、閉鎖後も子を待っている参照とその子表も含める。先に個別 stop した参照や listener の待ちも、同じ表から追える。

個別停止と系の終了は同じ `Executor::finish_terminate` を使う。生存中の所有参照は post_stop の間も配送を受け付ける。フックから戻った時点で、その時点の所有参照を一度列挙して閉じる。これにはフック内で作った参照も含まれる。post_stop_suppressed の個体と、catcher がフックの失敗を捕捉して戻った個体も、同じ閉鎖点を通る。E2695–2717 で ActorContext の借用は run_post_stop 内で終わる。既存参照への送信は FunctionBoundary::post がその場で handler を呼ぶため、executor の借り直しや所有権の移動は要らない。

実行中のセルは MailboxRun が所有する。E2540 の通常の finish で post_stop_suppressed、failed_sender、終了通知・保留応答の規則を共用する。guardian や function ref 自身に ActorCell はない。#234 の所有の決まりに従い、セルを別の Arc/Mutex に包まず、mailbox のロックを外した run 上でユーザーコードを呼ぶ。公開ハンドルから executor を借り直さない。kernel にスレッド、時計待ち、新しい共有表を持ち込まない。

明示終了と終了予約の消費は、ともに `Executor::terminate_system` を通る。`drive_branch` は各枝に停止を要求し、手動実行器の仕事を一件ずつ処理する。枝にアクターや参照、その子が残り、実行する仕事が尽きた場合は停止を再要求する。実装は仕事のない周回が4回続くとループを抜ける。root の処理後と、捕捉できない panic の後始末には `stop_all` を使う。

#472 の `reserve_termination` は終了を予約する。通知済みかどうかは `user_guardian_told`、`system_guardian_told`、`root_guardian_told` で個別に記録する。`terminate_system` は枝ごとに `drive_branch` から戻ったところで `tell_guardian` を呼び、その guardian を通知済みにして watcher に知らせる。user と system の通知は次の枝を止める前に配送する。`is_untold_guardian` は watch の対象に対応する旗を調べるため、停止中でも通知前なら登録でき、通知後の watch には即時に応答する。

## 4. 台帳の勘定

実装後に green と判定する一行について、#225 の「主ファイルのテスト数 − 数えない数 ＋ 外のケース ＋ 別ファイルからの引き継ぎ」で ported を求める。同じファイルの carried はすでに主ファイルで数えている。完了には次の三条件がすべて要る。

1. 基準タグを確認した原典の件数が total と一致する。outside の有無にかかわらず、混在の完了判定に原典を渡す。Scala は #225 の全件を説明できた結果、Java は verify_red.count_original_cases の @Test 照合を共用する。原典の不足、未対応の文法、件数不明は対象 id と理由を出して拒む。
2. passing = ported かつ total = ported + 承認済み excluded + 有効な not_built。三件数は非負の整数。not_built は name、reason、alternative、人による承認が揃ったもの。無効な行をゼロ件として続けない。
3. 前後の空白を除いた原典ケース名で区分内の重複と carried/excluded、carried/not_built、excluded/not_built の共通部分を拒む。引き継ぎについてはさらに ported ≥ carried の件数を要求する。

`ledger_case_check._approved_count` の検査を、検証済みの名前集合とエラーを返す共通関数にし、`_check_counts` と `lineage.carried_count_problems` が同じ区分・合計を使う。lineage の部分移植の条件（148–153 行）は維持する。verify_green の _static_targets から「完了を検査する対象 id」を check_nodes に渡す。response の指定行と ledger fallback の一行には保存状態が red の段階から混在の完了条件を課す。crate だけの一括検査では保存済みの green の混在行を検査し、無関係な部分移植に完了を強制しない。台帳への green の書き戻しは後続の記録段階が担う。静的な矛盾は既存の JSON（all_pass=false, ledger_rejected=true, detail に id と式）、cargo の失敗は既存の gate 失敗で返す。#225 の --exact 証拠収集も通す。

**完了候補に使う三件数**。保存済み green は保存値を上記の計算・証拠と照合する。移植途中の行は null や部分引き継ぎの値のまま保持し、完了候補の (total, ported, passing) をメモリ上で組み立てて完了条件に渡す。#225 の静的検査も候補ではこの値で行い、古い部分移植の ported と完成後のファイル本数を比較しない。

| 入口 | 候補を作る証拠と合格の扱い |
| --- | --- |
| verify_red が already_green と分類した行 | verify_green は同じ実行の `.fraktor-state/already-green-result.json` の classification、node、source_tag、source_commit を読む。response の対象 id、現行の基準タグ・コミット、変更のない原典 checkout と照合する。original_cases は再計数した原典 total、passed は今回の対象テストの passing と照合し、ported は #225 の算出値を使う。承認二枠も対象行で再検査する。#225 の例外欄付き行を生の cargo 件数だけで already_green として自動記録する制限は維持する。 |
| expected_assertion または expected_compile_error の判定から develop を経た完了候補 | verify_green が選んだ対象 id・crate・test_file について、同じ基準の原典を数えて total を、現在のファイルから #225 の式で ported を得る。passing は対象の主ファイルで今回成功した計上対象のテストと、外部・別ファイルの引き継ぎで対応するテストの成功を足す。対象の完全名で照合し、一つを一度数え、tests_not_counted は計上対象から外す。計上対象が ignored なら通過証拠は欠ける。外部は #225 の --exact を使う。crate 全体の合格本数や develop 前の passed は使わない。verify_red の結果を引く場合は同じ id・基準タグ・コミットを要求する。 |

どちらも完了式と gate が揃えば all_pass=true, ledger_rejected=false を返し、対象 id、基準タグ・コミット、検証済みの三件数を結果に添える。対象や基準の取り違え、静的な件数・登録の矛盾は ledger_rejected、実際の対象テストの失敗は all_pass=false, ledger_rejected=false とする。verify_green では保存しない。等価性レビュー後、already_green は record-already-green が原典と対象行を再確認して記録し、通常の red は ledger-update が検証済みの値を記録する。

原典ケース名の別表記を正規化する検査と所属照合（原典に無い名前の拒否を含む）は #463 の「注釈の帰属」で扱う。

#463 と共通になる区分間の重複はこの共通関数で一度だけ判定する。#463 は verify 入口から一般の lineage 全体を呼ぶこと、主ファイル欠落・null、パス別名、Rust/Scala パーサや注釈の強化、--crate と --response の優先順位を担当する。#271 では混在の完了と引き継ぎの式を対象にし、パーサが全件を説明できない入力を通す抜け道は足さない。

## 5. 申し送り

| red にする入力 | 観測する結果 |
| --- | --- |
| 親 P と子 A・B を起動し、各 post_stop が系外の記録に個体名を追記する。terminate、もう一度 terminate、Drop。 | 最初の呼び出しから戻った時点で A,B,P または B,A,P。各一回、その後の追記はゼロ。現行の一括破棄では空になる。明示終了を省いた Drop でも同じ。 |
| 最初の拡張がアクターを起動し、pre_start の記録を確認してから次の拡張の初期化が失敗する。 | with_extensions が元の原因で Err を返すまでに一回記録する。extension_spec.rs:211–217,235–241 の原因検査に観測を足す。 |
| system 直属の実セルの子と、その隣の function ref を作る。user と三 guardian を観測し、個別 stop 済みの子も混ぜる。 | user 配下の最終 hook → user 完了 → system 配下の生存セルの hook → system 完了 → root 完了。個別停止済みの hook は増えず、function ref が閉じた後は handler を呼べない。通知順は送信点か同一の受け手で観測する。 |
| system 直属のアクターとその子を開始し、そのアクターだけを個別 stop する。停止を処理する前に系を terminate する。 | 子の post_stop 一回 → アクターの post_stop 一回 → system 完了。停止を頼んだだけで system を完了させる実装を検出する。（#2508 まではこの行は function ref で書いていた。いまの function ref は子を持たない。） |
| pre_start で既存の function ref を作り、外部にもハンドルを残す。post_stop は開始を記録し、その参照に一通 tell してから復帰を記録する。個別 stop と明示 terminate の二つの系で試し、それぞれ停止完了後に同じ参照へもう一通送る。 | 両方で記録は厳密に [post_stop 開始, handler, post_stop 復帰]。後から送った一通で記録は増えない。現行の個別停止では handler が抜け、系の終了ではフック自体が抜ける。フック内で新設した参照の閉鎖は既存の function_ref_created_in_post_stop_ends_with_its_parent でも確認する。 |
| #472 の system_start.rs:462–510 の guardian_subscription_lasts_until_guardian_termination と guardian_watch_made_while_its_child_stops_is_answered_after_the_child を統合後も実行する。後者と同じく PoisonPill を run_one し、生きた最後の子と user を watch してから明示 terminate する例も加える。 | 途中の登録ではまだ通知がなく、system 配下の生存中の observer が受け取る列は [child, user] 各一回。予約点で送った事実だけでは合格にしない。system と root は各枝の最後の子の hook が済んだ時点以降に、この順で各一回送信されたことを送信点で別に確認する。 |
| 親が ask を受信し、送信元へ stop_and_reply_after_termination で done を予約する。実セルの子を持たせ、親が子の終了待ちに入ったところで明示 terminate する。比較用に同じ入力を個別停止だけで最後まで駆動する。 | どちらも待ちの間は応答なし、子 hook → 親 hook → done 一通。系を終了した後も AskFuture から done を取得できる。応答先の一時境界は E2576–2582 の flush_deferred_replies が送るまで有効に保つ。タイムアウトや二重送信は失敗とする。 |
| 原典3件、主2件成功、承認済み not_built 1件、保存三件数は null。already_green と、開発後に同じ2件が成功した red を別々に入力する。 | 両方の検証結果は (3,2,2)、all_pass=true。検証直後の保存値は null のまま。結果の対象 id や基準コミットを別のものに替えた場合は拒否する。 |
| 外部ケースなしの原典4件、主2件（うち carried 1）、excluded 1、not_built 1。各名は別、承認済み。 | green と対象 red の完了検査が通り、green の lineage が通る。主にない引き継ぎを使う変形では主1＋別ファイル1。 |
| 上例の原典だけを5件にする。次に正例からそれぞれ承認、alternative を消す、passing を1にする、または区分をまたいで同じ名を使う。 | 各入力で不一致の id と原因が出る。原典不足を gate の成功で埋めない。三組の重複を別々に試し、総数だけは一致させる。 |

実装者は E2542 のフック前の stop_function_refs_of を外し、E2549 の呼び出しを唯一の所有参照の閉鎖点にする。フックの分岐を抜けた後、キューを閉じて親・watcher に通知する前に実行する。系の終了でもこの finish に合流させる。系の callback 登録 API や CoordinatedShutdown の phase 実装はこの変更の前提にしない。§2 の LIFO の出力をセルの post_stop 順に当てはめない。

## 6. Quint の範囲と見直し

この節はモデルの最初の版を説明している。#2688 からは、`crates/actor/bundle/specs/system_termination.qnt` が利用者から見た系の終わり方を、`crates/actor/bundle/specs/last_messages.qnt` が止まるアクターの最後に送るものを表す。

`crates/actor/bundle/specs/system_termination.qnt` は通常終了の観測列を扱う。個別停止と系の終了は同じ leaf の postStop・closeRef・finish を通る。観測用の leaf は一つの生存参照を持ち、postStop から一通送る。同期送信のため hook の開始と handler の実行を一手で記録する。ほかのセルは従来どおり完了一手に縮める。

- (a) 一時コピーで各ガードを一つずつ外した（seed 0x1、最大12手）。子の待ちを外すと user に先んじて systemChild が完了し、一回限りの条件を外すと leaf が二度完了した。フックを待たずに closeRef できる変異では、個別停止要求の直後に closeRef が現れた。いずれも invariant 違反。閉鎖の前に handler の観測を求める条件は、closeRef のガードと独立にログを読む。
- (b) 同じ seed、12手、100本で pending は100本、系の終了 complete は43本、individualComplete は57本、siblingFirst は22本。両入口を指定した ordinaryTest と individualTest も成功した。
- (c) Individual は個別の Executor::stop、System は terminate_system からの停止要求を表す。postStop は E2695 のフックと FunctionBoundary の配送、closeRef はフック後の E2549 に対応する。leaf は閉鎖後の finish、user/system/root は各 guardian の通知点。子の待ちや watch の配送は Rust の §5 の試験で確かめる。
- (d) 初期化済みの有限木、停止要求一回、登録済み system hook ゼロを仮定する。フック内で新設・明示削除した参照、同時送信、再起動、panic、ask、台帳はモデルの外に置く。型検査、両テスト、サンプル100本で違反は観測されなかった。進行性の一般的な証明は含まない。

## 7. 差の一覧

差の一覧では #271 を closed とし、#348 に明示終了時の再送を記した。root・system 自身の障害時の停止順は #409 で検証する。

## 8. 後でよい

- **listener の設定条件**（読み7）。Pekko ActorSystem.scala:1143–1147 の先行停止は LogDeadLettersDuringShutdown が偽の場合。§3 の先行停止は既定設定を対象とし、設定を変えた場合の対応と試験を後で扱う。
- **#348 と fatal の再現**（読み8）。R3 の後に明示 terminate して再送一巡で子、親が止まる例と、捕捉不能な unwind の後の次回 lend がユーザーコードを走らせず回収する例を後続の試験候補に残す。
- **Quint の独立した順序検査**（読み9）。finish と invariant が同じ predecessors を参照するため、表そのものから user → systemChild を外す誤りを見逃す。観測列から独立に順を調べる検査と、完了 witness だけでは示せない進行性を今後の検討対象とする。
- **台帳の早期 return**（読み10）。ledger_case_check.py:263–293 が重複、378–385 が件数、389 行以降が原典タグの確認を担う。354–371 行で主ファイルの欠落により戻る入口について、#463 の一般検査と完了対象の検査の配置・導入順を合わせる。
