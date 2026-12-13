module

/-! Stops Lean outside a lean or exclusive heavy-queue ticket (#1697).

Every hand-written file imports this module (`public meta import` in a `module` file, `import`
otherwise; `scripts/check_guard_imports.py` checks it), so its initializer runs whenever `lean`
loads one of them: under `lake build`, and under a direct `lake env lean <file>`. Lean may run
when one of these holds:
- `HEAVY_QUEUE_HELD` names a ticket of `heavy-queue run --kind lean` or `heavy-queue run --exclusive`
  that heavy-queue started (the ticket says `"kind": "lean"` or `"exclusive": true` and its
  `.started` marker exists; heavy-queue removes both when the command ends). A plain ticket and a
  ticket of another kind (`"kind": "apalache"`) do not count: Lean in them would run beside another
  Lean,
- `GITHUB_ACTIONS` is `true` (the runners have no heavy-queue).

There is no exception for one file: the project owner removed it after the kernel panic of 2026-12-07
(see `scripts/build.sh` for when it may come back). `lakefile.lean` checks the same ticket before
`lake build` starts any job. -/

private def heavyQueueMessage : String :=
  "heavy-queue run --kind lean（か --exclusive）の札の外で Lean を流そうとしました（#1697）。" ++
  "tools/lean/scripts/build.sh lake build … か tools/lean/scripts/build.sh lake env lean <ファイル> で流してください。"

initialize heavyQueueGuard : Unit ← do
  if (← IO.getEnv "GITHUB_ACTIONS") == some "true" then return
  if let some ticket := ← IO.getEnv "HEAVY_QUEUE_HELD" then
    if (← System.FilePath.pathExists ticket) && (← System.FilePath.pathExists (ticket ++ ".started")) then
      let text ← IO.FS.readFile ticket
      if ["\"kind\": \"lean\"", "\"exclusive\": true"].any (fun mark => (text.splitOn mark).length > 1) then
        return
  throw (IO.userError heavyQueueMessage)
