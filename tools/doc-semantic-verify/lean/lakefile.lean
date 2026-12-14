import Lake
open Lake DSL

package «doc_semantic_verify» where
  extraDepTargets := #[`heavyQueueGuard]

/-- Guard requiring `heavy-queue run --kind lean` (or `--exclusive`) for local Lean builds,
while allowing CI environments (`GITHUB_ACTIONS=true` or `CI=true`). -/
target heavyQueueGuard : Unit := do
  if (← IO.getEnv "GITHUB_ACTIONS") == some "true" then return .pure ()
  if (← IO.getEnv "CI") == some "true" then return .pure ()
  if (← IO.getEnv "HEAVY_QUEUE_ACTIVE") == some "1" then return .pure ()
  if let some ticket := ← IO.getEnv "HEAVY_QUEUE_HELD" then
    if (← System.FilePath.pathExists ticket) && (← System.FilePath.pathExists (ticket ++ ".started")) then
      let text ← IO.FS.readFile ticket
      if ["\"kind\": \"lean\"", "\"exclusive\": true"].any (fun mark => (text.splitOn mark).length > 1) then
        return .pure ()
  error "Local Lean builds must run inside `heavy-queue run --kind lean -- ...` (or `--exclusive`)."

@[default_target]
lean_lib «DocSemanticVerify» where
  roots := #[`DocSemanticVerify]

@[default_target]
lean_exe «doc-semantic-verify» where
  root := `DocSemanticVerify.Main
