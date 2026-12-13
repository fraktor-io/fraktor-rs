import Lake
open Lake DSL

require aeneas from ".aeneas/backends/lean"

package «fraktor_lean_verification» where
  -- Built before anything else, so a `lake build` outside heavy-queue stops before any job starts.
  extraDepTargets := #[`heavyQueueGuard]

/-- The check of `HeavyQueueGuard.lean` for `lake build` (#1697): `heavy-queue run --kind lean` or
`heavy-queue run --exclusive` runs this build (`HEAVY_QUEUE_HELD` names its ticket, which says
`"kind": "lean"` or `"exclusive": true` and has its `.started` marker), or it is GitHub Actions. -/
target heavyQueueGuard : Unit := do
  if (← IO.getEnv "GITHUB_ACTIONS") == some "true" then return .pure ()
  if let some ticket := ← IO.getEnv "HEAVY_QUEUE_HELD" then
    if (← System.FilePath.pathExists ticket) && (← System.FilePath.pathExists (ticket ++ ".started")) then
      let text ← IO.FS.readFile ticket
      if ["\"kind\": \"lean\"", "\"exclusive\": true"].any (fun mark => (text.splitOn mark).length > 1) then
        return .pure ()
  error "heavy-queue run --kind lean（か --exclusive）の札の外で lake build を流そうとしました（#1697）。tools/lean/scripts/build.sh lake build … で流してください。"

lean_lib «HeavyQueueGuard» {}

lean_lib «CoreTime» {}

/-! Each `targets/<Name>.json` declares the `lean_lib «Name»` (#2426), so adding a target edits no
shared line here. `src_dir` sets its `srcDir`, `roots` (module names) its `roots`, and
`"default_target": false` leaves it out of a bare `lake build`. Lake reuses this file's elaboration
until the file itself changes, so `scripts/build.sh` passes `-R` when the target files change. -/
open Lean Elab Command in
run_cmd do
  let dir : System.FilePath := __dir__ / "targets"
  let mut files := #[]
  for entry in ← dir.readDir do
    if entry.path.extension == some "json" then files := files.push entry.path
  for file in files.qsort (·.toString < ·.toString) do
    let some name := file.fileStem | throwError s!"{file}: no target name"
    let json ← IO.ofExcept <| Json.parse (← IO.FS.readFile file)
    let attr := if (json.getObjValAs? Bool "default_target").toOption.getD true then "@[default_target] " else ""
    let mut fields := #[]
    if let .ok srcDir := json.getObjValAs? String "src_dir" then
      fields := fields.push s!"srcDir := {repr srcDir}"
    if let .ok roots := json.getObjValAs? (Array String) "roots" then
      fields := fields.push s!"roots := #[{", ".intercalate (roots.map (s!"`{·}")).toList}]"
    let body := if fields.isEmpty then " {}" else " where\n" ++ "\n".intercalate (fields.map ("  " ++ ·)).toList
    match Parser.runParserCategory (← getEnv) `command s!"{attr}lean_lib «{name}»{body}" file.toString with
    | .ok stx => elabCommand stx
    | .error err => throwError err

lean_exe «round_up_cases» where
  root := `RoundUpModel
