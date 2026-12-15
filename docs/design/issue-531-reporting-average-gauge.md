# #531 Acquiring average gauges during report-and-clear

English | [日本語](./issue-531-reporting-average-gauge.ja.md)

The scope is `MetricsKit::report_and_clear_metrics` and `average_gauge` in `fraktor-testkit`. A normal lookup with the same name and kind shares the existing average gauge state even while reporting is in progress. If 11 is added before reporting and 33 is added to the gauge re-acquired while the writer runs, both handles read 22. Even after a write or flush fails, the original handle, the re-acquired handle, and the registered entry share the same state. [#531](https://github.com/fraktor-io/fraktor-rs/issues/531)

## Protecting #528's 33 via explicit clear and re-registration

On `main` `61bc2e613e695b7a2f718b51cfa9c33a59a9b34e`, the registry is taken out with `take_metrics` before reporting. Because a normal lookup on the vacated key creates a new gauge, the #528 test verified that 33 remained. Changing normal lookup to share state makes the re-reported value 22. Gauges registered under other keys before reporting and gauges newly registered during reporting also remain after a failure. [#528 test](https://github.com/fraktor-io/fraktor-rs/blob/61bc2e613e695b7a2f718b51cfa9c33a59a9b34e/crates/fraktor-testkit/tests/metrics_kit_file_descriptor_regression_test.rs#L226)

There is no public API to replace only a single named gauge. Calling the existing `clear_metrics()` to explicitly clear current registrations and then acquiring that key again registers a new gauge. If 33 is added in that sequence during reporting and output fails, the newly registered 33 takes precedence over restoration. Other keys taken out by the report are restored as before. No new API is added, and this path is pinned in a test separate from normal lookup.

## Output, restoration, and lock boundaries

- Keys to output are selected when reporting starts. `ConsoleReporter` reads values before the first write. Registrations or updates during writer execution are not reflected in the first output. Both successful output and output before a flush failure print `same=11`.
- On success, after the final flush, all current registrations at that moment are cleared under the registry lock. Other keys added during write or flush are cleared as well. On output failure, the initial output boundary is preserved so the metrics can be reported again afterward.
- The registry lock and writer invocation stay separate. Registrations can proceed while the writer is running. Serialization via the output lock is preserved, and no contract is added for re-entrant reporting from the same kit.
- Failure classification in `ConsoleReporter` and caller handling stay unchanged. Existing tests verify the original file-descriptor acquisition error, priority of an earlier write failure, restoration on formatting error, and restoration on write or flush failure. [Reporting code](https://github.com/fraktor-io/fraktor-rs/blob/61bc2e613e695b7a2f718b51cfa9c33a59a9b34e/crates/fraktor-testkit/src/metrics_kit/metrics_kit_value.rs#L374) · [Output code](https://github.com/fraktor-io/fraktor-rs/blob/61bc2e613e695b7a2f718b51cfa9c33a59a9b34e/crates/fraktor-testkit/src/metrics_kit/console_reporter.rs#L160)

## Simply keeping registrations affects clearing and concurrent reports

| Sequence | Current behavior and boundary to preserve |
|---|---|
| A takes out registrations for reporting. While the writer runs, an explicit clear occurs and the same name is acquired again. A fails | Acquisition after explicit clear creates a new gauge. A's restoration prefers the new gauge and restores keys that were not re-registered. Explicit clear alone does not cancel A's restoration. |
| While A is writing output, B takes a snapshot for normal or scheduled reporting | B outputs only the current registrations at that time. Entries taken out by A do not re-enter B's output. |
| While A is writing output, B also starts report-and-clear | B takes out the current registrations separately and waits for the output lock. Even after A's successful clear, B retains its own data for output and restoration. If B fails, it prefers keys already registered at restoration time and puts the rest back with `or_insert`. |

Replacing take-out with cloning the registry would allow B to output the same keys as A. In addition, if an implementation omitted restoration when A failed after an explicit clear, data corresponding to the taken-out keys would not return. Moving the start of all reports under the output lock instead would change when B takes its snapshot. Both alternatives have observable effects outside gauge acquisition.

## Narrowing the impact to the in-flight acquisition path

The candidate approach keeps the current take-out and restoration flow, and uses references to taken-out gauges only for `average_gauge` lookups. Implementation changes stay within the internal state and acquisition, take-out, restoration, and clear routines in `crates/fraktor-testkit/src/metrics_kit/metrics_kit_value.rs`. There is no reason to change the reporter, gauge types, public API, or lock ordering.

1. **Take-out and publication.** Taking out the current registrations and publishing lookup candidates happen under the same registry lock. Candidates are identified per report and become active while waiting for the output lock. Normal reporting, scheduled reporting, and `registered_metrics()` read only the current registrations. Output keys are fixed at take-out, and values are read after acquiring the output lock and before the first write.
2. **Acquisition.** `average_gauge` checks current registrations first. If a current entry has the same kind, it returns that handle; if it has a different kind, it returns `KindConflict` as before. If unregistered, it inspects the newest active candidate containing that key. If it is an average gauge, it returns that handle without inserting it into current registrations. If the candidate has a different kind, search stops there and a new average gauge is registered; older reports with an average gauge of the same name are not consulted. Other registration APIs read only current registrations.
3. **Success or explicit clear.** Acquiring the registry lock to finalize success or execute `clear_metrics()` clears both current registrations and all candidates published up to that point together. A subsequent report B may enter its writer between A releasing the output lock and A executing its success clear. Whether B is waiting or writing, its published candidate is invalidated by the same step. B keeps the output and restoration data it owns and does not republish its candidate when starting output.
4. **Failure or unwind.** When a report fails, it restores its original data with `or_insert` and removes only its own candidate under the same registry lock. Failure of an earlier report A does not remove a later report B's candidate. If a writer panics and unwinds, only that report's candidate is removed, and its taken-out registrations are not restored, matching current behavior. If the output lock is poisoned and another waiting report unwinds while acquiring the lock, only that report's own candidate is removed.

Although the change fits in one file, it is not a simple replacement with cloning. This candidate adds lifetime tracking for overlapping report references and ordering between clear and restoration. Production diff size and overlapping-report behavior will be evaluated during independent verification.

## Tests to lock in

| Condition | Observed result |
|---|---|
| Normal same-name, same-kind lookup during first write | State with 11 and 33 added is shared, and both handles read 22. Verified for success, write failure, and flush failure. |
| Success or flush failure | Entire initial output matches the pre-writer sample byte for byte. First-write failure writes 0 bytes and does not reach flush. |
| Return after write or flush failure | Both handles and the registered entry read `same=22`, and a subsequent report prints 22. Separate keys `old-only=22` and `late=44` remain. Further updates on the original handle are shared with the re-acquired handle and the registered entry. |
| Return after success | Registrations are empty, and the next report emits no metrics. Existing tests also cover adding another key during flush. |
| Re-registration after explicit clear, followed by failure | The new 33 remains, and taken-out keys that were not re-registered are restored. Write, flush, formatting, and acquisition failures are verified on existing paths. |
| Controls | Distinct names stay independent, and same-name lookups outside reporting share state. Registration from another thread completes while the writer waits. |
| Earlier report succeeds and later report fails | Both earlier and later candidates can be acquired while waiting. After the earlier report succeeds, acquisition creates a new gauge. The later report outputs its taken-out keys and values, restores un-re-registered entries on failure, and preserves re-registered values. |
| Earlier report fails and later report outputs | Even after the earlier report restores its entries, the same gauge can be acquired from the later candidate. Earlier keys do not mix into the later output. |
| Explicit clear with overlapping reports | Both published candidates are removed from lookup. If each report fails, each restores the data it holds. |
| Newest active candidate has a different kind | A different kind in current registrations returns a conflict as before. After both reports take out entries, a new gauge is registered instead of falling back to an older average gauge. |
| Writer panic and output lock poison | The earlier report unwinds in the writer, and the later report unwinds when acquiring the output lock. Neither report leaves a candidate behind, and the original key can be newly registered. |
