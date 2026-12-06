# Safe evolution: patching, replay tests, Worker Versioning

## The v2 change in this repo

**v1:** an interop (IOP) transaction rejected by the home agency was **written off**.
**v2:** bill the vehicle's registered owner from the plate image instead (DMV lookup, then a toll-by-mail invoice).

`TollTransactionWorkflow` may be parked for up to 14 days waiting for an IOP disposition. So at deploy time there *will* be v1 executions that haven't reached this branch yet, and v1 executions that already took it and are being replayed (cache eviction, worker restart). The change is guarded like this:

```csharp
if (Workflow.Patched(Patches.IopRejectedBillPlateOwner) && Txn.PlateNumber is not null)
{
    return await ProcessPlateAsync();      // v2 behaviour
}
return await WriteOffAsync(...);           // v1 behaviour
```

- **New execution, or an in-flight one reaching the branch for the first time:** `Patched` returns `true` and records a `core_patch` marker in history. Visible in the demo: `MARKER_RECORDED … {"id":"iop-rejected-bill-plate-owner"}`.
- **Replaying a v1 history that already went down the old path:** no marker exists, so `Patched` returns `false`, and the code issues the same commands as before. No non-determinism.

## Proving it: replay tests on recorded histories

`tests/TollProcessing.Tests/Histories/v1/*.json` (and `v2/`, from the build before the deadline fix) were exported (`scripts/export-histories.sh`) from the **v1 build** running in this demo. That covers every path: local paid and declined, plate paid and DMV invoiced, human-reviewed (Update), review SLA expired, IOP accepted, **IOP rejected with a plate**, a batch with 100 children, and a poller run.

```bash
dotnet test tests/TollProcessing.Tests --filter "FullyQualifiedName~Replay"   # passes with the patch guard
# Remove `Workflow.Patched(...) &&` and run again:
#   TMPRL1100 Nondeterminism error: Activity type of scheduled event 'Ledger.Post' does not match
#   activity type of activity command 'Accounts.LookupByPlate'
```

**Lesson learned while building this:** the first v1 capture of an IOP rejection came from a transaction *without* a plate read. That history never exercised the changed branch, so the unpatched code still "passed". **A replay gate is only as good as its history coverage.** In production, sample histories per workflow type *and per code path* (here: by `TxnKind` and outcome), including running executions, not just completed ones.

## A second patch: the IOP deadline fix

A review found that an expired disposition deadline **failed** the workflow instead of writing off. The handler caught `TimeoutFailureException`, but expiry usually surfaces as `RetryState = Timeout` wrapping the last application failure. The fix also adds a final disposition check when the hub was unreachable at the deadline. Which parts needed a patch?

- **Catching `RetryState.Timeout`: no patch.** Under the old code those executions *failed*, so none is still open with history past that point. The new filter also keeps the old `TimeoutFailureException` condition, so it catches everything the old one did.
- **The final check on the "poll hung at the deadline" shape: patched** (`iop-deadline-final-check`). The old code caught that shape and wrote off straight away. `Histories/v2/txn-iop-deadline-hung-poll-written-off.json` was recorded from the pre-fix build. Without the guard, replaying it fails with `TMPRL1100 … Activity machine does not handle this event: UpsertWorkflowSearchAttributes`. With the guard, it replays cleanly.
- **Executions the bug already failed** are repaired with a batch reset after deploying (see the runbook, entry 11).

## Patch lifecycle

1. **Deploy with `Patched("id")`.** Old and new code paths coexist.
2. Once no execution that started before the deploy can still be open (here: longer than the max IOP deadline plus review SLA, plus retention), change to `Workflow.DeprecatePatch("id")` and delete the old branch.
3. Once all executions with the marker have closed, remove the `DeprecatePatch` call.

Patch IDs are constants (`TollTransactionWorkflow.Patches`) and are never reused.

## What does NOT need a patch

- Changing an **activity's implementation** (retry handling, HTTP client, SQL). Workflows only record the activity's name, input and result.
- Changing **log text**, `Note(...)` timeline strings, or query output: they aren't commands.
- Changing **activity options** (timeouts, retry policy): they apply to newly scheduled activities. Be careful with task-queue changes for in-flight work.
- Adding a **new Update, Query or Signal handler**.

## What DOES need a patch (or a new workflow type)

Adding, removing or reordering activities, timers, child workflows or search-attribute upserts; changing which branch existing input takes; changing the order of awaited operations.

## Production rollout: Worker Versioning

The demo uses unversioned workers plus patching (the simplest thing that's correct). In production:

- **Worker Deployment** `toll-processing`, with build ID = git SHA (`TemporalWorkerOptions.DeploymentOptions`).
- **Pinned** behavior for `FtpPollerWorkflow` and `BatchFileWorkflow`. They're short-lived, so each finishes on the build that started it. No patches are needed for those.
- **AutoUpgrade** for `TollTransactionWorkflow`. It's long-lived (IOP and review waits), so it moves to the new build, with patches for behavior changes, as above.
- **Rainbow deploys:** keep the previous build's pods until its pinned workflows drain, then retire it. Ramp a new version with a percentage before setting it as current.
- **CI gate:** replay tests (recorded prod histories) must pass before a build is allowed to become current.
