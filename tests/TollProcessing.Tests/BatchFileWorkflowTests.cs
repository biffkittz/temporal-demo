using Temporalio.Api.Enums.V1;
using Temporalio.Client;
using Temporalio.Exceptions;
using TollProcessing.Core;
using TollProcessing.Core.Models;
using TollProcessing.Core.Workflows;

namespace TollProcessing.Tests;

[Collection(DevServerCollection.Name)]
public class BatchFileWorkflowTests(DevServerFixture fx)
{
    [Fact(Timeout = 60_000)]
    public async Task Dispatches_every_transaction_in_pages_and_continues_as_new_to_respect_child_limits()
    {
        var batchId = $"T{Guid.NewGuid():N}"[..12].ToUpperInvariant();
        var stubs = new StubActivities
        {
            Staged = Enumerable.Range(1, 7)
                .Select(i => TestData.Txn(id: $"{batchId}-{i:D6}", transponder: "CTA-0000001", agency: "CTA", seq: i, batch: batchId))
                .ToList(),
        };
        // 7 txns, max 3 children per run → runs of 3 + 3 + 1 (two continue-as-new hops).
        var policy = TestData.Policy with { MaxChildrenPerRun = 3, DispatchPageSize = 2 };

        await TestData.RunWithWorkersAsync(fx.Env, stubs, async () =>
        {
            var handle = await fx.Env.Client.StartWorkflowAsync(
                (BatchFileWorkflow wf) => wf.RunAsync(new BatchFileInput("TXN_TEST.xml", new string('a', 64), policy)),
                new WorkflowOptions($"batch-test-{batchId}", TaskQueues.Orchestration));
            var result = await handle.GetResultAsync();

            Assert.Equal(BatchStatuses.Dispatched, result.Outcome);
            Assert.Equal(7, result.Dispatched);
            Assert.Equal(3, result.Runs);

            // The children were abandoned (not awaited) but each one runs to completion independently.
            foreach (var t in stubs.Staged)
            {
                var child = fx.Env.Client.GetWorkflowHandle<TollTransactionWorkflow>(WorkflowIds.Transaction(t.TransactionId));
                Assert.Equal(TxnOutcome.Paid, (await child.GetResultAsync<TransactionOutcome>()).Outcome);
            }

            Assert.Equal(FileFolders.Archive, Assert.Single(stubs.Dispositions).ToFolder);
            Assert.Equal(7, stubs.Ledger.Count);

            // Re-running the same batch (e.g. after an operator reset) must not process anything twice:
            // txn workflow IDs are deterministic and use RejectDuplicate.
            var rerun = await fx.Env.Client.ExecuteWorkflowAsync(
                (BatchFileWorkflow wf) => wf.RunAsync(new BatchFileInput("TXN_TEST.xml", new string('a', 64), policy)),
                new WorkflowOptions($"batch-test-{batchId}-rerun", TaskQueues.Orchestration));
            Assert.Equal(0, rerun.Dispatched);
            Assert.Equal(7, rerun.AlreadyDispatched);
            Assert.Equal(7, stubs.Ledger.Count);
        });
    }

    [Fact(Timeout = 60_000)]
    public async Task Corrupt_file_is_quarantined_without_retrying()
    {
        var stubs = new StubActivities
        {
            StageFailure = new ApplicationFailureException("Checksum mismatch", ErrorTypes.CorruptBatchFile, nonRetryable: true),
        };

        await TestData.RunWithWorkersAsync(fx.Env, stubs, async () =>
        {
            var result = await fx.Env.Client.ExecuteWorkflowAsync(
                (BatchFileWorkflow wf) => wf.RunAsync(new BatchFileInput("TXN_BAD.xml", new string('b', 64), TestData.Policy)),
                new WorkflowOptions($"batch-test-{Guid.NewGuid():N}", TaskQueues.Orchestration));

            Assert.Equal(BatchStatuses.Quarantined, result.Outcome);
            var disposition = Assert.Single(stubs.Dispositions);
            Assert.Equal(FileFolders.Quarantine, disposition.ToFolder);
            Assert.Contains(ErrorTypes.CorruptBatchFile, disposition.Reason);
        });
    }
}
