using Temporalio.Client;
using Temporalio.Exceptions;
using TollProcessing.Core;
using TollProcessing.Core.Models;
using TollProcessing.Core.Workflows;

namespace TollProcessing.Tests;

[Collection(DevServerCollection.Name)]
public class TollTransactionWorkflowTests(DevServerFixture fx)
{
    private static WorkflowOptions Options() => new($"txn-test-{Guid.NewGuid():N}", TaskQueues.Orchestration);

    private async Task<TransactionOutcome> RunAsync(StubActivities stubs, TollTransaction txn, ProcessingPolicy? policy = null)
    {
        TransactionOutcome? outcome = null;
        await TestData.RunWithWorkersAsync(fx.Env, stubs, async () =>
            outcome = await fx.Env.Client.ExecuteWorkflowAsync(
                (TollTransactionWorkflow wf) => wf.RunAsync(new TollTransactionInput(txn, policy ?? TestData.Policy)),
                Options()));
        return outcome!;
    }

    [Fact(Timeout = 60_000)]
    public async Task Local_transponder_with_card_is_charged_with_txn_id_as_idempotency_key_and_credited()
    {
        var stubs = new StubActivities();
        var txn = TestData.Txn(transponder: "CTA-0000001", agency: "CTA");

        var outcome = await RunAsync(stubs, txn);

        Assert.Equal(TxnOutcome.Paid, outcome.Outcome);
        var charge = Assert.Single(stubs.Charges);
        Assert.Equal(txn.TransactionId, charge.IdempotencyKey);
        var posting = Assert.Single(stubs.Ledger);
        Assert.Equal(TxnOutcome.Paid, posting.Outcome);
        Assert.Equal($"ch_{txn.TransactionId}", posting.ExternalRef);
        Assert.Empty(stubs.Invoices);
    }

    [Fact(Timeout = 60_000)]
    public async Task Declined_card_is_a_business_outcome_that_falls_back_to_an_invoice()
    {
        var stubs = new StubActivities { ChargeApproved = false };

        var outcome = await RunAsync(stubs, TestData.Txn(transponder: "CTA-0000001", agency: "CTA"));

        Assert.Equal(TxnOutcome.Invoiced, outcome.Outcome);
        Assert.Single(stubs.Charges);
        Assert.Single(stubs.Invoices);
        Assert.Equal(TxnOutcome.Invoiced, Assert.Single(stubs.Ledger).Outcome);
    }

    [Fact(Timeout = 60_000)]
    public async Task Unknown_transponder_falls_back_to_plate_and_dmv_owner_is_invoiced()
    {
        var stubs = new StubActivities { TransponderAccount = null, PlateAccount = null };

        var outcome = await RunAsync(stubs, TestData.Txn(transponder: "CTA-9999999", agency: "CTA"));

        Assert.Equal(TxnOutcome.Invoiced, outcome.Outcome);
        Assert.Equal("DMV:TX-ABC1234", outcome.AccountRef);
        Assert.Single(stubs.DmvLookups);
    }

    [Fact(Timeout = 60_000)]
    public async Task Interop_transponder_polls_the_hub_until_a_disposition_arrives()
    {
        var stubs = new StubActivities { IopHub = call => call <= 3 ? HubReply.Pending : HubReply.Answer };

        var outcome = await RunAsync(stubs, TestData.Txn(transponder: "NTA-0000042", agency: "NTA"));

        Assert.Equal(TxnOutcome.IopReceivable, outcome.Outcome);
        Assert.Equal("IOP:NTA", outcome.AccountRef);
        Assert.Empty(stubs.Charges);
    }

    [Fact(Timeout = 60_000)]
    public async Task Interop_rejected_by_home_agency_bills_the_plate_owner()
    {
        var stubs = new StubActivities { IopStatus = "Rejected" };

        var outcome = await RunAsync(stubs, TestData.Txn(transponder: "NTA-0000042", agency: "NTA"));

        Assert.Equal(TxnOutcome.Invoiced, outcome.Outcome);
        Assert.Equal("DMV:TX-ABC1234", outcome.AccountRef);
    }

    // Activity summaries are plain text in the UI and CLI, and worker logs go to central logging: neither is covered by
    // the payload codec, so neither may carry a plate, tag number or name.
    [Theory(Timeout = 60_000)]
    [InlineData(true)] // DMV owner found: toll-by-mail invoice
    [InlineData(false)] // no DMV registration: written off
    public async Task Summaries_and_logs_never_show_a_plate_tag_number_or_owner_name(bool dmvOwnerFound)
    {
        var stubs = new StubActivities { TransponderAccount = null, PlateAccount = null };
        if (!dmvOwnerFound)
        {
            stubs.Owner = null;
        }

        var txn = TestData.Txn(transponder: "CTA-9999999", agency: "CTA");
        var input = new TollTransactionInput(txn, TestData.Policy);
        var options = Options();
        var logs = new CapturedLogs();
        await TestData.RunWithWorkersAsync(fx.Env, stubs, () => fx.Env.Client.ExecuteWorkflowAsync((TollTransactionWorkflow wf) => wf.RunAsync(input), options), logs);

        var history = await fx.Env.Client.GetWorkflowHandle(options.Id!).FetchHistoryAsync();
        var summaries = history.Events.Select(e => e.UserMetadata?.Summary?.Data.ToStringUtf8()).OfType<string>().ToList();
        Assert.Single(stubs.DmvLookups); // the whole plate path ran
        Assert.Equal(dmvOwnerFound ? 5 : 4, summaries.Count); // tag, plate and DMV lookups, then [invoice +] ledger
        Assert.Contains(logs.Lines, l => l.Contains($"[{txn.TransactionId}] {TxnStatuses.DmvLookup}")); // the workflow's own lines were captured
        Assert.All(summaries.Concat(logs.Lines), s =>
        {
            Assert.DoesNotContain("CTA-9999999", s);
            Assert.DoesNotContain("ABC1234", s);
            Assert.DoesNotContain("Pat Doe", s);
            Assert.DoesNotContain("1 Main St", s);
        });
    }

    // ── IOP disposition deadline ────────────────────────────────────────────────────────────────────────────
    // Real dev server, real retry semantics: when the next poll would land past ScheduleToClose, the server fails
    // the activity with RetryState=Timeout wrapping the LAST attempt's failure (not a TimeoutFailureException).

    private static readonly TollTransaction IopTxn = TestData.Txn(transponder: "NTA-0000042", agency: "NTA");

    private static ProcessingPolicy IopDeadline(int seconds) => TestData.Policy with
    {
        IopDispositionPollInterval = TimeSpan.FromSeconds(1),
        IopDispositionDeadline = TimeSpan.FromSeconds(seconds),
    };

    [Fact(Timeout = 60_000)]
    public async Task Interop_still_pending_at_the_deadline_is_written_off_not_failed()
    {
        var stubs = new StubActivities { IopHub = _ => HubReply.Pending };

        var outcome = await RunAsync(stubs, IopTxn, IopDeadline(3));

        Assert.Equal(TxnOutcome.WrittenOff, outcome.Outcome);
        Assert.Contains("No disposition from home agency NTA", outcome.Detail);
        Assert.Equal(TxnOutcome.WrittenOff, Assert.Single(stubs.Ledger).Outcome);
        Assert.Equal(1, stubs.IopDispositionActivities); // the hub's last answer was "pending": no extra check
    }

    [Fact(Timeout = 60_000)]
    public async Task Hub_maintenance_at_the_deadline_gets_a_final_check_instead_of_a_premature_write_off()
    {
        // 3rd poll hits a maintenance window whose retry delay lands past the deadline, so polling ends there and
        // the hub never said "pending". (Production caps Retry-After at the poll interval, so this happens only on
        // the last poll before the deadline; the stub's long delay just triggers that shape quickly.)
        var stubs = new StubActivities { IopHub = call => call <= 2 ? HubReply.Pending : call == 3 ? HubReply.Maintenance : HubReply.Answer };

        var outcome = await RunAsync(stubs, IopTxn, IopDeadline(10));

        Assert.Equal(TxnOutcome.IopReceivable, outcome.Outcome);
        Assert.Equal(TxnOutcome.IopReceivable, Assert.Single(stubs.Ledger).Outcome);
        Assert.Equal(2, stubs.IopDispositionActivities); // polling + one final check
    }

    [Fact(Timeout = 60_000)]
    public async Task Hub_maintenance_at_the_deadline_then_still_pending_is_written_off()
    {
        var stubs = new StubActivities { IopHub = call => call == 3 ? HubReply.Maintenance : HubReply.Pending };

        var outcome = await RunAsync(stubs, IopTxn, IopDeadline(10));

        Assert.Equal(TxnOutcome.WrittenOff, outcome.Outcome);
        Assert.Equal(TxnOutcome.WrittenOff, Assert.Single(stubs.Ledger).Outcome);
        Assert.Equal(2, stubs.IopDispositionActivities);
    }

    [Fact(Timeout = 60_000)]
    public async Task Unrecognized_hub_status_is_never_a_rejection_even_at_the_deadline()
    {
        // Review finding 1.6: any status other than Pending/Accepted used to count as a rejection, so the plate
        // owner was invoiced. Now it is retried like an outage: every poll before the deadline gets "InReview",
        // and the final check asks until the hub gives a real answer.
        var stubs = new StubActivities();
        stubs.IopHub = _ => stubs.IopDispositionActivities < 2 ? HubReply.Unexpected : HubReply.Answer;

        var outcome = await RunAsync(stubs, IopTxn, IopDeadline(3));

        Assert.Equal(TxnOutcome.IopReceivable, outcome.Outcome);
        Assert.Equal(TxnOutcome.IopReceivable, Assert.Single(stubs.Ledger).Outcome); // nobody invoiced
        Assert.Equal(2, stubs.IopDispositionActivities); // polling + the final check
        Assert.True(stubs.IopDispositionCalls > 2, $"only {stubs.IopDispositionCalls} polls: the unknown status should have been retried");
    }

    [Fact(Timeout = 60_000)]
    public async Task Poll_hanging_when_the_deadline_passes_gets_a_final_check()
    {
        // The ActivityTaskTimedOut(ScheduleToClose) shape: the 3rd poll is still running when the deadline passes.
        var stubs = new StubActivities { IopHub = call => call <= 2 ? HubReply.Pending : call == 3 ? HubReply.Hang : HubReply.Answer };

        var outcome = await RunAsync(stubs, IopTxn, IopDeadline(3));

        Assert.Equal(TxnOutcome.IopReceivable, outcome.Outcome);
        Assert.Equal(2, stubs.IopDispositionActivities);
    }

    [Fact(Timeout = 60_000)]
    public async Task Low_confidence_plate_waits_for_human_review_update_and_returns_the_resolution()
    {
        var stubs = new StubActivities { PlateAccount = StubActivities.Account("ACCT-000777", "tok_visa_777") };
        var txn = TestData.Txn(plate: "A8C1234", confidence: 0.62);

        await TestData.RunWithWorkersAsync(fx.Env, stubs, async () =>
        {
            var handle = await fx.Env.Client.StartWorkflowAsync(
                (TollTransactionWorkflow wf) => wf.RunAsync(new TollTransactionInput(txn, TestData.Policy)),
                Options());
            await WaitForStatusAsync(handle, TxnStatuses.AwaitingPlateReview);

            // Validator rejects malformed input without touching history.
            var invalid = await Assert.ThrowsAsync<WorkflowUpdateFailedException>(() =>
                handle.ExecuteUpdateAsync(wf => wf.SubmitPlateReviewAsync(new PlateReviewDecision("rev-1", true, "abc", "TX"))));
            Assert.Contains("Plate number", invalid.InnerException!.Message);

            var result = await handle.ExecuteUpdateAsync(wf => wf.SubmitPlateReviewAsync(new PlateReviewDecision("rev-1", true, "ABC1234", "TX")));
            Assert.Equal("ACCT-000777", result.MatchedTo);

            var outcome = await handle.GetResultAsync();
            Assert.Equal(TxnOutcome.Paid, outcome.Outcome);
            Assert.Equal("rev-1", Assert.Single(stubs.Ledger).ReviewedBy);

            // A review that arrives after the workflow finished is refused by the server.
            await Assert.ThrowsAnyAsync<TemporalException>(() =>
                handle.ExecuteUpdateAsync(wf => wf.SubmitPlateReviewAsync(new PlateReviewDecision("rev-2", false, null, null))));
        });
    }

    [Fact(Timeout = 60_000)]
    public async Task Write_off_after_a_reviewer_correction_is_recorded_against_the_corrected_plate()
    {
        // Review finding 1.7: the detail named the reviewer's plate but the ledger reference kept the camera's misread
        // (UNBILLED:TX-A8C1234), putting the unbilled toll on another vehicle's balance.
        var stubs = new StubActivities { PlateAccount = null, Owner = null }; // no account, no DMV registration
        var txn = TestData.Txn(plate: "A8C1234", confidence: 0.62);

        await TestData.RunWithWorkersAsync(fx.Env, stubs, async () =>
        {
            var handle = await fx.Env.Client.StartWorkflowAsync(
                (TollTransactionWorkflow wf) => wf.RunAsync(new TollTransactionInput(txn, TestData.Policy)),
                Options());
            await WaitForStatusAsync(handle, TxnStatuses.AwaitingPlateReview);
            await handle.ExecuteUpdateAsync(wf => wf.SubmitPlateReviewAsync(new PlateReviewDecision("rev-1", true, "ABC1234", "TX")));

            var outcome = await handle.GetResultAsync();
            var posted = Assert.Single(stubs.Ledger);
            Assert.Equal(TxnOutcome.WrittenOff, outcome.Outcome);
            Assert.Equal("UNBILLED:TX-ABC1234", posted.AccountRef);
            Assert.Equal("UNBILLED:TX-ABC1234", outcome.AccountRef);
            Assert.Equal("No DMV registration found for TX-ABC1234", posted.Detail);
            Assert.Equal("A8C1234", posted.Transaction.PlateNumber); // the camera's read is still on the transaction
        });
    }

    [Fact(Timeout = 60_000)]
    public async Task Interop_rejection_without_a_full_plate_keeps_the_agency_reason()
    {
        // A plate number without a state can't be billed. The batch schema makes this impossible today; if it ever
        // happens, the write-off must still say why the home agency rejected the read.
        var stubs = new StubActivities { IopStatus = "Rejected" };
        var txn = TestData.Txn(transponder: "NTA-0000042", agency: "NTA") with { PlateState = null };

        var outcome = await RunAsync(stubs, txn);

        Assert.Equal(TxnOutcome.WrittenOff, outcome.Outcome);
        Assert.Equal("Home agency NTA rejected the read: Tag not valid at home agency", outcome.Detail);
        Assert.Equal("UNBILLED:NTA-0000042", outcome.AccountRef);
    }

    private static async Task WaitForStatusAsync(WorkflowHandle<TollTransactionWorkflow> handle, string status)
    {
        for (var i = 0; i < 100; i++)
        {
            if ((await handle.QueryAsync(wf => wf.GetView())).Status == status)
            {
                return;
            }

            await Task.Delay(100);
        }

        throw new TimeoutException($"Workflow never reached {status}");
    }
}

/// <summary>The 48-hour review SLA, verified in milliseconds thanks to the time-skipping test server.</summary>
[Collection(TimeSkippingCollection.Name)]
public class PlateReviewSlaTests(TimeSkippingFixture fx)
{
    [Fact(Timeout = 60_000)]
    public async Task Low_confidence_plate_is_written_off_when_the_48h_review_sla_expires()
    {
        var stubs = new StubActivities();
        var txn = TestData.Txn(plate: "A8C1234", confidence: 0.5);

        var input = new TollTransactionInput(txn, TestData.Policy with { PlateReviewTimeout = TimeSpan.FromHours(48) });

        // Time-skipping test server: the 48-hour durable timer fires instantly once the workflow is idle.
        TransactionOutcome? outcome = null;
        await TestData.RunWithWorkersAsync(fx.Env, stubs, async () =>
            outcome = await fx.Env.Client.ExecuteWorkflowAsync(
                (TollTransactionWorkflow wf) => wf.RunAsync(input),
                new WorkflowOptions($"txn-sla-{Guid.NewGuid():N}", TaskQueues.Orchestration)));

        Assert.NotNull(outcome);
        Assert.Equal(TxnOutcome.WrittenOff, outcome.Outcome);
        Assert.Contains("SLA", outcome.Detail);
        Assert.Empty(stubs.DmvLookups);
        Assert.Equal(TxnOutcome.WrittenOff, Assert.Single(stubs.Ledger).Outcome);
    }
}
