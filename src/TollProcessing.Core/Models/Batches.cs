using System.Text.Json.Serialization;

namespace TollProcessing.Core.Models;

public sealed record PollerInput(int MaxFilesPerPoll, ProcessingPolicy Policy);

public sealed record PollerResult(int FilesSeen, IReadOnlyList<string> Started, IReadOnlyList<string> AlreadyRunning, string? Error);

/// <summary>A file that is complete on the file service (its .sha256 sidecar - the "ready" marker - exists).</summary>
public sealed record ReadyFile(string FileName, long SizeBytes, string DeclaredSha256, DateTimeOffset LastModified);

public sealed record ListReadyFilesRequest(int MaxFiles);

public sealed record StageBatchRequest(string FileName, string DeclaredSha256);

[JsonConverter(typeof(JsonStringEnumConverter<StageOutcome>))]
public enum StageOutcome
{
    /// <summary>Validated and staged (or already staged by an earlier attempt of this same workflow).</summary>
    Staged,

    /// <summary>The exact same content was already fully processed (possibly under another file name).</summary>
    Duplicate,
}

public sealed record StageBatchResult(
    StageOutcome Outcome,
    string BatchId,
    string PlazaId,
    int TxnCount,
    long TotalAmountCents,
    string? DuplicateOfFile);

public sealed record FileDispositionRequest(string FileName, string ContentSha256, string ToFolder, string Event, string Reason, string? BatchId);

public sealed record LoadPageRequest(string BatchId, int AfterSeq, int Take);

public sealed record BatchStatusUpdate(string BatchId, string Status, int? DispatchedCount);

/// <summary>Carried across continue-as-new so the next run resumes exactly where the previous one stopped.</summary>
public sealed record BatchCheckpoint(
    string BatchId,
    string PlazaId,
    int TxnCount,
    long TotalAmountCents,
    int Cursor,
    int Dispatched,
    int AlreadyDispatched,
    int RunNumber);

public sealed record BatchFileInput(
    string FileName,
    string DeclaredSha256,
    ProcessingPolicy Policy,
    BatchCheckpoint? Checkpoint = null);

public sealed record BatchFileResult(
    string FileName,
    string Outcome,
    string? BatchId,
    int TxnCount,
    int Dispatched,
    int AlreadyDispatched,
    int Runs,
    string? Detail);

public sealed record BatchProgress(string FileName, string Stage, string? BatchId, int TxnCount, int Cursor, int RunNumber);
