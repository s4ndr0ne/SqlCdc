using System.Reflection;
using System.Threading.Channels;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging.Abstractions;

namespace SqlCdc.Tests;

public class BugFixAndImprovementTests
{
    [Fact]
    public void ConnectionFactory_PreservesExplicitEncryptSettings()
    {
        var unencrypted = new SqlCdcConnectionFactory("Server=.;Database=Test;Encrypt=False");
        var unencryptedBuilder = new SqlConnectionStringBuilder(unencrypted.ConnectionString);
        Assert.Equal(SqlConnectionEncryptOption.Optional, unencryptedBuilder.Encrypt);

        var strict = new SqlCdcConnectionFactory("Server=.;Database=Test;Encrypt=Strict");
        var strictBuilder = new SqlConnectionStringBuilder(strict.ConnectionString);
        Assert.Equal(SqlConnectionEncryptOption.Strict, strictBuilder.Encrypt);

        var defaultFactory = new SqlCdcConnectionFactory("Server=.;Database=Test");
        var defaultBuilder = new SqlConnectionStringBuilder(defaultFactory.ConnectionString);
        Assert.Equal(SqlConnectionEncryptOption.Mandatory, defaultBuilder.Encrypt);
    }

    [Theory]
    [InlineData(1, 1)]
    [InlineData(2, 4)]
    [InlineData(4, 4)]
    [InlineData(5, 16)]
    [InlineData(16, 16)]
    [InlineData(17, 64)]
    [InlineData(65, 256)]
    [InlineData(257, 500)]
    [InlineData(500, 500)]
    public void LsnBucketSize_MapsToFixedBucketSizes(int count, int expected)
    {
        Assert.Equal(expected, SqlCdcWatcher.LsnBucketSize(count));
    }

    [Fact]
    public void DeadLetterSink_Truncate_CapsAtMaxLength()
    {
        Assert.Equal("abc", SqlCdcDeadLetterSink.Truncate("abc", 10));
        Assert.Equal("abc", SqlCdcDeadLetterSink.Truncate("abcdef", 3));
        Assert.Equal(256, SqlCdcDeadLetterSink.Truncate(new string('x', 400), 256).Length);
    }

    [Fact]
    public void CdcChangePairer_SameSeqValInDifferentTransactions_PairsIndependently()
    {
        var lsn1 = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 1 };
        var lsn2 = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 2 };
        var sharedSeqVal = new byte[] { 0, 0, 0, 0, 0, 0, 0, 0, 0, 9 };
        var mask = new byte[] { 0b0000_0001 };

        var rows = new[]
        {
            new RawRow(lsn1, sharedSeqVal, 3, mask, new Dictionary<string, object?> { ["Id"] = 1 }),
            new RawRow(lsn2, sharedSeqVal, 3, mask, new Dictionary<string, object?> { ["Id"] = 2 }),
            new RawRow(lsn1, sharedSeqVal, 4, mask, new Dictionary<string, object?> { ["Id"] = 10 }),
            new RawRow(lsn2, sharedSeqVal, 4, mask, new Dictionary<string, object?> { ["Id"] = 20 }),
        };

        var changes = CdcChangePairer.Pair(
            "dbo", "Orders", "dbo_Orders", ["Id"], rows, new Dictionary<string, DateTime>()).ToList();

        Assert.Equal(2, changes.Count);
        Assert.Equal(1, changes[0].Before["Id"]);
        Assert.Equal(10, changes[0].After["Id"]);
        Assert.Equal(2, changes[1].Before["Id"]);
        Assert.Equal(20, changes[1].After["Id"]);
    }

    [Fact]
    public void CdcChange_Key_FormatsUppercaseHexWithDash()
    {
        var change = new CdcChange
        {
            CaptureInstance = "dbo_Orders",
            SourceSchema = "dbo",
            SourceTable = "Orders",
            Operation = CdcOperationType.Insert,
            StartLsn = [0x0A, 0xBC],
            SeqVal = [0x01, 0xFF],
            Before = new Dictionary<string, object?>(),
            After = new Dictionary<string, object?>(),
            UpdateMask = new Dictionary<string, bool>(),
        };

        Assert.Equal("0ABC-01FF", change.Key);
    }

    [Fact]
    public async Task HealthCheck_NewlyElectedLeaderWithNoPollYet_RespectsGraceWindow()
    {
        var options = new SqlCdcHealthCheckOptions { MaxTimeSinceLastPoll = TimeSpan.FromMinutes(1) };
        var tableWithNoPoll = new CdcTableStatus("dbo_Orders", "dbo", "Orders", 0, null, null, 0);

        var justElected = new CdcWatcherStatus("orders", true, true, 0, [tableWithNoPoll])
        {
            LeaderSince = DateTimeOffset.UtcNow - TimeSpan.FromSeconds(5),
        };
        var healthyResult = await new SqlCdcHealthCheck(() => justElected, options)
            .CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Healthy, healthyResult.Status);

        var leaderTooLongWithoutPoll = new CdcWatcherStatus("orders", true, true, 0, [tableWithNoPoll])
        {
            LeaderSince = DateTimeOffset.UtcNow - TimeSpan.FromMinutes(2),
        };
        var degradedResult = await new SqlCdcHealthCheck(() => leaderTooLongWithoutPoll, options)
            .CheckHealthAsync(new HealthCheckContext());
        Assert.Equal(HealthStatus.Degraded, degradedResult.Status);
    }

    [Fact]
    public async Task FinishStopAsync_FromStaleGeneration_DoesNotCorruptNewerRun()
    {
        var lease = new CountingLeaseProvider();
        var options = new CdcWatcherOptions
        {
            ConnectionString = "Server=.;Database=x;Encrypt=True",
            Tables = [new CdcTableSubscription("dbo", "Orders")],
        };

        await using var watcher = new SqlCdcWatcher(
            options,
            new InMemoryCdcStateStore(),
            leaseProvider: lease,
            ownsLeaseProvider: false,
            connections: new StubConnectionFactory());

        var oldChannel = watcher.Channel;
        var newChannel = Channel.CreateBounded<CdcChange>(10);
        var lifecycle = (WatcherLifecycleCoordinator)typeof(SqlCdcWatcher)
            .GetField("_lifecycle", BindingFlags.Instance | BindingFlags.NonPublic)!
            .GetValue(watcher)!;
        lifecycle.TransitionTo(WatcherLifecycleState.Running);

        typeof(SqlCdcWatcher).GetField("_channel", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(watcher, newChannel);
        typeof(SqlCdcWatcher).GetField("_runGeneration", BindingFlags.Instance | BindingFlags.NonPublic)!.SetValue(watcher, 2L);

        var finishStop = typeof(SqlCdcWatcher).GetMethod("FinishStopAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var stillSameGeneration = await (Task<bool>)finishStop.Invoke(
            watcher, [null, null, oldChannel, 1L, false])!;

        Assert.False(stillSameGeneration);
        Assert.True(oldChannel.Reader.Completion.IsCompleted);
        Assert.False(newChannel.Reader.Completion.IsCompleted);
        Assert.True(watcher.IsRunning);
        Assert.Equal(0, lease.Releases);
    }

    [CdcTable("Orders")]
    private sealed class OrdersOnlyBatchHandler : ICdcBatchChangeHandler
    {
        public List<IReadOnlyList<CdcChange>> Batches { get; } = new();

        public Task HandleBatchAsync(IReadOnlyList<CdcChange> changes, CancellationToken cancellationToken = default)
        {
            Batches.Add(changes);
            return Task.CompletedTask;
        }
    }

    private sealed class NoOpDeadLetterSink : ICdcDeadLetterSink
    {
        public Task WriteAsync(CdcDeadLetter deadLetter, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    [Fact]
    public async Task HostedService_BatchHandler_FiltersByCdcTableAttribute()
    {
        var services = new ServiceCollection();
        var watcher = SqlCdcWatcherBuilder.Create()
            .UseConnectionString("Server=.;Database=x;Encrypt=True")
            .WatchTable("dbo", "Orders")
            .WatchTable("dbo", "Customers")
            .UseStateStore(new InMemoryCdcStateStore())
            .Build();

        var batchHandler = new OrdersOnlyBatchHandler();
        services.AddSingleton(batchHandler);
        services.AddScoped<ICdcBatchChangeHandler>(sp => sp.GetRequiredService<OrdersOnlyBatchHandler>());
        var sink = new NoOpDeadLetterSink();
        services.AddSingleton<ICdcDeadLetterSink>(sink);

        var sp = services.BuildServiceProvider();
        var hostedService = new SqlCdcHostedService(
            watcher,
            sp.GetRequiredService<IServiceScopeFactory>(),
            NullLogger<SqlCdcHostedService>.Instance,
            sink);

        var orderChange = new CdcChange
        {
            CaptureInstance = "dbo_Orders",
            SourceSchema = "dbo",
            SourceTable = "Orders",
            Operation = CdcOperationType.Insert,
            StartLsn = [1],
            SeqVal = [1],
            Before = new Dictionary<string, object?>(),
            After = new Dictionary<string, object?> { ["Id"] = 1 },
            UpdateMask = new Dictionary<string, bool>(),
        };

        var customerChange = new CdcChange
        {
            CaptureInstance = "dbo_Customers",
            SourceSchema = "dbo",
            SourceTable = "Customers",
            Operation = CdcOperationType.Insert,
            StartLsn = [2],
            SeqVal = [2],
            Before = new Dictionary<string, object?>(),
            After = new Dictionary<string, object?> { ["Id"] = 2 },
            UpdateMask = new Dictionary<string, bool>(),
        };

        var dispatchBatch = typeof(SqlCdcHostedService).GetMethod(
            "DispatchBatchAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;

        await (Task)dispatchBatch.Invoke(hostedService, [new List<CdcChange> { orderChange, customerChange }, CancellationToken.None])!;

        var received = Assert.Single(batchHandler.Batches);
        var single = Assert.Single(received);
        Assert.Equal("Orders", single.SourceTable);

        // Batch with only non-matching changes should not invoke the handler at all
        await (Task)dispatchBatch.Invoke(hostedService, [new List<CdcChange> { customerChange }, CancellationToken.None])!;
        Assert.Single(batchHandler.Batches);
    }

    [Theory]
    [InlineData("", "Orders")]
    [InlineData(" ", "Orders")]
    [InlineData("dbo", "")]
    [InlineData("dbo", " ")]
    public void Builder_WatchTable_RejectsBlankSchemaOrTable(string schema, string table)
    {
        var builder = SqlCdcWatcherBuilder.Create();
        Assert.Throws<ArgumentException>(() => builder.WatchTable(schema, table));
        Assert.Throws<ArgumentException>(() => builder.WatchTable(schema, table, null, null));
        Assert.Throws<ArgumentException>(() => builder.WatchTables((schema, table)));
    }

    private sealed class CountingLeaseProvider : ICdcLeaseProvider
    {
        public int Releases;
        public Task<bool> TryAcquireAsync(CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task<bool> IsHeldAsync(CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task ReleaseAsync(CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref Releases);
            return Task.CompletedTask;
        }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StubConnectionFactory : ICdcConnectionFactory
    {
        public Task<SqlConnection> OpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
