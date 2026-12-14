using System.Reflection;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace SqlCdc.Tests;

public class KeyedMultiWatcherTests
{
    private const string ConnectionString = "Server=.;Database=Sales;Encrypt=True";

    [Fact]
    public void AddKeyedSqlCdc_RegistersMultipleIndependentWatchersAndHostedServices()
    {
        var services = new ServiceCollection();
        services.AddKeyedSqlCdc("orders", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Orders"));
        services.AddKeyedSqlCdc("inventory", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Stock"));

        var sp = services.BuildServiceProvider();
        var orders = sp.GetRequiredKeyedService<SqlCdcWatcher>("orders");
        var inventory = sp.GetRequiredKeyedService<SqlCdcWatcher>("inventory");

        Assert.NotSame(orders, inventory);
        Assert.Equal("orders", orders.Name);
        Assert.Equal("inventory", inventory.Name);
        Assert.Equal("SqlCdc:orders", Assert.IsType<SqlApplicationLockLeaseProvider>(orders.LeaseProvider).ResourceName);
        Assert.Equal("SqlCdc:inventory", Assert.IsType<SqlApplicationLockLeaseProvider>(inventory.LeaseProvider).ResourceName);

        var hostedServices = sp.GetServices<IHostedService>().OfType<SqlCdcHostedService>().ToList();
        Assert.Equal(2, hostedServices.Count);
    }

    [Fact]
    public void AddKeyedSqlCdc_RegisteringSameNameTwice_IsIdempotent()
    {
        var services = new ServiceCollection();
        services.AddKeyedSqlCdc("orders", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Orders"));
        services.AddKeyedSqlCdc("orders", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Other"));

        var sp = services.BuildServiceProvider();
        var watcher = sp.GetRequiredKeyedService<SqlCdcWatcher>("orders");
        Assert.Equal("Orders", Assert.Single(watcher.Options.Tables).Table);
        Assert.Single(sp.GetServices<IHostedService>().OfType<SqlCdcHostedService>());
    }

    [Fact]
    public void AddKeyedSqlCdc_PrefersKeyedDependenciesAndFallsBackToShared()
    {
        var sharedStore = new InMemoryCdcStateStore();
        var ordersStore = new InMemoryCdcStateStore();

        var services = new ServiceCollection();
        services.AddSingleton<ICdcStateStore>(sharedStore);
        services.AddKeyedSingleton<ICdcStateStore>("orders", ordersStore);

        services.AddKeyedSqlCdc("orders", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Orders"));
        services.AddKeyedSqlCdc("inventory", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Stock"));

        var sp = services.BuildServiceProvider();
        Assert.Same(ordersStore, sp.GetRequiredKeyedService<SqlCdcWatcher>("orders").StateStore);
        Assert.Same(sharedStore, sp.GetRequiredKeyedService<SqlCdcWatcher>("inventory").StateStore);
    }

    [Fact]
    public async Task AddKeyedCdcHandlers_AreIsolatedPerWatcher()
    {
        var ordersLog = new List<CdcChange>();
        var inventoryLog = new List<CdcChange>();

        var services = new ServiceCollection();
        services.AddSingleton(new RecordingHandler(ordersLog));
        services.AddSingleton(new SecondaryRecordingHandler(inventoryLog));

        services.AddKeyedCdcDeadLetterSink("orders", new NoOpDeadLetterSink());
        services.AddKeyedCdcDeadLetterSink("inventory", new NoOpDeadLetterSink());

        services.AddKeyedSqlCdc("orders", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Orders"));
        services.AddKeyedSqlCdc("inventory", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Stock"));

        services.AddKeyedScoped<ICdcChangeHandler>("orders", (sp, _) => sp.GetRequiredService<RecordingHandler>());
        services.AddKeyedScoped<ICdcChangeHandler>("inventory", (sp, _) => sp.GetRequiredService<SecondaryRecordingHandler>());

        var sp = services.BuildServiceProvider();
        var hostedServices = sp.GetServices<IHostedService>().OfType<SqlCdcHostedService>().ToList();
        Assert.Equal(2, hostedServices.Count);

        var change = new CdcChange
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

        var dispatch = typeof(SqlCdcHostedService).GetMethod("DispatchAsync", BindingFlags.Instance | BindingFlags.NonPublic)!;
        await (Task)dispatch.Invoke(hostedServices[0], [change, CancellationToken.None])!;

        Assert.Single(ordersLog);
        Assert.Empty(inventoryLog);
    }

    [Fact]
    public void AddKeyedSqlCdc_FromConfiguration_BindsAndUsesKeyAsDefaultName()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["OrdersCdc:ConnectionString"] = ConnectionString,
            ["OrdersCdc:Tables:0:Table"] = "Orders",
            ["OrdersCdc:BatchSize"] = "250",
        }).Build();

        var services = new ServiceCollection();
        services.AddKeyedSqlCdc("orders", configuration.GetSection("OrdersCdc"));

        var sp = services.BuildServiceProvider();
        var watcher = sp.GetRequiredKeyedService<SqlCdcWatcher>("orders");
        Assert.Equal("orders", watcher.Name);
        Assert.Equal(250, watcher.Options.BatchSize);
    }

    [Fact]
    public async Task AddKeyedSqlCdc_HealthChecks_ResolveEachKeyedWatcher()
    {
        var services = new ServiceCollection();
        services.AddKeyedSqlCdc("orders", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Orders"));
        services.AddKeyedSqlCdc("inventory", cdc => cdc
            .UseConnectionString(ConnectionString)
            .WatchTable("dbo", "Stock"));

        services.AddHealthChecks()
            .AddKeyedSqlCdc("orders")
            .AddKeyedSqlCdc("inventory", name: "custom-inventory");

        var sp = services.BuildServiceProvider();
        var registrations = sp.GetRequiredService<IOptions<HealthCheckServiceOptions>>().Value.Registrations.ToList();

        Assert.Contains(registrations, r => r.Name == "sqlcdc:orders");
        Assert.Contains(registrations, r => r.Name == "custom-inventory");

        var ordersCheck = registrations.Single(r => r.Name == "sqlcdc:orders").Factory(sp);
        var result = await ordersCheck.CheckHealthAsync(new HealthCheckContext());
        Assert.Equal("orders", result.Data["watcher"]);
    }

    private sealed class RecordingHandler(List<CdcChange> target) : ICdcChangeHandler
    {
        public Task HandleAsync(CdcChange change, CancellationToken cancellationToken = default)
        {
            target.Add(change);
            return Task.CompletedTask;
        }
    }

    private sealed class SecondaryRecordingHandler(List<CdcChange> target) : ICdcChangeHandler
    {
        public Task HandleAsync(CdcChange change, CancellationToken cancellationToken = default)
        {
            target.Add(change);
            return Task.CompletedTask;
        }
    }

    private sealed class NoOpDeadLetterSink : ICdcDeadLetterSink
    {
        public Task WriteAsync(CdcDeadLetter deadLetter, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }
}
