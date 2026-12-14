using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using SqlCdc;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Registers a <see cref="SqlCdcWatcher"/> and the hosted service that runs it.
/// </summary>
public static class SqlCdcServiceCollectionExtensions
{
    /// <summary>
    /// Registers a singleton <see cref="SqlCdcWatcher"/> plus an <see cref="IHostedService"/> that
    /// starts it with the host and stops it on shutdown.
    /// </summary>
    /// <remarks>
    /// The logger and, when registered, the <see cref="ICdcStateStore"/> are taken from the service
    /// provider; anything set inside <paramref name="configure"/> overrides them. Register handlers
    /// with <see cref="AddCdcChangeHandler{THandler}(IServiceCollection)"/> to have events dispatched automatically,
    /// otherwise inject <see cref="SqlCdcWatcher"/> and read its <see cref="SqlCdcWatcher.Changes"/>.
    /// </remarks>
    public static IServiceCollection AddSqlCdc(this IServiceCollection services, Action<SqlCdcWatcherBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        return AddSqlCdcCore(services, configuration: null, configure);
    }

    /// <summary>
    /// Registers the watcher from a configuration section, so connection strings and tuning live
    /// in appsettings, environment variables or a secret store rather than in code.
    /// </summary>
    /// <param name="services">The service collection.</param>
    /// <param name="configuration">
    /// The <c>SqlCdc</c> section, for example <c>builder.Configuration.GetSection("SqlCdc")</c>.
    /// See <see cref="SqlCdcConfiguration"/> for the shape it is bound to.
    /// </param>
    /// <param name="configure">
    /// Optional extra configuration, applied after the section — use it for anything that cannot
    /// be expressed in configuration, such as a state store instance. Settings made here win.
    /// </param>
    /// <remarks>
    /// The watcher is built when the host starts, so a section that is missing a connection
    /// string or a table fails startup rather than failing quietly at the first poll.
    /// </remarks>
    public static IServiceCollection AddSqlCdc(
        this IServiceCollection services,
        IConfiguration configuration,
        Action<SqlCdcWatcherBuilder>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        if (configuration is IConfigurationSection section && !section.Exists())
        {
            throw new InvalidOperationException(
                $"The configuration section '{section.Path}' does not exist. Add it, or configure SqlCdc in code.");
        }

        return AddSqlCdcCore(services, configuration, configure);
    }

    /// <summary>
    /// Registers a named (keyed) singleton <see cref="SqlCdcWatcher"/> plus a dedicated
    /// <see cref="IHostedService"/> that runs it, allowing multiple watchers to coexist in the same
    /// DI container. Resolve the watcher via <c>[FromKeyedServices(name)]</c> or
    /// <c>GetRequiredKeyedService&lt;SqlCdcWatcher&gt;(name)</c>.
    /// </summary>
    /// <remarks>
    /// The watcher's <see cref="SqlCdcWatcherBuilder.WithName">name</see> defaults to
    /// <paramref name="name"/>, so its metrics, health data and default lease are isolated from
    /// other watchers. Keyed <see cref="ICdcStateStore"/>, <see cref="ICdcLeaseProvider"/>,
    /// <see cref="ICdcConnectionFactory"/> and <see cref="ICdcDeadLetterSink"/> registrations under
    /// <paramref name="name"/> take precedence over non-keyed ones. Register handlers for this
    /// watcher with <see cref="AddKeyedCdcChangeHandler{THandler}(IServiceCollection, string)"/> or
    /// <see cref="AddKeyedCdcBatchChangeHandler{THandler}(IServiceCollection, string)"/>.
    /// </remarks>
    public static IServiceCollection AddKeyedSqlCdc(
        this IServiceCollection services,
        string name,
        Action<SqlCdcWatcherBuilder> configure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(configure);

        return AddKeyedSqlCdcCore(services, name, configuration: null, configure);
    }

    /// <summary>
    /// Registers a named (keyed) <see cref="SqlCdcWatcher"/> from a configuration section, allowing
    /// multiple watchers to coexist in the same DI container.
    /// </summary>
    public static IServiceCollection AddKeyedSqlCdc(
        this IServiceCollection services,
        string name,
        IConfiguration configuration,
        Action<SqlCdcWatcherBuilder>? configure = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        ArgumentNullException.ThrowIfNull(configuration);

        if (configuration is IConfigurationSection section && !section.Exists())
        {
            throw new InvalidOperationException(
                $"The configuration section '{section.Path}' does not exist. Add it, or configure SqlCdc in code.");
        }

        return AddKeyedSqlCdcCore(services, name, configuration, configure);
    }

    private static IServiceCollection AddSqlCdcCore(
        IServiceCollection services,
        IConfiguration? configuration,
        Action<SqlCdcWatcherBuilder>? configure)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton(sp => BuildWatcher(sp, name: null, configuration, configure));
        services.AddHostedService<SqlCdcHostedService>();
        return services;
    }

    private static IServiceCollection AddKeyedSqlCdcCore(
        IServiceCollection services,
        string name,
        IConfiguration? configuration,
        Action<SqlCdcWatcherBuilder>? configure)
    {
        ArgumentNullException.ThrowIfNull(services);

        var alreadyRegistered = services.Any(d =>
            d.IsKeyedService
            && d.ServiceType == typeof(SqlCdcWatcher)
            && Equals(d.ServiceKey, name));
        if (alreadyRegistered)
        {
            return services;
        }

        services.AddKeyedSingleton(name, (sp, _) => BuildWatcher(sp, name, configuration, configure));
        services.AddSingleton<IHostedService>(sp => new SqlCdcHostedService(
            sp.GetRequiredKeyedService<SqlCdcWatcher>(name),
            sp.GetRequiredService<IServiceScopeFactory>(),
            sp.GetService<ILogger<SqlCdcHostedService>>() ?? NullLogger<SqlCdcHostedService>.Instance,
            sp.GetKeyedService<ICdcDeadLetterSink>(name) ?? sp.GetService<ICdcDeadLetterSink>(),
            watcherKey: name));
        return services;
    }

    private static SqlCdcWatcher BuildWatcher(
        IServiceProvider sp,
        string? name,
        IConfiguration? configuration,
        Action<SqlCdcWatcherBuilder>? configure)
    {
        var builder = SqlCdcWatcherBuilder.Create();
        if (name is not null)
        {
            builder.WithName(name);
        }

        var loggerFactory = sp.GetService<ILoggerFactory>();
        if (loggerFactory is not null)
        {
            builder.UseLogger(loggerFactory.CreateLogger<SqlCdcWatcher>());
        }

        var stateStore = name is not null
            ? sp.GetKeyedService<ICdcStateStore>(name) ?? sp.GetService<ICdcStateStore>()
            : sp.GetService<ICdcStateStore>();
        if (stateStore is not null)
        {
            builder.UseStateStore(stateStore);
        }

        var leaseProvider = name is not null
            ? sp.GetKeyedService<ICdcLeaseProvider>(name) ?? sp.GetService<ICdcLeaseProvider>()
            : sp.GetService<ICdcLeaseProvider>();
        if (leaseProvider is not null)
        {
            builder.UseLeaseProvider(leaseProvider);
        }

        var connectionFactory = name is not null
            ? sp.GetKeyedService<ICdcConnectionFactory>(name) ?? sp.GetService<ICdcConnectionFactory>()
            : sp.GetService<ICdcConnectionFactory>();
        if (connectionFactory is not null)
        {
            builder.UseConnectionFactory(connectionFactory);
        }

        // Configuration first, then the delegate: code wins over the section, and both win
        // over what was resolved from the container.
        var boundConfiguration = configuration?.Get<SqlCdcConfiguration>();
        if (boundConfiguration is not null)
        {
            // The section deciding about election — turning the built-in one on, naming its
            // lease, or turning election off — would silently discard the custom provider
            // registered above. That contradiction is a configuration mistake, and it fails
            // startup with both sides named rather than running with the wrong one.
            if (leaseProvider is not null &&
                (boundConfiguration.SingleActiveInstance is not null ||
                 !string.IsNullOrWhiteSpace(boundConfiguration.LeaseName)))
            {
                throw new InvalidOperationException(
                    $"The SqlCdc configuration section sets SingleActiveInstance/LeaseName, but an " +
                    $"{nameof(ICdcLeaseProvider)} ({leaseProvider.GetType().Name}) is also registered in the " +
                    "container. Use one or the other: remove the registration, or drop the setting from the " +
                    "section.");
            }

            boundConfiguration.ApplyTo(builder);
        }

        configure?.Invoke(builder);
        return builder.Build();
    }

    /// <summary>
    /// Registers a scoped <see cref="ICdcChangeHandler"/>. Every registered handler receives
    /// every change, in registration order.
    /// </summary>
    public static IServiceCollection AddCdcChangeHandler<THandler>(this IServiceCollection services)
        where THandler : class, ICdcChangeHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddScoped<ICdcChangeHandler, THandler>();
        return services;
    }

    /// <summary>
    /// Registers a scoped <see cref="ICdcChangeHandler"/> that only receives changes from the specified table.
    /// </summary>
    public static IServiceCollection AddCdcChangeHandler<THandler>(
        this IServiceCollection services,
        string? schema,
        string table)
        where THandler : class, ICdcChangeHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);

        services.AddScoped<THandler>();
        services.AddScoped<ICdcChangeHandler>(sp =>
            new TableBoundChangeHandler<THandler>(sp.GetRequiredService<THandler>(), schema, table));
        return services;
    }

    /// <summary>
    /// Registers a scoped <see cref="ICdcChangeHandler"/> that only receives changes from the specified table in any schema.
    /// </summary>
    public static IServiceCollection AddCdcChangeHandler<THandler>(
        this IServiceCollection services,
        string table)
        where THandler : class, ICdcChangeHandler =>
        AddCdcChangeHandler<THandler>(services, schema: null, table);

    /// <summary>
    /// Registers a scoped <see cref="ICdcBatchChangeHandler"/>. Registered batch handlers receive
    /// batches of changes together.
    /// </summary>
    public static IServiceCollection AddCdcBatchChangeHandler<THandler>(this IServiceCollection services)
        where THandler : class, ICdcBatchChangeHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        services.AddScoped<ICdcBatchChangeHandler, THandler>();
        return services;
    }

    /// <summary>
    /// Registers where changes go when a handler has used up its attempts. Without a sink they are
    /// logged and dropped. Pair it with <see cref="SqlCdcWatcherBuilder.WithHandlerRetry"/>.
    /// </summary>
    public static IServiceCollection AddCdcDeadLetterSink<TSink>(this IServiceCollection services)
        where TSink : class, ICdcDeadLetterSink
    {
        ArgumentNullException.ThrowIfNull(services);
        services.TryAddSingleton<ICdcDeadLetterSink, TSink>();
        return services;
    }

    /// <inheritdoc cref="AddCdcDeadLetterSink{TSink}(IServiceCollection)"/>
    public static IServiceCollection AddCdcDeadLetterSink(this IServiceCollection services, ICdcDeadLetterSink sink)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(sink);

        services.TryAddSingleton(sink);
        return services;
    }

    /// <summary>
    /// Registers a scoped <see cref="ICdcChangeHandler"/> bound to the keyed watcher identified by
    /// <paramref name="watcherName"/>.
    /// </summary>
    public static IServiceCollection AddKeyedCdcChangeHandler<THandler>(
        this IServiceCollection services,
        string watcherName)
        where THandler : class, ICdcChangeHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(watcherName);

        services.AddKeyedScoped<ICdcChangeHandler, THandler>(watcherName);
        return services;
    }

    /// <summary>
    /// Registers a scoped <see cref="ICdcChangeHandler"/> bound to the keyed watcher identified by
    /// <paramref name="watcherName"/> that only receives changes from the specified table.
    /// </summary>
    public static IServiceCollection AddKeyedCdcChangeHandler<THandler>(
        this IServiceCollection services,
        string watcherName,
        string? schema,
        string table)
        where THandler : class, ICdcChangeHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(watcherName);
        ArgumentException.ThrowIfNullOrWhiteSpace(table);

        services.TryAddScoped<THandler>();
        services.AddKeyedScoped<ICdcChangeHandler>(watcherName, (sp, _) =>
            new TableBoundChangeHandler<THandler>(sp.GetRequiredService<THandler>(), schema, table));
        return services;
    }

    /// <summary>
    /// Registers a scoped <see cref="ICdcChangeHandler"/> bound to the keyed watcher identified by
    /// <paramref name="watcherName"/> that only receives changes from the specified table in any schema.
    /// </summary>
    public static IServiceCollection AddKeyedCdcChangeHandler<THandler>(
        this IServiceCollection services,
        string watcherName,
        string table)
        where THandler : class, ICdcChangeHandler =>
        AddKeyedCdcChangeHandler<THandler>(services, watcherName, schema: null, table);

    /// <summary>
    /// Registers a scoped <see cref="ICdcBatchChangeHandler"/> bound to the keyed watcher identified
    /// by <paramref name="watcherName"/>.
    /// </summary>
    public static IServiceCollection AddKeyedCdcBatchChangeHandler<THandler>(
        this IServiceCollection services,
        string watcherName)
        where THandler : class, ICdcBatchChangeHandler
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(watcherName);

        services.AddKeyedScoped<ICdcBatchChangeHandler, THandler>(watcherName);
        return services;
    }

    /// <summary>
    /// Registers a dead-letter sink for the keyed watcher identified by <paramref name="watcherName"/>.
    /// </summary>
    public static IServiceCollection AddKeyedCdcDeadLetterSink<TSink>(
        this IServiceCollection services,
        string watcherName)
        where TSink : class, ICdcDeadLetterSink
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(watcherName);

        services.TryAddKeyedSingleton<ICdcDeadLetterSink, TSink>(watcherName);
        return services;
    }

    /// <inheritdoc cref="AddKeyedCdcDeadLetterSink{TSink}(IServiceCollection, string)"/>
    public static IServiceCollection AddKeyedCdcDeadLetterSink(
        this IServiceCollection services,
        string watcherName,
        ICdcDeadLetterSink sink)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(watcherName);
        ArgumentNullException.ThrowIfNull(sink);

        services.TryAddKeyedSingleton(watcherName, sink);
        return services;
    }
}

internal interface ITableBoundChangeHandler : ICdcTableChangeHandler
{
    Type HandlerType { get; }
}

internal sealed class TableBoundChangeHandler<THandler> : ITableBoundChangeHandler
    where THandler : class, ICdcChangeHandler
{
    private readonly THandler _inner;

    public TableBoundChangeHandler(THandler inner, string? schema, string table)
    {
        _inner = inner;
        SourceSchema = schema;
        SourceTable = table;
    }

    public Type HandlerType => typeof(THandler);
    public string? SourceSchema { get; }
    public string SourceTable { get; }

    public Task HandleAsync(CdcChange change, CancellationToken cancellationToken = default) =>
        _inner.HandleAsync(change, cancellationToken);
}
