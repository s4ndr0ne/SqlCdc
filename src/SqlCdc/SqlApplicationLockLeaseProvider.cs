using System.Data;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace SqlCdc;

/// <summary>
/// Elects a single active watcher with a SQL Server session-scoped application lock
/// (<c>sp_getapplock</c>) held on a dedicated connection.
/// </summary>
/// <remarks>
/// SQL Server drops the lock as soon as that connection goes away, so a crashed, killed or
/// network-partitioned instance loses the lease on its own. There is no expiry to tune and no
/// clock to keep in sync between instances, and two instances can never hold the lease at once:
/// the failover window is exactly how long SQL Server takes to notice the dead session.
/// </remarks>
public sealed class SqlApplicationLockLeaseProvider : ICdcLeaseProvider
{
    /// <summary>Lease name used when none is given. Instances sharing a name elect one leader.</summary>
    public const string DefaultLeaseName = "SqlCdc";

    /// <summary>Application lock resource names are limited to 255 characters by SQL Server.</summary>
    private const int MaxResourceLength = 255;

    private readonly ICdcConnectionFactory _connections;
    private readonly string _resource;
    private readonly ILogger _logger;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly int _commandTimeoutSeconds;
    private SqlConnection? _connection;
    private int _disposed;

    /// <summary>
    /// Creates a lease provider for the database the connection string points at. The lease is
    /// scoped to that database, so watchers on different databases never contend.
    /// </summary>
    /// <param name="connectionString">Connection string to the CDC-enabled database.</param>
    /// <param name="leaseName">Name shared by the instances that elect a leader between them.</param>
    /// <param name="logger">Optional logger for lease transitions.</param>
    public SqlApplicationLockLeaseProvider(
        string connectionString,
        string leaseName = DefaultLeaseName,
        ILogger? logger = null)
        : this(new SqlCdcConnectionFactory(connectionString), leaseName, logger)
    {
    }

    /// <summary>
    /// Creates a lease provider that opens its connection through the given factory, so the lease
    /// authenticates the same way as the rest of the pipeline.
    /// </summary>
    /// <param name="connections">Factory for the connection the lease is held on.</param>
    /// <param name="leaseName">Name shared by the instances that elect a leader between them.</param>
    /// <param name="logger">Optional logger for lease transitions.</param>
    public SqlApplicationLockLeaseProvider(
        ICdcConnectionFactory connections,
        string leaseName = DefaultLeaseName,
        ILogger? logger = null)
        : this(connections, leaseName, logger, commandTimeout: null)
    {
    }

    /// <summary>
    /// Internal overload so the watcher can share its configured command timeout with the lease's
    /// own SQL round-trips. <paramref name="commandTimeout"/> is in seconds; <c>null</c> uses a
    /// default bounded timeout so a hung server cannot stall shutdown forever.
    /// </summary>
    internal SqlApplicationLockLeaseProvider(
        ICdcConnectionFactory connections,
        string leaseName,
        ILogger? logger,
        TimeSpan? commandTimeout)
    {
        ArgumentNullException.ThrowIfNull(connections);
        ArgumentException.ThrowIfNullOrWhiteSpace(leaseName);

        _resource = $"SqlCdc:{leaseName}";
        if (_resource.Length > MaxResourceLength)
        {
            throw new ArgumentException(
                $"The lease name is too long: the resource name '{_resource}' exceeds {MaxResourceLength} characters.",
                nameof(leaseName));
        }

        _commandTimeoutSeconds = commandTimeout is { } timeout
            ? (int)Math.Clamp(Math.Ceiling(timeout.TotalSeconds), 1, int.MaxValue)
            // No configured timeout: bound it so a DB that stops answering cannot hang a shutdown
            // through the lease-release round-trip, which StopAsync waits on without a token.
            : 30;

        // Pooling is turned off for this one connection: a pooled connection only releases its
        // session locks when the pool resets it on the next use, which would delay failover after
        // a graceful stop. Unpooled, closing the connection ends the session immediately. A custom
        // factory owns its own connection string, so there the explicit release has to carry it.
        _connections = connections is SqlCdcConnectionFactory sqlFactory
            ? sqlFactory.WithConnectionString(b => b.Pooling = false)
            : connections;
        _logger = logger ?? NullLogger<SqlApplicationLockLeaseProvider>.Instance;

    }

    /// <summary>The application lock resource this provider contends on.</summary>
    public string ResourceName => _resource;

    public async Task<bool> TryAcquireAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await _gate.WaitAsync(cancellationToken);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            if (_connection is not null)
            {
                if (_connection.State == ConnectionState.Open)
                {
                    return true;
                }

                await DropConnectionAsync();
            }

            var connection = await _connections.OpenConnectionAsync(cancellationToken);
            try
            {
                await using var cmd = new SqlCommand("sys.sp_getapplock", connection)
                {
                    CommandType = CommandType.StoredProcedure,
                    CommandTimeout = _commandTimeoutSeconds,
                };
                cmd.Parameters.Add("@Resource", SqlDbType.NVarChar, MaxResourceLength).Value = _resource;
                cmd.Parameters.Add("@LockMode", SqlDbType.NVarChar, 32).Value = "Exclusive";
                cmd.Parameters.Add("@LockOwner", SqlDbType.NVarChar, 32).Value = "Session";
                cmd.Parameters.Add("@LockTimeout", SqlDbType.Int).Value = 0;
                var returnValue = cmd.Parameters.Add("@Result", SqlDbType.Int);
                returnValue.Direction = ParameterDirection.ReturnValue;

                await cmd.ExecuteNonQueryAsync(cancellationToken);

                // 0: granted synchronously, 1: granted after waiting.
                // -1: timeout (held by another session, expected standby state).
                // < -1: call error, deadlock, or parameter failure (e.g. -999).
                var result = returnValue.Value as int? ?? -999;
                if (result < -1)
                {
                    await connection.DisposeAsync();
                    throw new InvalidOperationException(
                        $"Failed to acquire application lock '{_resource}': sys.sp_getapplock returned error code {result}.");
                }

                if (result == -1)
                {
                    await connection.DisposeAsync();
                    return false;
                }

                _connection = connection;
                _logger.LogDebug("Acquired the application lock {Resource}", _resource);
                return true;
            }
            catch
            {
                await connection.DisposeAsync();
                throw;
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<bool> IsHeldAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await _gate.WaitAsync(cancellationToken);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            if (_connection is null)
            {
                return false;
            }

            if (_connection.State != ConnectionState.Open)
            {
                await DropConnectionAsync();
                return false;
            }

            try
            {
                // Doubles as a keepalive: a broken connection surfaces here rather than on the
                // next poll, and APPLOCK_MODE reports what this very session holds.
                await using var cmd = new SqlCommand(
                    "SELECT APPLOCK_MODE('public', @resource, 'Session');", _connection)
                {
                    CommandTimeout = _commandTimeoutSeconds,
                };
                cmd.Parameters.Add("@resource", SqlDbType.NVarChar, MaxResourceLength).Value = _resource;

                var mode = await cmd.ExecuteScalarAsync(cancellationToken) as string;
                if (string.Equals(mode, "Exclusive", StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }

                _logger.LogWarning(
                    "The application lock {Resource} is no longer held by this session (mode {Mode})",
                    _resource, mode ?? "NoLock");
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (SqlException ex)
            {
                // The lease lives on this connection: if it is unusable the lease is gone, whatever
                // the reason. Reporting it as lost is what lets another instance take over.
                _logger.LogWarning(ex, "The connection holding the application lock {Resource} failed", _resource);
            }
            catch (ObjectDisposedException ex)
            {
                _logger.LogWarning(ex, "The connection holding the application lock {Resource} failed", _resource);
            }
            catch (InvalidOperationException ex)
            {
                _logger.LogWarning(ex, "The connection holding the application lock {Resource} failed", _resource);
            }

            await DropConnectionAsync();
            return false;
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task ReleaseAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        try
        {
            await _gate.WaitAsync(cancellationToken);
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        try
        {
            await ReleaseCoreAsync(cancellationToken);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _gate.WaitAsync();
        try
        {
            await ReleaseCoreAsync(CancellationToken.None);
        }
        finally
        {
            _gate.Release();
        }

        _gate.Dispose();
    }

    private async Task ReleaseCoreAsync(CancellationToken cancellationToken)
    {
        var connection = _connection;
        if (connection is null)
        {
            return;
        }

        void ClearPoolAfterReleaseFailure(Exception exception)
        {
            // Closing an unpooled connection releases the lock anyway. A pooled one — a custom
            // factory may hand those out — would go back to the pool still holding the session
            // lock; clearing its pool makes the dispose below end the session for real, so the
            // lock dies with it instead of lingering until the pool reuses the connection.
            _logger.LogDebug(exception, "Releasing the application lock {Resource} failed", _resource);
            try
            {
                SqlConnection.ClearPool(connection);
            }
            catch (InvalidOperationException clearPoolException)
            {
                _logger.LogTrace(clearPoolException, "Clearing the connection pool after lease release failed.");
            }
        }

        try
        {
            if (connection.State == ConnectionState.Open)
            {
                await using var cmd = new SqlCommand("sys.sp_releaseapplock", connection)
                {
                    CommandType = CommandType.StoredProcedure,
                    CommandTimeout = _commandTimeoutSeconds,
                };
                cmd.Parameters.Add("@Resource", SqlDbType.NVarChar, MaxResourceLength).Value = _resource;
                cmd.Parameters.Add("@LockOwner", SqlDbType.NVarChar, 32).Value = "Session";
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }
        }
        catch (SqlException ex)
        {
            ClearPoolAfterReleaseFailure(ex);
        }
        catch (InvalidOperationException ex)
        {
            ClearPoolAfterReleaseFailure(ex);
        }
        catch (OperationCanceledException ex)
        {
            ClearPoolAfterReleaseFailure(ex);
        }
        finally
        {
            await DropConnectionAsync();
        }
    }

    private async Task DropConnectionAsync()
    {
        var connection = _connection;
        _connection = null;
        if (connection is not null)
        {
            await connection.DisposeAsync();
        }
    }
}
