using System.Data;
using System.Globalization;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace SqlCdc;

/// <summary>
/// Dead-letter sink that stores failed changes in a SQL table, with the before/after images kept
/// as JSON so a change can be inspected and replayed. The table is created automatically.
/// </summary>
public sealed class SqlCdcDeadLetterSink : ICdcDeadLetterSink
{
    private static readonly JsonSerializerOptions PayloadOptions = new()
    {
        WriteIndented = false,
    };

    private readonly ICdcConnectionFactory _connections;
    private readonly string _schema;
    private readonly string _table;
    private readonly bool _createTableIfMissing;
    private readonly int _commandTimeoutSeconds;
    private readonly SemaphoreSlim _ensureLock = new(1, 1);
    private bool _tableEnsured;

    /// <inheritdoc cref="SqlCdcDeadLetterSink(ICdcConnectionFactory, string, string, bool, TimeSpan?)"/>
    public SqlCdcDeadLetterSink(
        string connectionString,
        string schema = "dbo",
        string table = "cdc_dead_letter",
        bool createTableIfMissing = true,
        TimeSpan? commandTimeout = null)
        : this(new SqlCdcConnectionFactory(connectionString), schema, table, createTableIfMissing, commandTimeout)
    {
    }

    /// <summary>
    /// Creates a dead-letter sink over the given table.
    /// </summary>
    /// <param name="connections">
    /// Opens the connections, so dead letters are written with the same credentials and connection
    /// configuration as everything else.
    /// </param>
    /// <param name="schema">Schema of the dead-letter table.</param>
    /// <param name="table">Name of the dead-letter table.</param>
    /// <param name="createTableIfMissing">
    /// Creates the table on first use. Set to <c>false</c> where the application has no DDL rights
    /// at runtime — see <c>scripts/create-state-tables.sql</c>.
    /// </param>
    /// <param name="commandTimeout">Timeout per statement. Defaults to 30 seconds.</param>
    public SqlCdcDeadLetterSink(
        ICdcConnectionFactory connections,
        string schema = "dbo",
        string table = "cdc_dead_letter",
        bool createTableIfMissing = true,
        TimeSpan? commandTimeout = null)
    {
        ArgumentNullException.ThrowIfNull(connections);

        if (commandTimeout is { } timeout && timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(commandTimeout), "Command timeout must be positive.");
        }

        _connections = connections;
        _schema = schema;
        _table = table;
        _createTableIfMissing = createTableIfMissing;
        _commandTimeoutSeconds = (int)Math.Clamp(
            Math.Ceiling((commandTimeout ?? TimeSpan.FromSeconds(30)).TotalSeconds), 1, int.MaxValue);
    }

    private string TableName =>
        $"{SqlIdentifier.Quote(_schema, nameof(_schema))}.{SqlIdentifier.Quote(_table, nameof(_table))}";

    public async Task WriteAsync(CdcDeadLetter deadLetter, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deadLetter);

        for (var attempt = 0; ; attempt++)
        {
            await EnsureTableAsync(cancellationToken);
            try
            {
                await using var conn = await _connections.OpenConnectionAsync(cancellationToken);

                var sql =
                    $"""
                     INSERT INTO {TableName}
                         (CaptureInstance, SourceSchema, SourceTable, Operation, ChangeKey,
                          CommitTime, Payload, HandlerName, Attempts, Error, FailedAt)
                     VALUES
                         (@captureInstance, @sourceSchema, @sourceTable, @operation, @changeKey,
                          @commitTime, @payload, @handlerName, @attempts, @error, @failedAt);
                     """;

                var change = deadLetter.Change;
                await using var cmd = new SqlCommand(sql, conn) { CommandTimeout = _commandTimeoutSeconds };
                cmd.Parameters.Add("@captureInstance", SqlDbType.NVarChar, 128).Value = Truncate(change.CaptureInstance, 128);
                cmd.Parameters.Add("@sourceSchema", SqlDbType.NVarChar, 128).Value = Truncate(change.SourceSchema, 128);
                cmd.Parameters.Add("@sourceTable", SqlDbType.NVarChar, 128).Value = Truncate(change.SourceTable, 128);
                cmd.Parameters.Add("@operation", SqlDbType.NVarChar, 20).Value = Truncate(change.Operation.ToString(), 20);
                cmd.Parameters.Add("@changeKey", SqlDbType.NVarChar, 64).Value = Truncate(change.Key, 64);
                cmd.Parameters.Add("@commitTime", SqlDbType.DateTime2).Value =
                    change.CommitTime == default ? DBNull.Value : change.CommitTime;
                cmd.Parameters.Add("@payload", SqlDbType.NVarChar, -1).Value = SerializePayload(change);
                cmd.Parameters.Add("@handlerName", SqlDbType.NVarChar, 256).Value = Truncate(deadLetter.HandlerName, 256);
                cmd.Parameters.Add("@attempts", SqlDbType.Int).Value = deadLetter.Attempts;
                cmd.Parameters.Add("@error", SqlDbType.NVarChar, -1).Value = deadLetter.Error.ToString();
                cmd.Parameters.Add("@failedAt", SqlDbType.DateTime2).Value = deadLetter.FailedAt.UtcDateTime;

                await cmd.ExecuteNonQueryAsync(cancellationToken);
                return;
            }
            catch (SqlException ex) when (IsMissingObjectOrConflict(ex) && attempt == 0)
            {
                // The table appeared between EnsureTableAsync and the statement: another first use
                // created it (2714), or it was dropped since it was last ensured (208). Forget the
                // cache so the next attempt re-ensures rather than retrying against a stale view.
                // Retry once only: a table that vanishes on every attempt is a real problem, not a
                // race, and must surface instead of looping forever.
                InvalidateTableCache();
            }
        }
    }

    /// <summary>
    /// Reads dead-letter records from the table, ordered by Id ascending.
    /// </summary>
    public async Task<IReadOnlyList<CdcDeadLetterRecord>> ReadAsync(
        int maxCount = 100,
        CancellationToken cancellationToken = default)
    {
        if (maxCount <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(maxCount), "Max count must be positive.");
        }

        for (var attempt = 0; ; attempt++)
        {
            await EnsureTableAsync(cancellationToken);
            try
            {
                await using var conn = await _connections.OpenConnectionAsync(cancellationToken);
                var sql =
                    $"""
                     SELECT TOP (@top)
                         Id, CaptureInstance, SourceSchema, SourceTable, Operation, ChangeKey,
                         CommitTime, Payload, HandlerName, Attempts, Error, FailedAt
                     FROM {TableName}
                     ORDER BY Id ASC;
                     """;

                await using var cmd = new SqlCommand(sql, conn) { CommandTimeout = _commandTimeoutSeconds };
                cmd.Parameters.Add("@top", SqlDbType.Int).Value = maxCount;
                await using var reader = await cmd.ExecuteReaderAsync(cancellationToken);

                var list = new List<CdcDeadLetterRecord>();
                while (await reader.ReadAsync(cancellationToken))
                {
                    list.Add(new CdcDeadLetterRecord(
                        reader.GetInt64(0),
                        reader.GetString(1),
                        reader.GetString(2),
                        reader.GetString(3),
                        reader.GetString(4),
                        reader.GetString(5),
                        await reader.IsDBNullAsync(6, cancellationToken) ? null : reader.GetDateTime(6),
                        await reader.IsDBNullAsync(7, cancellationToken) ? null : reader.GetString(7),
                        reader.GetString(8),
                        reader.GetInt32(9),
                        await reader.IsDBNullAsync(10, cancellationToken) ? null : reader.GetString(10),
                        DateTime.SpecifyKind(reader.GetDateTime(11), DateTimeKind.Utc)));
                }

                return list;
            }
            catch (SqlException ex) when (IsMissingObjectOrConflict(ex) && attempt == 0)
            {
                InvalidateTableCache();
            }
        }
    }

    /// <summary>
    /// Deletes a dead-letter entry by its database Id. Returns true if a record was deleted.
    /// </summary>
    public async Task<bool> DeleteAsync(long id, CancellationToken cancellationToken = default)
    {
        for (var attempt = 0; ; attempt++)
        {
            await EnsureTableAsync(cancellationToken);
            try
            {
                await using var conn = await _connections.OpenConnectionAsync(cancellationToken);
                var sql = $"DELETE FROM {TableName} WHERE Id = @id;";
                await using var cmd = new SqlCommand(sql, conn) { CommandTimeout = _commandTimeoutSeconds };
                cmd.Parameters.Add("@id", SqlDbType.BigInt).Value = id;
                var rows = await cmd.ExecuteNonQueryAsync(cancellationToken);
                return rows > 0;
            }
            catch (SqlException ex) when (IsMissingObjectOrConflict(ex) && attempt == 0)
            {
                InvalidateTableCache();
            }
        }
    }

    /// <summary>
    /// Deletes dead-letter entries for a specific change key. Returns the number of deleted records.
    /// </summary>
    public async Task<int> DeleteAsync(string changeKey, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(changeKey);

        for (var attempt = 0; ; attempt++)
        {
            await EnsureTableAsync(cancellationToken);
            try
            {
                await using var conn = await _connections.OpenConnectionAsync(cancellationToken);
                var sql = $"DELETE FROM {TableName} WHERE ChangeKey = @key;";
                await using var cmd = new SqlCommand(sql, conn) { CommandTimeout = _commandTimeoutSeconds };
                cmd.Parameters.Add("@key", SqlDbType.NVarChar, 64).Value = Truncate(changeKey, 64);
                return await cmd.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (SqlException ex) when (IsMissingObjectOrConflict(ex) && attempt == 0)
            {
                InvalidateTableCache();
            }
        }
    }

    internal static string Truncate(string value, int maxLength) =>
        value.Length <= maxLength ? value : value[..maxLength];

    /// <summary>
    /// Errors that mean the table's existence changed between EnsureTableAsync and the statement:
    /// 208 (missing/dropped since last ensured) and 2714 (already exists, from a concurrent
    /// first use). Both self-heal on the next iteration.
    /// </summary>
    private static bool IsMissingObjectOrConflict(SqlException ex) => ex.Number is 208 or 2714;

    private void InvalidateTableCache() => Volatile.Write(ref _tableEnsured, false);

    /// <summary>
    /// Renders the change as JSON. CDC values come off the reader as whatever CLR type the column
    /// maps to, and an exotic one must not cost the dead letter: the payload degrades to strings
    /// rather than throwing away the record.
    /// </summary>
    internal static string SerializePayload(CdcChange change)
    {
        try
        {
            return JsonSerializer.Serialize(
                new
                {
                    change.Before,
                    change.After,
                    change.UpdateMask,
                },
                PayloadOptions);
        }
        catch (JsonException)
        {
            return SerializeStringPayload(change);
        }
        catch (NotSupportedException)
        {
            return SerializeStringPayload(change);
        }
        catch (InvalidOperationException)
        {
            return SerializeStringPayload(change);
        }
    }

    private static string SerializeStringPayload(CdcChange change) => JsonSerializer.Serialize(
        new
        {
            Before = Stringify(change.Before),
            After = Stringify(change.After),
            change.UpdateMask,
        },
        PayloadOptions);

    private static Dictionary<string, string?> Stringify(IReadOnlyDictionary<string, object?> values)
    {
        var result = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in values)
        {
            result[key] = value switch
            {
                null => null,
                string text => text,
                byte[] bytes => Convert.ToBase64String(bytes),
                bool boolean => boolean.ToString(),
                char character => character.ToString(),
                DateTime dateTime => dateTime.ToString("O", CultureInfo.InvariantCulture),
                DateTimeOffset dateTimeOffset => dateTimeOffset.ToString("O", CultureInfo.InvariantCulture),
                TimeSpan timeSpan => timeSpan.ToString("c", CultureInfo.InvariantCulture),
                DateOnly dateOnly => dateOnly.ToString("O", CultureInfo.InvariantCulture),
                TimeOnly timeOnly => timeOnly.ToString("O", CultureInfo.InvariantCulture),
                Guid guid => guid.ToString("D"),
                sbyte number => number.ToString(CultureInfo.InvariantCulture),
                byte number => number.ToString(CultureInfo.InvariantCulture),
                short number => number.ToString(CultureInfo.InvariantCulture),
                ushort number => number.ToString(CultureInfo.InvariantCulture),
                int number => number.ToString(CultureInfo.InvariantCulture),
                uint number => number.ToString(CultureInfo.InvariantCulture),
                long number => number.ToString(CultureInfo.InvariantCulture),
                ulong number => number.ToString(CultureInfo.InvariantCulture),
                float number => number.ToString(CultureInfo.InvariantCulture),
                double number => number.ToString(CultureInfo.InvariantCulture),
                decimal number => number.ToString(CultureInfo.InvariantCulture),
                _ => $"<{value.GetType().FullName ?? value.GetType().Name}>",
            };
        }

        return result;
    }

    private async Task EnsureTableAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _tableEnsured))
        {
            return;
        }

        await _ensureLock.WaitAsync(cancellationToken);
        try
        {
            if (_tableEnsured)
            {
                return;
            }

            await using var conn = await _connections.OpenConnectionAsync(cancellationToken);

            if (!_createTableIfMissing)
            {
                await using var check = new SqlCommand(
                    "SELECT CASE WHEN OBJECT_ID(@tableName, N'U') IS NULL THEN 0 ELSE 1 END;", conn)
                {
                    CommandTimeout = _commandTimeoutSeconds,
                };
                check.Parameters.Add("@tableName", SqlDbType.NVarChar, 261).Value = TableName;

                if ((int)(await check.ExecuteScalarAsync(cancellationToken))! == 0)
                {
                    throw new InvalidOperationException(
                        $"The dead-letter table {TableName} does not exist and this sink is configured not to " +
                        "create it. Provision it with scripts/create-state-tables.sql, or allow creation.");
                }

                Volatile.Write(ref _tableEnsured, true);
                return;
            }

            var sql =
                $"""
                 IF OBJECT_ID(@tableName, N'U') IS NULL
                     CREATE TABLE {TableName}
                     (
                         Id bigint IDENTITY(1, 1) NOT NULL PRIMARY KEY,
                         CaptureInstance nvarchar(128) NOT NULL,
                         SourceSchema nvarchar(128) NOT NULL,
                         SourceTable nvarchar(128) NOT NULL,
                         Operation nvarchar(20) NOT NULL,
                         ChangeKey nvarchar(64) NOT NULL,
                         CommitTime datetime2 NULL,
                         Payload nvarchar(max) NULL,
                         HandlerName nvarchar(256) NOT NULL,
                         Attempts int NOT NULL,
                         Error nvarchar(max) NULL,
                         FailedAt datetime2 NOT NULL
                     );
                 """;

            await using var cmd = new SqlCommand(sql, conn) { CommandTimeout = _commandTimeoutSeconds };
            cmd.Parameters.Add("@tableName", SqlDbType.NVarChar, 261).Value = TableName;
            try
            {
                await cmd.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (SqlException ex) when (ex.Number == 2714)
            {
                // Another process created the table between the existence check and the CREATE.
                // The table exists, which is all this method has to ensure.
            }

            Volatile.Write(ref _tableEnsured, true);
        }
        finally
        {
            _ensureLock.Release();
        }
    }
}

/// <summary>
/// A dead-letter record persisted in the SQL dead-letter table.
/// </summary>
public sealed record CdcDeadLetterRecord(
    long Id,
    string CaptureInstance,
    string SourceSchema,
    string SourceTable,
    string Operation,
    string ChangeKey,
    DateTime? CommitTime,
    string? Payload,
    string HandlerName,
    int Attempts,
    string? Error,
    DateTime FailedAt);
