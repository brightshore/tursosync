using System.Runtime.InteropServices;
using System.Text;

namespace Turso.Sync;

/// <summary>
/// A SQL connection over a synced Turso database. Wraps a raw <c>turso_connection_t</c> and drives the
/// statement step loop, pumping one sync-IO item before each local statement-IO step (the ordering the Go
/// base driver uses: <c>extraIo()</c> then <c>turso_statement_run_io</c>). This is the primitive the
/// ADO.NET layer is built on.
/// </summary>
public sealed class TursoRawConnection : IDisposable
{
    private readonly TursoSyncDatabase? _syncDatabase;
    private readonly Action? _pump;
    private readonly List<GCHandle> _extensionHandles = [];
    private IntPtr _connection;
    private IntPtr _baseDatabase;
    private bool _disposed;

    /// <summary>How long a contended prepare may wait for the lock (<see cref="Prepare"/>), and a writer for its
    /// turn (<see cref="TursoWriteTurn"/>); 0 or less never waits. Set at open, and moved by a
    /// <c>PRAGMA busy_timeout</c> this connection prepares, as the engine's own timeout is
    /// (<see cref="TrackBusyTimeout"/>).</summary>
    private int _busyTimeoutMs;

    /// <summary>This database's write turn, shared by the process's connections to it; null when there is nothing to
    /// share it with (an in-memory database).</summary>
    private readonly TursoWriteTurn? _writeTurn;

    /// <summary>True while this connection holds <see cref="_writeTurn"/>.</summary>
    private bool _holdsTurn;

    /// <summary>Writes that have stepped under the turn and haven't finished. The turn is kept until there are none
    /// and the connection is back in autocommit.</summary>
    private int _turnStatements;

    /// <summary>Moves on each time the turn is released, so a statement counted under an earlier hold is not counted
    /// off a later one (<see cref="TursoRawStatement.TurnCountedIn"/>; 0 there means not counted).</summary>
    private int _turnGeneration = 1;

    static TursoRawConnection() => TursoNativeLibrary.EnsureResolver();

    private TursoRawConnection(
        IntPtr connection, TursoSyncDatabase? syncDatabase, IntPtr baseDatabase, Action? pump, int busyTimeoutMs,
        TursoWriteTurn? writeTurn)
    {
        _connection = connection;
        _syncDatabase = syncDatabase;
        _baseDatabase = baseDatabase;
        _pump = pump;
        _busyTimeoutMs = busyTimeoutMs;
        _writeTurn = writeTurn;
    }

    // NOTE — a managed busy-retry was tried here on 2026-08-01 and REVERTED; do not reintroduce it without
    // reading this. Confirmed against the engine source in reference/turso-main:
    //
    //  * The busy handler is real and it works, but it lives in Statement::step (core/statement.rs). On a busy
    //    step it invokes the handler and, if the handler says wait, converts the result to StepResult::IO and
    //    yields — so the wait is driven by the caller's IO pump, which Step() below already does. Genuine
    //    Busy during step is therefore handled correctly today.
    //  * It is NOT consulted while preparing. A contended prepare_single returns Busy straight away: before
    //    Prepare() retried it, TursoBusyTimeoutTests measured a ~3 microsecond median time-to-failure whether
    //    the connection's busy timeout was 200 ms or 5000 ms. The proper home for that wait is the engine's
    //    prepare path; until it has one, Prepare() below supplies it outside a transaction (see the end of
    //    this note).
    //  * BusySnapshot is a DIFFERENT error and must never be retried in place. The engine is explicit:
    //    "Retrying with busy_timeout will NEVER HELP" (core/storage/wal.rs) — a checkpoint advanced the WAL,
    //    the read snapshot is permanently stale, and only rolling back and restarting the transaction gets a
    //    fresh one.
    //
    // The reverted retry ignored that last point: it reset and re-stepped on the same stale snapshot, so every
    // contended statement spun until its deadline instead of ever succeeding. With a checkpoint every 100 ms a
    // 3-second probe arm ran indefinitely at 165% CPU, versus 3.0 s with retry off (650 ok / 55,740 busy).
    // Retry-off + no checkpoint and retry-on + no checkpoint both complete cleanly — it is specifically
    // retrying a stale snapshot underneath a checkpoint that wedges.
    //
    // What IS retried now is narrower, and sound for the same reason Connect's retry is: Prepare() waits out a
    // busy prepare_single, but only while the connection is in AUTOCOMMIT. A prepare that failed outside a
    // transaction leaves nothing behind (no statement, no snapshot), so the next attempt starts fresh and sees
    // the WAL as the finished checkpoint left it. Inside a transaction the connection holds a snapshot a
    // checkpoint may have made stale, so there a busy prepare still fails at once, as it always has, and the
    // caller rolls back and restarts. Step is still never retried here.
    //
    // A checkpoint no longer reaches either of those paths. Almost every busy it caused came from the SDK's
    // SyncBusyGate, which fails prepare and step for the checkpoint's whole length before they touch the WAL,
    // so it isn't the busy the first bullet describes and no busy handler sees it. Statements now wait for the
    // checkpoint on TursoSyncDatabase.ApplyGate instead, in or out of a transaction. That wait repeats nothing,
    // so it cannot spin: a stale snapshot still fails when its statement runs, with BusySnapshot, at once. The
    // retry above stays for any other busy a prepare may meet.
    //
    // Nor do this process's own writers meet each other's busy any more. A statement that will take the write lock
    // first takes its database's write turn (TursoWriteTurn), first come, first served, and keeps it until it is done
    // and the connection is back in autocommit; reads take none. That is admission before the first step, like the
    // ApplyGate wait, not a retry: nothing has run, so nothing is repeated, and a deferred transaction whose snapshot
    // went stale while it waited still fails with BusySnapshot when its write runs. The busy handler of the first
    // bullet is now met only for a lock held where the turn can't see it, such as another process.

    /// <summary>The owning synced database, or null for a base (local, non-sync) connection.</summary>
    public TursoSyncDatabase? SyncDatabase => _syncDatabase;

    /// <summary>True if this connection drives the sync IO pump (i.e. has a remote).</summary>
    public bool IsSynced => _pump is not null;

    /// <summary>True if any UDF/aggregate/collation has been registered on this connection.</summary>
    public bool HasExtensions => _extensionHandles.Count > 0;

    /// <summary>True if a transaction is open on this connection.</summary>
    internal bool InTransaction => !TursoNative.ConnectionGetAutocommit(_connection);

    /// <summary>Open a connection to a synced <paramref name="database"/> (pumps sync IO per statement step).</summary>
    public static TursoRawConnection Open(TursoSyncDatabase database, int busyTimeoutMs = 5000)
    {
        ArgumentNullException.ThrowIfNull(database);
        return new TursoRawConnection(
            database.Connect(busyTimeoutMs), database, IntPtr.Zero, database.ProcessOneIo,
            busyTimeoutMs == 0 ? 5000 : busyTimeoutMs, database.WriteTurn);
    }

    /// <summary>
    /// Open a base, local-only connection through the plain Turso engine (<c>AsyncIO=0</c>, no sync engine,
    /// no IO pump). This is the offline fast path — same SQLite-format storage, none of the sync overhead.
    /// </summary>
    public static TursoRawConnection OpenLocal(TursoSyncConfig config)
    {
        ArgumentNullException.ThrowIfNull(config);

        var (dbConfig, toFree) = TursoConfigMarshal.BuildDatabaseConfig(config, asyncIo: 0);
        IntPtr database;
        try
        {
            TursoSyncDatabase.Check(TursoNative.DatabaseNew(ref dbConfig, out database, out var errNew), errNew, "database_new");
        }
        finally
        {
            TursoConfigMarshal.Free(toFree);
        }

        try
        {
            TursoSyncDatabase.Check(TursoNative.DatabaseOpen(database, out var errOpen), errOpen, "database_open");
            TursoSyncDatabase.Check(TursoNative.DatabaseConnect(database, out var connection, out var errConn), errConn, "database_connect");

            var timeout = config.BusyTimeoutMs == 0 ? 5000 : config.BusyTimeoutMs;
            if (timeout > 0)
            {
                TursoNative.ConnectionSetBusyTimeoutMs(connection, timeout);
            }

            return new TursoRawConnection(
                connection, null, database, pump: null, timeout, TursoWriteTurn.ForLocalPath(config.Path));
        }
        catch
        {
            TursoNative.DatabaseDeinit(database);
            throw;
        }
    }

    /// <summary>
    /// Prepare a single statement.
    ///
    /// <para>A prepare on a synced database first waits for any checkpoint or pull apply in progress, in or out
    /// of a transaction (<see cref="TursoSyncDatabase.ApplyGate"/>), and that wait is not limited by the busy timeout.
    /// Outside a transaction, a prepare that still finds the database locked
    /// is retried until the connection's busy timeout runs out, the wait the engine's own busy handler gives a
    /// step but not a prepare. Inside a transaction it is not: lock contention surfaces at once as a
    /// <see cref="TursoException"/> with <see cref="TursoException.IsBusy"/> or
    /// <see cref="TursoException.IsBusySnapshot"/> set, and the transaction must be restarted. The note above
    /// says why the two differ.</para>
    /// </summary>
    public TursoRawStatement Prepare(string sql)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(sql);

        var deadline = Environment.TickCount64 + Math.Max(0, _busyTimeoutMs);
        var backoffMs = 1;
        while (true)
        {
            try
            {
                return PrepareOnce(sql);
            }
            catch (TursoException ex) when ((ex.IsBusy || ex.IsBusySnapshot) && !InTransaction)
            {
                if (!WaitForRetry(deadline, ref backoffMs))
                {
                    throw;
                }
            }
        }
    }

    /// <summary>
    /// Roll back the open transaction, waiting out a busy failure for up to the busy timeout. Unlike the
    /// statements inside a transaction this is sound to retry, since a rollback reads nothing from the snapshot
    /// that may have gone stale. It is worth retrying because a checkpoint fails a ROLLBACK as readily as any
    /// other statement, and a connection left in its transaction keeps whatever locks it took.
    /// </summary>
    internal void Rollback()
    {
        var deadline = Environment.TickCount64 + Math.Max(0, _busyTimeoutMs);
        var backoffMs = 1;
        while (true)
        {
            try
            {
                RollbackStarting?.Invoke();
                Execute("ROLLBACK");
                return;
            }
            catch (TursoException ex) when (ex.IsBusy || ex.IsBusySnapshot)
            {
                // In the body, not the filter, which would run before the failed statement is disposed.
                if (!InTransaction || !WaitForRetry(deadline, ref backoffMs))
                {
                    throw;
                }
            }
        }
    }

    /// <summary>Runs before each attempt in <see cref="Rollback"/>. A test seam: throwing from it is how a test makes
    /// a rollback fail, which otherwise takes a checkpoint outlasting the busy timeout.</summary>
    internal Action? RollbackStarting { get; set; }

    /// <summary>Back off before another attempt, or false when the deadline leaves no time for one. Same rules as
    /// <see cref="TursoSyncDatabase.Connect"/>: the busy timeout bounds the whole operation, so never sleep past the
    /// deadline and never attempt once it has passed.</summary>
    private static bool WaitForRetry(long deadline, ref int backoffMs)
    {
        var remaining = deadline - Environment.TickCount64;
        if (remaining <= 0)
        {
            return false;
        }

        Thread.Sleep((int)Math.Min(backoffMs, remaining));
        if (Environment.TickCount64 >= deadline)
        {
            return false;
        }

        backoffMs = Math.Min(backoffMs * 2, 50);
        return true;
    }

    private TursoRawStatement PrepareOnce(string sql)
    {
        var gate = _syncDatabase?.ApplyGate;
        ApplyGateHolds.Enter(gate);
        TursoStatus status;
        IntPtr stmt, errorPtr;
        try
        {
            status = TursoNative.ConnectionPrepareSingle(_connection, sql, out stmt, out errorPtr);
        }
        finally
        {
            ApplyGateHolds.Exit(gate);
        }

        TursoSyncDatabase.Check(status, errorPtr, "prepare_single");
        TrackBusyTimeout(sql);
        return new TursoRawStatement(stmt, _pump, gate, this, sql);
    }

    /// <summary>
    /// Follow a <c>PRAGMA busy_timeout = n</c> (or <c>(n)</c>) this connection has just prepared. The engine applies
    /// the setter while preparing (<c>update_pragma</c> in core/translate/pragma.rs: the value is truncated to an
    /// integer and a negative one taken as 0), and its busy handler waits that long from then on, so the driver's own
    /// waits (a writer's turn, a retried prepare or rollback) follow it too. Applications re-tune each connection
    /// they rent this way. A value the engine would refuse fails the prepare before this runs.
    /// </summary>
    private void TrackBusyTimeout(string sql)
    {
        if (ParsePragma(PragmaText(sql), out _, out var name, out var value) != PragmaShape.Argument
            || !name.Equals("busy_timeout", StringComparison.OrdinalIgnoreCase)
            || !double.TryParse(value, System.Globalization.NumberStyles.Float, System.Globalization.CultureInfo.InvariantCulture, out var ms))
        {
            return;
        }

        _busyTimeoutMs = (int)Math.Clamp(Math.Truncate(ms), 0, int.MaxValue);
    }

    /// <summary>True while this connection holds its database's write turn (<see cref="TursoWriteTurn"/>).</summary>
    internal bool HoldsWriteTurn => _holdsTurn;

    /// <summary>False makes this connection write without the turn, as a writer in another process does, so its lock is
    /// one the turn can't see. A test seam: it is how a test puts a real engine busy in front of another connection's
    /// step, which the turn otherwise keeps from happening between this process's writers.</summary>
    internal bool TakesWriteTurn { get; set; } = true;

    /// <summary>The write turn this connection takes, or null when it has none.</summary>
    internal TursoWriteTurn? WriteTurn => _writeTurn;

    /// <summary>
    /// Called before each step of <paramref name="statement"/>: when the statement will take the write lock, take the
    /// write turn first if this connection doesn't hold it yet, waiting in line for up to the busy timeout, and count
    /// the statement under it, so the turn outlives no write. A read is never counted: one left open across a COMMIT
    /// holds no lock, and must not keep the turn from the next writer. It takes nothing and waits for nothing.
    /// </summary>
    internal void EnterTurnFor(TursoRawStatement statement)
    {
        if (_writeTurn is null || !TakesWriteTurn || statement.TurnCountedIn == _turnGeneration)
        {
            return;
        }

        statement.Writes ??= Writes(statement.Sql);
        if (statement.Writes != true)
        {
            return;
        }

        if (!_holdsTurn)
        {
            _writeTurn.Enter(this, _busyTimeoutMs);
            _holdsTurn = true;
        }

        statement.TurnCountedIn = _turnGeneration;
        _turnStatements++;
    }

    /// <summary>
    /// Called when <paramref name="statement"/> is done, reset or disposed: count it off, and give up the turn when no
    /// statement is left under it and the connection is back in autocommit (a single write finished, or a transaction
    /// committed or rolled back). A statement that FAILED is counted off only when it is reset or disposed, because a
    /// failed BEGIN IMMEDIATE can leave the connection in a transaction only once its statement is disposed
    /// (<see cref="TursoTransaction"/>), and the turn must still be held then.
    /// </summary>
    internal void LeaveTurnFor(TursoRawStatement statement)
    {
        if (statement.TurnCountedIn != 0)
        {
            if (statement.TurnCountedIn == _turnGeneration)
            {
                _turnStatements--;
            }

            statement.TurnCountedIn = 0;
        }

        if (_holdsTurn && _turnStatements <= 0 && !_disposed && !InTransaction)
        {
            ReleaseWriteTurn();
        }
    }

    /// <summary>Give up the write turn whatever still counts under it. On dispose, and when the connection goes back
    /// to the pool, which first rolls back any transaction left open: an idle connection must never keep others
    /// waiting. A statement left undisposed under it then holds the engine's lock unseen, and the busy handler takes
    /// over for whoever meets it.</summary>
    internal void ReleaseWriteTurn()
    {
        if (!_holdsTurn)
        {
            return;
        }

        _holdsTurn = false;
        _turnStatements = 0;
        _turnGeneration++;
        _writeTurn!.Exit(this);
    }

    /// <summary>
    /// Whether <paramref name="sql"/> takes the write lock. The C API has no read-only query (the engine has one,
    /// <c>PreparedProgram::is_readonly</c>, but <c>sdk-kit</c> doesn't export it), so this reads the statement's
    /// bytecode through EXPLAIN. In the engine, the main database's write lock is taken by a <c>Transaction</c>
    /// opcode asking for write mode (<c>op_transaction</c> in core/vdbe/execute.rs; the other <c>begin_write_tx</c>
    /// calls are for ephemeral tables and the sync engine's own apply), so a statement is a write when it has one,
    /// on any database, or one of a few opcodes that take locks of their own (<see cref="WriteOpcodes"/>).
    ///
    /// <para>A doubt is a write: an EXPLAIN that fails or returns nothing readable. The EXPLAIN only compiles: its
    /// rows list the program and run none of it, so it reads no table, starts no transaction, takes no lock and touches
    /// no snapshot beyond what the statement's own prepare, which has already succeeded, did. Its prepare and steps
    /// take turns with a checkpoint or pull apply (<see cref="TursoSyncDatabase.ApplyGate"/>) as every native call
    /// does, and a failure of it is never surfaced: the statement is then treated as a write and not remembered.</para>
    ///
    /// <para>Not the engine's read-only flag, even if a later engine exports it: that flag counts any Insert or Delete
    /// opcode as a write, inserts into ephemeral tables included, so some reads would be made to wait for the turn. The
    /// question here is narrower, whether the statement takes the write lock, and the Transaction opcode answers
    /// it.</para>
    ///
    /// <para>Answers are remembered per database by SQL text, so a statement seen before costs a lookup (measured on
    /// macOS arm64: 17 us to explain a first-seen statement, 0.14 us from the cache, against 5 us for its own
    /// prepare). The answer
    /// doesn't depend on the schema: a statement either writes by its kind (INSERT, UPDATE, DELETE, REPLACE, DDL, a
    /// writing PRAGMA, all of which are writes into a table, view or virtual table alike) or doesn't, and SQL that
    /// doesn't prepare in today's schema never gets this far.</para>
    /// </summary>
    internal bool Writes(string sql)
    {
        if (ClassifyByText(sql) is { } known)
        {
            return known;
        }

        var turn = _writeTurn!;
        if (turn.TryGetClassification(sql, out var writes))
        {
            return writes;
        }

        if (ExplainWrites(sql) is not { } explained)
        {
            return true;
        }

        turn.RememberClassification(sql, explained);
        return explained;
    }

    /// <summary>The engine's <c>TransactionMode</c> (core/translate/emitter/mod.rs: None, Read, Write, Concurrent), which
    /// EXPLAIN shows as a Transaction opcode's p2. Only these two are reads: Write and Concurrent take the write lock,
    /// and a value the engine adds later is a doubt, so a write. The classification tests pin the encoding against the
    /// native library (they run where it is present, as in the Integration workflow).</summary>
    private const long TransactionModeNone = 0;
    private const long TransactionModeRead = 1;

    /// <summary>Opcodes that make a statement a write without a write-mode <c>Transaction</c> in front of them: a
    /// checkpoint, a journal-mode change, an in-place VACUUM, virtual-table changes and sequence updates. Some always
    /// come with a <c>Transaction</c> anyway; listing them costs nothing and keeps a doubt a write.</summary>
    private static readonly HashSet<string> WriteOpcodes = new(StringComparer.Ordinal)
    {
        "Checkpoint", "JournalMode", "Vacuum", "VCreate", "VUpdate", "VDestroy", "VRename",
        "SequenceComputeNext", "SetSequenceCurrval", "SequenceTrackAllocation", "SequenceRegisterAllocation",
        "SequenceBeginInnerTx", "SequenceCommitInnerTx", "AddSequence", "DropSequence",
    };

    /// <summary>The answer for statements that need no EXPLAIN, or null. COMMIT, END and ROLLBACK take no turn: one
    /// that ends a transaction which wrote runs under the turn already, and one that ends a transaction which only read
    /// writes nothing (a COMMIT's change-capture record is written only after the transaction wrote). A deferred BEGIN
    /// takes no lock; BEGIN IMMEDIATE and EXCLUSIVE take the write lock. EXPLAIN runs nothing.</summary>
    internal static bool? ClassifyByText(string sql)
    {
        var text = StatementText(sql);
        switch (ParsePragma(PragmaText(sql), out var schema, out var pragma, out var value))
        {
            case PragmaShape.NotPragma:
                break;

            // query_pragma, which changes no connection state while preparing, so EXPLAIN may compile it; the bytecode
            // says whether it writes (wal_checkpoint does).
            case PragmaShape.NoArgument:
                return null;

            case PragmaShape.Argument when schema.IsEmpty && IsPlainValue(value)
                && ConnectionSettingPragmas.Contains(pragma.ToString()):
                return false;

            case PragmaShape.Argument when QueryPragmasWithArgument.Contains(pragma.ToString()):
                return null;

            // Any other assignment may be a setter, which the engine applies while preparing, so an EXPLAIN would apply
            // it again, perhaps after the connection has moved on. Never explained: a doubt, so a write.
            default:
                return true;
        }
        Span<Range> parts = stackalloc Range[4];
        var count = 0;
        for (var i = 0; i < text.Length;)
        {
            if (char.IsWhiteSpace(text[i]))
            {
                i++;
                continue;
            }

            var start = i;
            while (i < text.Length && !char.IsWhiteSpace(text[i]))
            {
                i++;
            }

            if (count == parts.Length)
            {
                count++; // more words than any statement answered here has
                break;
            }

            parts[count++] = start..i;
        }

        if (count == 0)
        {
            return null;
        }

        var first = text[parts[0]];
        if (first.Equals("EXPLAIN", StringComparison.OrdinalIgnoreCase) && count > 1)
        {
            return false;
        }

        if (count > 3)
        {
            return null;
        }

        if ((count == 1 || count == 2 && text[parts[1]].Equals("TRANSACTION", StringComparison.OrdinalIgnoreCase))
            && (first.Equals("COMMIT", StringComparison.OrdinalIgnoreCase)
                || first.Equals("END", StringComparison.OrdinalIgnoreCase)
                || first.Equals("ROLLBACK", StringComparison.OrdinalIgnoreCase)))
        {
            return false;
        }

        if (!first.Equals("BEGIN", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        var mode = count > 1 ? text[parts[1]] : [];
        var tail = count > 2 ? text[parts[2]] : [];
        if (!tail.IsEmpty && !tail.Equals("TRANSACTION", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        return mode.IsEmpty || mode.Equals("DEFERRED", StringComparison.OrdinalIgnoreCase)
            || mode.Equals("TRANSACTION", StringComparison.OrdinalIgnoreCase) && tail.IsEmpty
            ? false
            : mode.Equals("IMMEDIATE", StringComparison.OrdinalIgnoreCase) || mode.Equals("EXCLUSIVE", StringComparison.OrdinalIgnoreCase)
                ? true
                : null;
    }

    /// <summary>PRAGMAs whose assignment changes only this connection's own state, so it takes no lock. Each was
    /// confirmed in the engine source (<c>update_pragma</c> in core/translate/pragma.rs): the setter is applied to the
    /// connection while the statement is prepared, and returns <c>TransactionMode::None</c>, so the program has no
    /// Transaction opcode. cache_size reads the page size from the header for a negative value, a read. Applications
    /// run the first two on every connection they open or rent, reads included, so these must never cost an EXPLAIN
    /// or, worse, a turn. Add a PRAGMA only after confirming it the same way; any other assignment is a write
    /// (<see cref="ClassifyByText"/>).</summary>
    private static readonly HashSet<string> ConnectionSettingPragmas = new(StringComparer.OrdinalIgnoreCase)
    {
        "busy_timeout", "foreign_keys", "query_only", "cache_size",
    };

    /// <summary>PRAGMAs that take an argument and are still queries: the engine sends them to <c>query_pragma</c>, not
    /// <c>update_pragma</c> (<c>translate_pragma</c> in core/translate/pragma.rs), so preparing one applies nothing and
    /// EXPLAIN may compile it.</summary>
    private static readonly HashSet<string> QueryPragmasWithArgument = new(StringComparer.OrdinalIgnoreCase)
    {
        "index_info", "index_xinfo", "index_list", "foreign_key_list", "table_list", "table_info", "table_xinfo",
        "integrity_check", "quick_check", "database_list",
    };

    private enum PragmaShape
    {
        NotPragma,

        /// <summary>Starts with PRAGMA but isn't one of the shapes below.</summary>
        Unparsed,

        /// <summary><c>PRAGMA [schema.]name</c>.</summary>
        NoArgument,

        /// <summary><c>PRAGMA [schema.]name = value</c> or <c>PRAGMA [schema.]name(value)</c>.</summary>
        Argument,
    }

    /// <summary>The shape of a PRAGMA statement, with its schema prefix (empty when none), name and argument.</summary>
    private static PragmaShape ParsePragma(
        ReadOnlySpan<char> text, out ReadOnlySpan<char> schema, out ReadOnlySpan<char> name, out ReadOnlySpan<char> value)
    {
        schema = name = value = [];
        const string Pragma = "PRAGMA";
        if (text.Length <= Pragma.Length || !text[..Pragma.Length].Equals(Pragma, StringComparison.OrdinalIgnoreCase)
            || !char.IsWhiteSpace(text[Pragma.Length]))
        {
            return PragmaShape.NotPragma;
        }

        var rest = text[Pragma.Length..].TrimStart();
        var length = IdentifierLength(rest);
        name = rest[..length];
        rest = rest[length..];
        if (rest.StartsWith(".") && !name.IsEmpty)
        {
            schema = name;
            rest = rest[1..];
            length = IdentifierLength(rest);
            name = rest[..length];
            rest = rest[length..];
        }

        if (name.IsEmpty)
        {
            return PragmaShape.Unparsed;
        }

        rest = rest.Trim();
        if (rest.IsEmpty)
        {
            return PragmaShape.NoArgument;
        }

        if (rest[0] == '=')
        {
            value = rest[1..].Trim();
        }
        else if (rest[0] == '(' && rest[^1] == ')')
        {
            value = rest[1..^1].Trim();
        }
        else
        {
            return PragmaShape.Unparsed;
        }

        return value.IsEmpty ? PragmaShape.Unparsed : PragmaShape.Argument;
    }

    private static int IdentifierLength(ReadOnlySpan<char> text)
    {
        var length = 0;
        while (length < text.Length && (char.IsAsciiLetterOrDigit(text[length]) || text[length] == '_'))
        {
            length++;
        }

        return length;
    }

    /// <summary>A number or a bare word, optionally signed: nothing quoted, nothing more.</summary>
    private static bool IsPlainValue(ReadOnlySpan<char> value)
    {
        var start = value.Length > 0 && value[0] is '-' or '+' ? 1 : 0;
        if (start == value.Length)
        {
            return false;
        }

        foreach (var c in value[start..])
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '_' && c != '.')
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>A statement's text as a PRAGMA is read, the same for classifying it (<see cref="ClassifyByText"/>) and for
    /// following its busy timeout (<see cref="TrackBusyTimeout"/>), so the two can't disagree: no leading comments, cut
    /// at its first trailing one, which the engine skips too. A value quoted around comment characters is cut short
    /// and no longer plain, so it stays a doubt.</summary>
    private static ReadOnlySpan<char> PragmaText(string sql) => WithoutTrailingComment(StatementText(sql));

    /// <summary><paramref name="text"/> without the comments at its end. A comment with anything but more comments,
    /// whitespace or semicolons after it is in the middle, and the text is returned as it is, so a PRAGMA it splits
    /// stays unparsed rather than losing its argument.</summary>
    private static ReadOnlySpan<char> WithoutTrailingComment(ReadOnlySpan<char> text)
    {
        var block = text.IndexOf("/*");
        var line = text.IndexOf("--");
        var first = block < 0 ? line : line < 0 ? block : Math.Min(block, line);
        if (first < 0)
        {
            return text;
        }

        var rest = text[first..];
        while (true)
        {
            rest = rest.TrimStart().TrimStart(';').TrimStart();
            if (rest.IsEmpty)
            {
                return text[..first].TrimEnd().TrimEnd(';').TrimEnd();
            }

            if (rest.StartsWith("--"))
            {
                var newline = rest.IndexOf('\n');
                rest = newline < 0 ? [] : rest[(newline + 1)..];
            }
            else if (rest.StartsWith("/*"))
            {
                var end = rest.IndexOf("*/");
                rest = end < 0 ? [] : rest[(end + 2)..];
            }
            else
            {
                return text;
            }
        }
    }

    /// <summary>The statement's text as the text answers read it: no leading whitespace or comments
    /// (<see cref="StripLeadingTrivia"/>), no trailing semicolons.</summary>
    private static ReadOnlySpan<char> StatementText(string sql) => StripLeadingTrivia(sql).TrimEnd(';').TrimEnd();

    /// <summary><paramref name="sql"/> without the whitespace and comments in front of its first word, so a comment
    /// can't hide what a statement is. An unterminated block comment leaves nothing.</summary>
    internal static ReadOnlySpan<char> StripLeadingTrivia(string sql)
    {
        var text = sql.AsSpan().Trim();
        while (true)
        {
            if (text.StartsWith("--"))
            {
                var newline = text.IndexOf('\n');
                text = newline < 0 ? [] : text[(newline + 1)..].TrimStart();
            }
            else if (text.StartsWith("/*"))
            {
                var end = text.IndexOf("*/");
                text = end < 0 ? [] : text[(end + 2)..].TrimStart();
            }
            else
            {
                return text;
            }
        }
    }

    /// <summary>Whether EXPLAIN shows <paramref name="sql"/> taking the write lock (<see cref="Writes"/>), or null when
    /// it can't say.</summary>
    internal bool? ExplainWrites(string sql)
    {
        _writeTurn!.CountExplain();
        var gate = _syncDatabase?.ApplyGate;
        try
        {
            TursoStatus status;
            IntPtr stmt, errorPtr;
            ApplyGateHolds.Enter(gate);
            try
            {
                status = TursoNative.ConnectionPrepareSingle(_connection, "EXPLAIN " + sql, out stmt, out errorPtr);
            }
            finally
            {
                ApplyGateHolds.Exit(gate);
            }

            TursoSyncDatabase.Check(status, errorPtr, "prepare_single");

            // No owner: the EXPLAIN takes no turn of its own.
            using var explain = new TursoRawStatement(stmt, _pump, gate);
            if (explain.ColumnCount < 4 || !explain.ColumnName(1).Equals("opcode", StringComparison.OrdinalIgnoreCase)
                || !explain.ColumnName(3).Equals("p2", StringComparison.OrdinalIgnoreCase))
            {
                return null;
            }

            var any = false;
            var writes = false;
            while (explain.Step())
            {
                any = true;
                var opcode = explain.GetValue(1) as string;
                if (opcode is null)
                {
                    return null;
                }

                if (opcode == "Transaction" ? explain.GetValue(3) is not (TransactionModeNone or TransactionModeRead)
                    : WriteOpcodes.Contains(opcode))
                {
                    writes = true;
                }
            }

            return any ? writes : null;
        }
        catch (TursoException)
        {
            return null;
        }
    }

    /// <summary>Execute non-query SQL and return rows affected.</summary>
    public int Execute(string sql)
    {
        using var stmt = Prepare(sql);
        while (stmt.Step())
        {
            // drain any rows
        }

        return stmt.RowsAffected;
    }

    /// <summary>Execute SQL and return the first column of the first row, or null.</summary>
    public object? QueryScalar(string sql)
    {
        using var stmt = Prepare(sql);
        return stmt.Step() ? stmt.GetValue(0) : null;
    }

    // ---- extensibility: UDFs / aggregates / collations / load-extension --------------------------

    /// <summary>Register (or, when <paramref name="function"/> is null, unregister) a scalar function.</summary>
    public void RegisterScalarFunction(string name, int argc, bool deterministic, Func<object?[], object?>? function)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(name);
        if (function is null)
        {
            Unregister(name);
            return;
        }

        _extensionHandles.Add(new ScalarFunctionRegistration(name, argc, deterministic, function).Register(_connection));
    }

    /// <summary>Register (or, when <paramref name="step"/> is null, unregister) an aggregate function.</summary>
    public void RegisterAggregateFunction(string name, int argc, object? seed, Func<object?, object?[], object?>? step, Func<object?, object?> finalize)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(name);
        if (step is null)
        {
            Unregister(name);
            return;
        }

        ArgumentNullException.ThrowIfNull(finalize);
        _extensionHandles.Add(new AggregateFunctionRegistration(name, argc, seed, step, finalize).Register(_connection));
    }

    /// <summary>Register (or, when <paramref name="comparison"/> is null, unregister) a collation.</summary>
    public void RegisterCollation(string name, Func<string, string, int>? comparison)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(name);
        if (comparison is null)
        {
            var status = TursoNative.UnregisterCollation(_connection, name, out var errorPtr);
            TursoSyncDatabase.Check(status, errorPtr, "unregister_collation");
            return;
        }

        _extensionHandles.Add(new CollationRegistration(name, comparison).Register(_connection));
    }

    /// <summary>Enable or disable loadable extensions on this connection.</summary>
    public void EnableLoadExtension(bool enabled)
    {
        ThrowIfDisposed();
        var status = TursoNative.EnableLoadExtension(_connection, enabled, out var errorPtr);
        TursoSyncDatabase.Check(status, errorPtr, "enable_load_extension");
    }

    /// <summary>Load a SQLite extension from <paramref name="path"/>.</summary>
    public void LoadExtension(string path)
    {
        ThrowIfDisposed();
        ArgumentNullException.ThrowIfNull(path);
        var status = TursoNative.LoadExtension(_connection, path, out var errorPtr);
        TursoSyncDatabase.Check(status, errorPtr, "load_extension");
    }

    private void Unregister(string name)
    {
        var status = TursoNative.UnregisterFunction(_connection, name, out var errorPtr);
        TursoSyncDatabase.Check(status, errorPtr, "unregister_function");
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_connection != IntPtr.Zero)
        {
            TursoNative.ConnectionClose(_connection, out var errorPtr);
            if (errorPtr != IntPtr.Zero)
            {
                TursoNative.FreeString(errorPtr);
            }

            TursoNative.ConnectionDeinit(_connection);
            _connection = IntPtr.Zero;
        }

        // After the close, which has rolled back whatever the connection held, so the next writer finds the lock free.
        ReleaseWriteTurn();

        // A base (local) connection owns its database handle; a synced connection's database is owned and
        // disposed by its TursoSyncDatabase.
        if (_baseDatabase != IntPtr.Zero)
        {
            TursoNative.DatabaseDeinit(_baseDatabase);
            _baseDatabase = IntPtr.Zero;
        }

        // Free UDF/aggregate/collation context handles after the connection is gone (native destructors
        // have already run; aggregate invocation handles are freed by their native destructor or here).
        foreach (var handle in _extensionHandles)
        {
            if (handle.Target is AggregateFunctionRegistration aggregate)
            {
                aggregate.FreeInvocations();
            }

            if (handle.IsAllocated)
            {
                handle.Free();
            }
        }

        _extensionHandles.Clear();
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);
}

/// <summary>
/// The apply gates (<see cref="TursoSyncDatabase.ApplyGate"/>) this thread holds for a native prepare or step in
/// progress, so that a user function, aggregate or collation the engine runs inside that call can let them go.
///
/// <para>Held across a callback, a gate could deadlock: the callback calls anything that takes the database's
/// operation lock (opening a connection, <c>Push</c>, <c>Stats</c>, <c>Pull</c>) while another thread's
/// <c>Pull</c> holds that lock and waits for this thread's read lock to apply. And a callback calling <c>Pull</c>
/// itself would ask for the write lock while holding a read lock, which <see cref="ReaderWriterLockSlim"/> refuses.
/// So user code always runs holding none (<see cref="Suspend"/>), and the gates are taken back when it returns. While
/// the callback runs, an apply may go ahead under the statement that called it, as it always could before the
/// gate.</para>
/// </summary>
internal static class ApplyGateHolds
{
    [ThreadStatic] private static List<ReaderWriterLockSlim>? t_held;

    /// <summary>Take <paramref name="gate"/> shared for one native call (nothing for a local connection).</summary>
    internal static void Enter(ReaderWriterLockSlim? gate)
    {
        if (gate is null)
        {
            return;
        }

        gate.EnterReadLock();
        (t_held ??= []).Add(gate);
    }

    /// <summary>Let go of the <paramref name="gate"/> the matching <see cref="Enter"/> took.</summary>
    internal static void Exit(ReaderWriterLockSlim? gate)
    {
        if (gate is null)
        {
            return;
        }

        t_held!.RemoveAt(t_held.Count - 1);
        gate.ExitReadLock();
    }

    /// <summary>Release every gate this thread holds until the returned scope is disposed, then take them back in
    /// the order they were taken. A statement the callback runs takes its own.</summary>
    internal static Suspended Suspend()
    {
        var held = t_held;
        if (held is null || held.Count == 0)
        {
            return default;
        }

        t_held = null;
        for (var i = held.Count - 1; i >= 0; i--)
        {
            held[i].ExitReadLock();
        }

        return new Suspended(held);
    }

    internal readonly struct Suspended(List<ReaderWriterLockSlim>? held) : IDisposable
    {
        public void Dispose()
        {
            if (held is null)
            {
                return;
            }

            foreach (var gate in held)
            {
                gate.EnterReadLock();
            }

            t_held = held;
        }
    }
}

/// <summary>A prepared statement. Binding is 1-based; column access is 0-based.</summary>
public sealed class TursoRawStatement : IDisposable
{
    private readonly Action? _pump;
    private readonly ReaderWriterLockSlim? _applyGate;
    private readonly TursoRawConnection? _owner;
    private IntPtr _statement;
    private bool _disposed;

    internal TursoRawStatement(
        IntPtr statement, Action? pump, ReaderWriterLockSlim? applyGate = null, TursoRawConnection? owner = null,
        string sql = "")
    {
        _statement = statement;
        _pump = pump;
        _applyGate = applyGate;
        _owner = owner;
        Sql = sql;
    }

    /// <summary>The SQL this was prepared from.</summary>
    internal string Sql { get; }

    /// <summary>Whether this statement takes the write lock, once its connection has asked
    /// (<see cref="TursoRawConnection.EnterTurnFor"/>).</summary>
    internal bool? Writes { get; set; }

    /// <summary>The connection's turn generation this statement is counted under, or 0 when it isn't
    /// (<see cref="TursoRawConnection.EnterTurnFor"/>).</summary>
    internal int TurnCountedIn { get; set; }

    /// <summary>The statement's own IO after a step answered <c>Io</c>: the step's continuation, so it takes turns
    /// with a pull's apply exactly as the step does. The sync pump before it holds nothing.</summary>
    private TursoStatus RunIoOnce(out IntPtr errorPtr)
    {
        ApplyGateHolds.Enter(_applyGate);
        try
        {
            return TursoNative.StatementRunIo(_statement, out errorPtr);
        }
        finally
        {
            ApplyGateHolds.Exit(_applyGate);
        }
    }

    /// <summary>One native step, taking turns with a pull's apply (<see cref="TursoSyncDatabase.ApplyGate"/>).</summary>
    private TursoStatus StepOnce(out IntPtr errorPtr)
    {
        ApplyGateHolds.Enter(_applyGate);
        try
        {
            return TursoNative.StatementStep(_statement, out errorPtr);
        }
        finally
        {
            ApplyGateHolds.Exit(_applyGate);
        }
    }

    /// <summary>Advance one row. Returns true on a row, false when the statement is done.</summary>
    public bool Step()
    {
        ThrowIfDisposed();

        // Before the first native call, and holding no apply gate (TursoWriteTurn says why that order matters).
        _owner?.EnterTurnFor(this);
        while (true)
        {
            var status = StepOnce(out var errorPtr);
            switch (status)
            {
                case TursoStatus.Row:
                    FreeIf(errorPtr);
                    return true;
                case TursoStatus.Done:
                    FreeIf(errorPtr);
                    _owner?.LeaveTurnFor(this);
                    return false;
                case TursoStatus.Io:
                    FreeIf(errorPtr);
                    _pump?.Invoke();                          // sync pump first (gated: null for local-only)…
                    var io = RunIoOnce(out var ioErr);
                    TursoSyncDatabase.Check(io, ioErr, "statement_run_io"); // …then local statement IO
                    continue;
                default:
                    // Contention surfaces to the caller with TursoException.IsBusy set; see the note in
                    // TursoRawConnection on why it is deliberately not waited out here.
                    TursoSyncDatabase.Check(status, errorPtr, "statement_step");
                    return false; // unreachable
            }
        }
    }

    /// <summary>Reset the statement for re-execution.</summary>
    public void Reset()
    {
        ThrowIfDisposed();
        var status = TursoNative.StatementReset(_statement, out var errorPtr);
        _owner?.LeaveTurnFor(this);
        TursoSyncDatabase.Check(status, errorPtr, "statement_reset");
    }

    /// <summary>Rows affected by the last execution.</summary>
    public int RowsAffected => checked((int)TursoNative.StatementRowsAffected(_statement));

    /// <summary>Result column count.</summary>
    public int ColumnCount => checked((int)TursoNative.StatementColumnCount(_statement));

    /// <summary>Number of bind parameters.</summary>
    public int ParameterCount => checked((int)TursoNative.StatementParameterCount(_statement));

    /// <summary>Name of result column <paramref name="ordinal"/> (0-based).</summary>
    public string ColumnName(int ordinal)
    {
        var ptr = TursoNative.StatementColumnName(_statement, (nuint)ordinal);
        if (ptr == IntPtr.Zero)
        {
            return string.Empty;
        }

        try
        {
            return Marshal.PtrToStringUTF8(ptr) ?? string.Empty;
        }
        finally
        {
            TursoNative.FreeString(ptr);
        }
    }

    /// <summary>Native value kind of column <paramref name="ordinal"/>.</summary>
    internal TursoValueKind ValueKind(int ordinal) => TursoNative.StatementRowValueKind(_statement, (nuint)ordinal);

    /// <summary>Declared SQLite type of column <paramref name="ordinal"/> (e.g. "TEXT"), or empty.</summary>
    public string Decltype(int ordinal)
    {
        var ptr = TursoNative.StatementColumnDecltype(_statement, (nuint)ordinal);
        if (ptr == IntPtr.Zero)
        {
            return string.Empty;
        }

        try
        {
            return Marshal.PtrToStringUTF8(ptr) ?? string.Empty;
        }
        finally
        {
            TursoNative.FreeString(ptr);
        }
    }

    /// <summary>Declared name (with sigil) of the 1-based bind parameter at <paramref name="position"/>.</summary>
    public string ParameterName(int position)
    {
        var ptr = TursoNative.StatementParameterName(_statement, position);
        if (ptr == IntPtr.Zero)
        {
            return string.Empty;
        }

        try
        {
            return Marshal.PtrToStringUTF8(ptr) ?? string.Empty;
        }
        finally
        {
            TursoNative.FreeString(ptr);
        }
    }

    /// <summary>1-based position of named parameter <paramref name="name"/>, or 0 if not found.</summary>
    public int NamedPosition(string name)
    {
        var index = TursoNative.StatementNamedPosition(_statement, name);
        return index < 1 ? 0 : checked((int)index);
    }

    /// <summary>Bind a CLR value at 1-based <paramref name="position"/>.</summary>
    public void Bind(int position, object? value)
    {
        ThrowIfDisposed();
        var pos = (nuint)position;
        TursoStatus status = value switch
        {
            null or DBNull => TursoNative.StatementBindNull(_statement, pos),
            bool b => TursoNative.StatementBindInt(_statement, pos, b ? 1 : 0),
            int i => TursoNative.StatementBindInt(_statement, pos, i),
            long l => TursoNative.StatementBindInt(_statement, pos, l),
            short s => TursoNative.StatementBindInt(_statement, pos, s),
            byte bt => TursoNative.StatementBindInt(_statement, pos, bt),
            double d => TursoNative.StatementBindDouble(_statement, pos, d),
            float f => TursoNative.StatementBindDouble(_statement, pos, f),
            byte[] blob => BindBytes(pos, blob, isText: false),
            string str => BindBytes(pos, Encoding.UTF8.GetBytes(str), isText: true),
            _ => BindBytes(pos, Encoding.UTF8.GetBytes(Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture) ?? ""), isText: true),
        };
        TursoSyncDatabase.Check(status, IntPtr.Zero, "bind");
    }

    /// <summary>Read column <paramref name="ordinal"/> as a CLR value.</summary>
    public object? GetValue(int ordinal)
    {
        var index = (nuint)ordinal;
        return TursoNative.StatementRowValueKind(_statement, index) switch
        {
            TursoValueKind.Null or TursoValueKind.Unknown => null,
            TursoValueKind.Integer => TursoNative.StatementRowValueInt(_statement, index),
            TursoValueKind.Real => TursoNative.StatementRowValueDouble(_statement, index),
            TursoValueKind.Text => Encoding.UTF8.GetString(ReadBytes(index)),
            TursoValueKind.Blob => ReadBytes(index),
            _ => null,
        };
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        if (_statement != IntPtr.Zero)
        {
            TursoNative.StatementFinalize(_statement, out var errorPtr);
            if (errorPtr != IntPtr.Zero)
            {
                TursoNative.FreeString(errorPtr);
            }

            TursoNative.StatementDeinit(_statement);
            _statement = IntPtr.Zero;
        }

        // After the finalize, which ends an autocommit write the statement left unfinished.
        _owner?.LeaveTurnFor(this);
    }

    private TursoStatus BindBytes(nuint position, byte[] bytes, bool isText)
    {
        if (bytes.Length == 0)
        {
            return isText
                ? TursoNative.StatementBindText(_statement, position, IntPtr.Zero, 0)
                : TursoNative.StatementBindBlob(_statement, position, IntPtr.Zero, 0);
        }

        var handle = GCHandle.Alloc(bytes, GCHandleType.Pinned);
        try
        {
            var ptr = handle.AddrOfPinnedObject();
            var len = (nuint)bytes.Length;
            return isText
                ? TursoNative.StatementBindText(_statement, position, ptr, len)
                : TursoNative.StatementBindBlob(_statement, position, ptr, len);
        }
        finally
        {
            handle.Free();
        }
    }

    private byte[] ReadBytes(nuint index)
    {
        var length = TursoNative.StatementRowValueBytesCount(_statement, index);
        if (length <= 0)
        {
            return [];
        }

        var ptr = TursoNative.StatementRowValueBytesPtr(_statement, index);
        if (ptr == IntPtr.Zero)
        {
            return [];
        }

        var dst = new byte[length];
        Marshal.Copy(ptr, dst, 0, checked((int)length));
        return dst;
    }

    private static void FreeIf(IntPtr errorPtr)
    {
        if (errorPtr != IntPtr.Zero)
        {
            TursoNative.FreeString(errorPtr);
        }
    }

    private void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);
}
