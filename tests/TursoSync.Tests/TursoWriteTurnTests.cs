using System.Collections.Concurrent;
using System.Diagnostics;
using Turso.Sync;

namespace TursoSync.Tests;

/// <summary>
/// The write turn (<see cref="TursoWriteTurn"/>): writers of one process take the write lock one at a time, in the
/// order they asked, so none fails busy while the lock changes hands among the others. No test here waits on real
/// time: a writer is known to be queued from <see cref="TursoWriteTurn.Queued"/>, a wait is run out on a replaced
/// <see cref="TursoWriteTurn.Clock"/> or a timeout that never waits, and the waits on signals carry a generous bound
/// only so that a broken turn fails the test instead of hanging it.
/// </summary>
[TestClass]
public class TursoWriteTurnTests
{
    /// <summary>Bound on a wait for a signal, and the tests' busy timeout. Reached only when the turn is broken, and kept
    /// short so that a broken turn fails the class inside a minute rather than hanging it.</summary>
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(5);

    private string _dir = string.Empty;
    private TursoSyncDatabase? _db;

    [TestInitialize]
    public void Setup()
    {
        if (!TursoNativeLibrary.IsAvailable())
        {
            Assert.Inconclusive("turso_sync_sdk_kit native library not found");
        }

        _dir = Path.Combine(Path.GetTempPath(), "tursosync-turn-" + Guid.NewGuid().ToString("n"));
        Directory.CreateDirectory(_dir);
    }

    [TestCleanup]
    public void Teardown()
    {
        TursoConnection.ClearPool();
        _db?.Dispose();
        if (_dir.Length == 0 || !Directory.Exists(_dir))
        {
            return; // Setup stopped before making one (no native library)
        }

        try
        {
            Directory.Delete(_dir, recursive: true);
        }
        catch (IOException)
        {
            // best effort
        }
    }

    private TursoSyncDatabase Database()
    {
        _db ??= TursoSyncDatabase.Create(new TursoSyncConfig { Path = Path.Combine(_dir, "store.db"), BootstrapIfEmpty = false });
        return _db;
    }

    private TursoRawConnection Connect(int busyTimeoutMs = 5_000)
    {
        var connection = TursoRawConnection.Open(Database(), busyTimeoutMs);
        return connection;
    }

    private TursoRawConnection CreateTable()
    {
        var setup = Connect();
        setup.Execute("CREATE TABLE IF NOT EXISTS t (id INTEGER PRIMARY KEY, v TEXT)");
        return setup;
    }

    private static List<string> Values(TursoRawConnection connection)
    {
        var values = new List<string>();
        using var select = connection.Prepare("SELECT v FROM t ORDER BY id");
        while (select.Step())
        {
            values.Add((string)select.GetValue(0)!);
        }

        return values;
    }

    /// <summary>Signals each time a writer joins the line, with how many are waiting then.</summary>
    private static BlockingCollection<int> WatchQueue(TursoWriteTurn turn)
    {
        var queued = new BlockingCollection<int>();
        turn.Queued = queued.Add;
        return queued;
    }

    private static int NextQueued(BlockingCollection<int> queued)
    {
        queued.TryTake(out var waiting, HangGuard).Should().BeTrue("a writer should have joined the line");
        return waiting;
    }

    private static Thread Writer(TursoRawConnection connection, string value, ConcurrentQueue<Exception> errors)
    {
        var thread = new Thread(() =>
        {
            try
            {
                connection.Execute($"INSERT INTO t (v) VALUES ('{value}')");
            }
            catch (Exception ex)
            {
                errors.Enqueue(ex);
            }
        }) { IsBackground = true };
        thread.Start();
        return thread;
    }

    private static void Join(Thread thread) => thread.Join(HangGuard).Should().BeTrue("the writer should have finished");

    [TestMethod]
    public void Writers_Waiting_For_A_Transaction_Go_In_The_Order_They_Asked()
    {
        using var setup = CreateTable();
        using var a = Connect();
        using var b = Connect();
        using var c = Connect();
        var turn = Database().WriteTurn;
        var queued = WatchQueue(turn);
        var errors = new ConcurrentQueue<Exception>();

        a.Execute("BEGIN IMMEDIATE");
        a.Execute("INSERT INTO t (v) VALUES ('a')");

        var writerB = Writer(b, "b", errors);
        NextQueued(queued).Should().Be(1);
        var writerC = Writer(c, "c", errors);
        NextQueued(queued).Should().Be(2);

        a.Execute("COMMIT");
        Join(writerB);
        Join(writerC);

        errors.Should().BeEmpty();
        Values(setup).Should().Equal("a", "b", "c");
        turn.Holder.Should().BeNull();
    }

    [TestMethod]
    public void A_Writer_That_Just_Committed_Queues_Behind_The_Writer_Already_Waiting()
    {
        using var setup = CreateTable();
        using var a = Connect();
        using var b = Connect();
        var turn = Database().WriteTurn;
        var queued = WatchQueue(turn);
        var errors = new ConcurrentQueue<Exception>();

        a.Execute("BEGIN IMMEDIATE");
        a.Execute("INSERT INTO t (v) VALUES ('a1')");
        var writerB = Writer(b, "b", errors);
        NextQueued(queued).Should().Be(1);

        // A's next write starts the moment its commit returns, before B's thread can have run: it must wait for B.
        a.Execute("COMMIT");
        a.Execute("INSERT INTO t (v) VALUES ('a2')");
        Join(writerB);

        errors.Should().BeEmpty();
        Values(setup).Should().Equal("a1", "b", "a2");
    }

    [TestMethod]
    public void Reads_Neither_Take_Nor_Wait_For_The_Turn()
    {
        using var setup = CreateTable();
        setup.Execute("INSERT INTO t (v) VALUES ('before')");
        using var a = Connect();
        using var b = Connect();
        using var reader = Connect(busyTimeoutMs: -1);
        var turn = Database().WriteTurn;
        var queued = WatchQueue(turn);
        var errors = new ConcurrentQueue<Exception>();

        a.Execute("BEGIN IMMEDIATE");
        a.Execute("INSERT INTO t (v) VALUES ('a')");

        // Held: a read goes ahead. Its busy timeout never waits, so a read that asked for the turn would fail here.
        Values(reader).Should().Equal("before");
        reader.HoldsWriteTurn.Should().BeFalse();

        var writerB = Writer(b, "b", errors);
        NextQueued(queued).Should().Be(1);

        // Held, with a writer queued: reads still go ahead, inside a deferred transaction too.
        Values(reader).Should().Equal("before");
        reader.Execute("BEGIN");
        Values(reader).Should().Equal("before");
        reader.Execute("COMMIT");
        reader.HoldsWriteTurn.Should().BeFalse();
        turn.WaitingCount.Should().Be(1);

        a.Execute("COMMIT");
        Join(writerB);
        errors.Should().BeEmpty();
    }

    [TestMethod]
    public void A_Deferred_Transaction_Takes_The_Turn_At_Its_First_Write_And_Keeps_It_To_The_End()
    {
        using var setup = CreateTable();
        using var a = Connect();
        var turn = Database().WriteTurn;

        a.Execute("BEGIN");
        Values(a).Should().BeEmpty();
        a.HoldsWriteTurn.Should().BeFalse("a deferred BEGIN and a read take no turn");

        a.Execute("INSERT INTO t (v) VALUES ('a')");
        turn.Holder.Should().BeSameAs(a);
        a.Execute("INSERT INTO t (v) VALUES ('a2')");
        Values(a).Should().Equal("a", "a2");
        turn.Holder.Should().BeSameAs(a, "the turn is kept for the whole transaction");

        a.Execute("COMMIT");
        turn.Holder.Should().BeNull();
    }

    [TestMethod]
    public void The_Turn_Is_Released_On_Commit_And_On_Rollback()
    {
        using var setup = CreateTable();
        using var a = Connect();
        var turn = Database().WriteTurn;

        a.Execute("BEGIN IMMEDIATE");
        turn.Holder.Should().BeSameAs(a);
        a.Execute("INSERT INTO t (v) VALUES ('committed')");
        a.Execute("COMMIT");
        turn.Holder.Should().BeNull();

        a.Execute("BEGIN IMMEDIATE");
        a.Execute("INSERT INTO t (v) VALUES ('rolled back')");
        a.Rollback();
        turn.Holder.Should().BeNull();

        // A single write takes it for that statement only.
        a.Execute("INSERT INTO t (v) VALUES ('single')");
        turn.Holder.Should().BeNull();
        Values(a).Should().Equal("committed", "single");
    }

    [TestMethod]
    public void A_Read_Left_Open_Across_Commit_Does_Not_Keep_The_Turn()
    {
        using var setup = CreateTable();
        setup.Execute("INSERT INTO t (v) VALUES ('x'), ('y')");
        using var a = Connect();
        var turn = Database().WriteTurn;

        a.Execute("BEGIN IMMEDIATE");
        using var select = a.Prepare("SELECT v FROM t ORDER BY id");
        select.Step().Should().BeTrue();
        a.Execute("INSERT INTO t (v) VALUES ('z')");
        a.Execute("COMMIT");

        turn.Holder.Should().BeNull("a reader holds no lock once the transaction is over");
        select.Step().Should().BeTrue();
    }

    [TestMethod]
    public void An_Interrupted_Waiter_Leaves_The_Line()
    {
        using var setup = CreateTable();
        using var a = Connect();
        using var b = Connect();
        var turn = Database().WriteTurn;
        var queued = WatchQueue(turn);
        var errors = new ConcurrentQueue<Exception>();

        a.Execute("BEGIN IMMEDIATE");
        var writerB = Writer(b, "b", errors);
        NextQueued(queued).Should().Be(1);
        writerB.Interrupt();
        Join(writerB);

        errors.Should().ContainSingle().Which.Should().BeOfType<ThreadInterruptedException>();
        turn.WaitingCount.Should().Be(0);
        a.Execute("COMMIT");
        turn.Holder.Should().BeNull("an interrupted waiter must not be handed the turn");
    }

    [TestMethod]
    public void A_Failing_Statement_Releases_The_Turn_When_It_Is_Disposed()
    {
        using var setup = CreateTable();
        setup.Execute("INSERT INTO t (id, v) VALUES (1, 'x')");
        using var a = Connect();
        var turn = Database().WriteTurn;

        var duplicate = a.Prepare("INSERT INTO t (id, v) VALUES (1, 'y')");
        var step = () => duplicate.Step();
        step.Should().Throw<TursoException>().Where(ex => ex.Kind == TursoErrorKind.Constraint);
        turn.Holder.Should().BeSameAs(a, "a failed statement keeps the turn until it is disposed");
        duplicate.Dispose();
        turn.Holder.Should().BeNull();

        // Inside a transaction the failure leaves the transaction, and the turn, to the caller.
        a.Execute("BEGIN IMMEDIATE");
        var inTransaction = () => a.Execute("INSERT INTO t (id, v) VALUES (1, 'z')");
        inTransaction.Should().Throw<TursoException>();
        turn.Holder.Should().BeSameAs(a);
        a.Rollback();
        turn.Holder.Should().BeNull();
    }

    [TestMethod]
    public void Disposing_A_Connection_Mid_Transaction_Releases_The_Turn()
    {
        using var setup = CreateTable();
        var a = Connect();
        using var b = Connect(busyTimeoutMs: -1);
        var turn = Database().WriteTurn;

        a.Execute("BEGIN IMMEDIATE");
        a.Execute("INSERT INTO t (v) VALUES ('discarded')");
        a.Dispose();

        turn.Holder.Should().BeNull();
        b.Execute("INSERT INTO t (v) VALUES ('b')");
        Values(b).Should().Equal("b");
    }

    [TestMethod]
    public void Returning_A_Connection_To_The_Pool_Releases_The_Turn()
    {
        var cs = $"Data Source={Path.Combine(_dir, "pooled.db")};Sync=true";
        using (var setup = new TursoConnection(cs))
        {
            setup.Open();
            setup.ExecuteNonQuery("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
        }

        // A transaction left open when the connection closes.
        var conn = new TursoConnection(cs);
        conn.Open();
        var turn = conn.SyncDatabase!.WriteTurn;
        var tx = conn.BeginTransaction();
        turn.Holder.Should().NotBeNull();
        conn.Close();
        turn.Holder.Should().BeNull();
        GC.KeepAlive(tx);

        // A write whose reader was left open, holding the statement under the turn.
        conn.Open();
        using var command = conn.CreateCommand();
        command.CommandText = "INSERT INTO t (v) VALUES ('r') RETURNING id";
        var reader = command.ExecuteReader();
        reader.Read().Should().BeTrue();
        turn.Holder.Should().NotBeNull();
        conn.Close();
        turn.Holder.Should().BeNull();
        reader.Dispose();
        conn.Dispose();
    }

    [TestMethod]
    public void A_Failed_Begin_Immediate_Releases_The_Turn()
    {
        // A second path to the same file gets a turn of its own, so its connection holds the lock unseen, as another
        // process would: the BEGIN IMMEDIATE below takes its turn, then fails busy in the engine.
        var real = Path.Combine(_dir, "real");
        Directory.CreateDirectory(real);
        var alias = Path.Combine(_dir, "alias");
        try
        {
            Directory.CreateSymbolicLink(alias, real);
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or PlatformNotSupportedException)
        {
            Assert.Inconclusive($"symbolic links unavailable: {ex.Message}");
        }

        var cs = (string dir, int timeout) => $"Data Source={Path.Combine(dir, "local.db")};Pooling=False;Busy Timeout={timeout}";
        using var unseen = new TursoConnection(cs(alias, 5000));
        unseen.Open();
        unseen.ExecuteNonQuery("CREATE TABLE t (id INTEGER PRIMARY KEY)");
        using var conn = new TursoConnection(cs(real, -1));
        conn.Open();
        var turn = conn.Raw.WriteTurn!;
        unseen.Raw.WriteTurn.Should().NotBeSameAs(turn);

        using (unseen.BeginTransaction())
        {
            var begin = () => conn.BeginTransaction();
            begin.Should().Throw<TursoException>().Where(ex => ex.IsBusy);
            turn.Holder.Should().BeNull();
            conn.InTransaction.Should().BeFalse();
        }

        // The engine's busy handler was the fallback, and with the lock free the turn works as before.
        using var tx = conn.BeginTransaction();
        turn.Holder.Should().BeSameAs(conn.Raw);
        tx.Commit();
        turn.Holder.Should().BeNull();
    }

    [TestMethod]
    public void A_Writer_That_Cannot_Wait_Fails_Busy_And_Leaves_The_Line()
    {
        using var setup = CreateTable();
        using var a = Connect();
        using var noWait = Connect(busyTimeoutMs: -1);
        using var b = Connect(busyTimeoutMs: 5000);
        var turn = Database().WriteTurn;

        // A transaction held on this thread, and a write on another connection of the same thread: that write can
        // never get the turn while it waits, so it must end busy, not hang.
        a.Execute("BEGIN IMMEDIATE");
        var write = () => noWait.Execute("INSERT INTO t (v) VALUES ('x')");
        write.Should().Throw<TursoException>().Where(ex => ex.IsBusy);
        turn.WaitingCount.Should().Be(0);

        // A waiter whose busy timeout runs out leaves the line: the clock jumps past its deadline once it has joined.
        var now = 1_000L;
        turn.Clock = () => now;
        turn.Queued = _ => now += 5_000;
        var timedOut = () => b.Execute("INSERT INTO t (v) VALUES ('b')");
        timedOut.Should().Throw<TursoException>().Where(ex => ex.IsBusy && !ex.IsBusySnapshot);
        turn.WaitingCount.Should().Be(0);
        turn.Holder.Should().BeSameAs(a);

        a.Execute("COMMIT");
        turn.Holder.Should().BeNull("a waiter that gave up must not be handed the turn");
        b.HoldsWriteTurn.Should().BeFalse();
    }

    [TestMethod]
    [DataRow("SELECT * FROM t", false)]
    [DataRow("SELECT v FROM t WHERE id = ?", false)]
    [DataRow("SELECT v FROM t WHERE id = @id", false)]
    [DataRow("SELECT DISTINCT v FROM t ORDER BY v", false)]
    [DataRow("WITH x AS (SELECT 1) SELECT * FROM x", false)]
    [DataRow("SELECT twice(id) FROM t", false)]
    [DataRow("PRAGMA user_version", false)]
    [DataRow("PRAGMA main.user_version", false)]
    [DataRow("/* note */ PRAGMA user_version", false)]
    [DataRow("PRAGMA table_info(t)", false)]
    [DataRow("PRAGMA foreign_keys='ON'", true)] // quoted: may be a setter, never explained, a doubt
    [DataRow("PRAGMA busy_timeout = 5000 /* raise */", false)]
    [DataRow("PRAGMA busy_timeout = 5000 -- raise", false)]
    [DataRow("PRAGMA foreign_keys = '--'", true)]
    [DataRow("PRAGMA foreign_keys /* on */ = 1", true)] // a comment in the middle leaves it unparsed, never explained
    [DataRow("PRAGMA busy_timeout = 5000 -- raise\n/* and more */;", false)]
    [DataRow("PRAGMA main.foreign_keys = ON", true)]
    [DataRow("-- tuning\nPRAGMA journal_mode=WAL", true)]
    [DataRow("PRAGMA application_id = 7", true)]
    [DataRow("PRAGMA busy_timeout=5000;", false)]
    [DataRow("PRAGMA foreign_keys=ON;", false)]
    [DataRow("pragma FOREIGN_KEYS = off", false)]
    [DataRow("PRAGMA query_only(1)", false)]
    [DataRow("PRAGMA cache_size = -2000", false)]
    [DataRow("VACUUM INTO 'snapshot.db'", false)]
    [DataRow("EXPLAIN INSERT INTO t (v) VALUES (1)", false)]
    [DataRow("BEGIN", false)]
    [DataRow("BEGIN DEFERRED TRANSACTION", false)]
    [DataRow("COMMIT", false)]
    [DataRow("END", false)]
    [DataRow("commit transaction;", false)]
    [DataRow("EXPLAIN QUERY PLAN SELECT * FROM t", false)]
    [DataRow("ROLLBACK", false)]
    [DataRow("SAVEPOINT s", false)]
    [DataRow("RELEASE s", false)]
    [DataRow("BEGIN IMMEDIATE", true)]
    [DataRow("begin exclusive transaction;", true)]
    [DataRow("INSERT INTO t (v) VALUES (?)", true)]
    [DataRow("INSERT INTO t (v) VALUES ('x') RETURNING id", true)]
    [DataRow("WITH x AS (SELECT 1) INSERT INTO t (v) SELECT * FROM x", true)]
    [DataRow("UPDATE t SET v = :v WHERE id = :id", true)]
    [DataRow("DELETE FROM t", true)]
    [DataRow("REPLACE INTO t (id, v) VALUES (1, 'x')", true)]
    [DataRow("CREATE TABLE u (id)", true)]
    [DataRow("CREATE INDEX t_v ON t (v)", true)]
    [DataRow("DROP TABLE t", true)]
    [DataRow("ALTER TABLE t ADD COLUMN w TEXT", true)]
    [DataRow("PRAGMA user_version = 3", true)]
    [DataRow("PRAGMA wal_checkpoint", true)]
    [DataRow("INSERT INTO t (v) VALUES ('x'); SELECT 1", true)]
    [DataRow("SELECT 1; INSERT INTO t (v) VALUES ('x')", false)] // a prepare compiles only the first statement
    [DataRow("ATTACH 'other.db' AS aux", true)] // refused by this engine unless built with experimental attach
    [DataRow("INSERT INTO nowhere VALUES (1)", true)]
    [DataRow("not sql at all", true)]
    public void Statements_Are_Classified_As_Writes_Exactly_When_They_Take_The_Write_Lock(string sql, bool writes)
    {
        using var setup = CreateTable();
        setup.RegisterScalarFunction("twice", 1, deterministic: true, args => (long)args[0]! * 2);

        setup.Writes(sql).Should().Be(writes, sql);
    }

    /// <summary>The PRAGMAs answered from their text must agree with what the engine compiles them to: a program
    /// with no write-mode Transaction (nor any other write opcode), and readable, so never a doubt.</summary>
    [TestMethod]
    [DataRow("PRAGMA busy_timeout=5000;")]
    [DataRow("PRAGMA foreign_keys=ON;")]
    [DataRow("PRAGMA foreign_keys(0)")]
    [DataRow("PRAGMA query_only = 0")]
    [DataRow("PRAGMA cache_size(-2000)")]
    public void Connection_Setting_Pragmas_Answered_From_Text_Agree_With_Their_Bytecode(string sql)
    {
        using var setup = CreateTable();
        TursoRawConnection.ClassifyByText(sql).Should().BeFalse("it is answered without an EXPLAIN");

        var opcodes = new List<string>();
        using (var explain = setup.Prepare("EXPLAIN " + sql))
        {
            while (explain.Step())
            {
                opcodes.Add($"{explain.GetValue(1)}(p1={explain.GetValue(2)}, p2={explain.GetValue(3)})");
            }
        }

        Console.WriteLine($"{sql} -> {string.Join(", ", opcodes)}");
        opcodes.Should().NotContain(o => o.StartsWith("Transaction(", StringComparison.Ordinal));
        setup.ExplainWrites(sql).Should().BeFalse("its bytecode is readable and takes no write lock");
    }

    [TestMethod]
    public void Classifying_A_Setter_Leaves_The_Setting_As_It_Is()
    {
        // The engine applies a PRAGMA setter when it prepares it, so an EXPLAIN of one would apply it again. Here the
        // setter was prepared and the setting then moved on; classifying the setter, as its first step does before it
        // reaches the engine, must leave the setting where the connection put it last. (What the engine's own step
        // then does with a setter prepared before the change is the engine's business: it applies it again.) The
        // schema prefix keeps the setter off the text answer.
        using var setup = CreateTable();
        var turn = Database().WriteTurn;
        setup.Execute("PRAGMA foreign_keys=OFF");
        using var setter = setup.Prepare("PRAGMA main.foreign_keys = 1");
        setup.Execute("PRAGMA foreign_keys=OFF");
        setup.QueryScalar("PRAGMA foreign_keys").Should().Be(0L); // the read is explained once here, then cached
        var explains = turn.ExplainCount;

        setup.Writes(setter.Sql).Should().BeTrue("a PRAGMA assignment that may be a setter is a doubt");

        turn.ExplainCount.Should().Be(explains, "a PRAGMA that may be a setter is never explained");
        setup.QueryScalar("PRAGMA foreign_keys").Should().Be(0L);

        // A comment in front can't hide one either.
        using var hidden = setup.Prepare("/* on */ PRAGMA foreign_keys = 1");
        setup.Execute("PRAGMA foreign_keys=OFF");
        setup.Writes(hidden.Sql).Should().BeFalse("a confirmed setter with a plain value is a read");
        turn.ExplainCount.Should().Be(explains);
        setup.QueryScalar("PRAGMA foreign_keys").Should().Be(0L);
    }

    [TestMethod]
    public void A_Busy_Timeout_Lowered_By_Pragma_Stops_A_Writer_Waiting_For_Its_Turn()
    {
        using var setup = CreateTable();
        using var a = Connect();
        using var b = Connect(busyTimeoutMs: 5000);
        var turn = Database().WriteTurn;
        var joined = 0;
        turn.Queued = _ => Interlocked.Increment(ref joined);

        b.Execute("PRAGMA busy_timeout=0");
        a.Execute("BEGIN IMMEDIATE");
        var write = () => b.Execute("INSERT INTO t (v) VALUES ('b')");

        write.Should().Throw<TursoException>().Where(ex => ex.IsBusy);
        joined.Should().Be(0, "a busy timeout of 0 never waits, not even in line");
        a.Execute("COMMIT");
    }

    [TestMethod]
    [DataRow("PRAGMA busy_timeout=5000;")]
    [DataRow("PRAGMA busy_timeout = 5000 -- raise")]
    [DataRow("PRAGMA busy_timeout(5000) /* raise */;")]
    public void A_Busy_Timeout_Raised_By_Pragma_Lets_A_Writer_Wait_For_Its_Turn(string raise)
    {
        using var setup = CreateTable();
        using var a = Connect();
        using var b = Connect(busyTimeoutMs: -1);
        var turn = Database().WriteTurn;
        var queued = WatchQueue(turn);
        var errors = new ConcurrentQueue<Exception>();

        b.Execute(raise);
        a.Execute("BEGIN IMMEDIATE");
        a.Execute("INSERT INTO t (v) VALUES ('a')");
        var writerB = Writer(b, "b", errors);
        NextQueued(queued).Should().Be(1, "the raised timeout lets it wait in line");
        a.Execute("COMMIT");
        Join(writerB);

        errors.Should().BeEmpty();
        Values(setup).Should().Equal("a", "b");
    }

    [TestMethod]
    public void A_Store_Call_That_Only_Reads_Never_Joins_The_Line()
    {
        // How the app runs a store call: rent a pooled connection, tune it (both PRAGMAs, on every rent, reads
        // included), run the query, give it back. With another connection holding the turn in a transaction, none
        // of that may wait: its busy timeout never waits, so joining the line would fail it busy at once.
        var path = Path.Combine(_dir, "store-call.db");
        var writerCs = $"Data Source={path};Sync=true";
        var readerCs = $"Data Source={path};Sync=true;Busy Timeout=-1";
        using (var setup = new TursoConnection(writerCs))
        {
            setup.Open();
            setup.ExecuteNonQuery("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
            setup.ExecuteNonQuery("INSERT INTO t (v) VALUES ('x')");
        }

        // Warm: a cold open can't connect while a write transaction is open, which is the sync engine's own rule, not
        // the turn's. The opened-then-tuned connection stands in for a fresh open.
        TursoConnection.WarmPool(readerCs, 1).Should().Be(1);
        using var opened = new TursoConnection(readerCs);
        opened.Open();
        TursoConnection.WarmPool(readerCs, 1).Should().Be(1);

        using var writer = new TursoConnection(writerCs);
        writer.Open();
        var turn = writer.SyncDatabase!.WriteTurn;
        var joined = 0;
        turn.Queued = _ => Interlocked.Increment(ref joined);
        using var tx = writer.BeginTransaction();
        writer.ExecuteNonQuery("INSERT INTO t (v) VALUES ('held')");
        turn.Holder.Should().BeSameAs(writer.Raw);
        var explainsBefore = turn.ExplainCount;

        static long StoreCall(TursoConnection connection)
        {
            connection.ExecuteNonQuery("PRAGMA busy_timeout=5000;");
            connection.ExecuteNonQuery("PRAGMA foreign_keys=ON;");
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM t";
            return (long)command.ExecuteScalar()!;
        }

        StoreCall(opened).Should().Be(1);
        opened.Raw.HoldsWriteTurn.Should().BeFalse();

        for (var i = 0; i < 3; i++)
        {
            using var rented = new TursoConnection(readerCs);
            rented.Open();
            StoreCall(rented).Should().Be(1);
            rented.Raw.HoldsWriteTurn.Should().BeFalse();
        }

        joined.Should().Be(0);
        turn.WaitingCount.Should().Be(0);
        turn.Holder.Should().BeSameAs(writer.Raw);

        // The SELECT is explained once, then answered from the cache; the PRAGMAs never are.
        (turn.ExplainCount - explainsBefore).Should().BeLessThanOrEqualTo(1);
        tx.Commit();
    }

    [TestMethod]
    public void A_Statement_Is_Explained_Once_And_Then_Answered_From_The_Cache()
    {
        using var setup = CreateTable();
        var turn = Database().WriteTurn;
        const string insert = "INSERT INTO t (v) VALUES (?)";
        const string select = "SELECT v FROM t WHERE id = ?";

        var before = turn.ExplainCount;
        setup.Writes(insert).Should().BeTrue();
        setup.Writes(select).Should().BeFalse();
        turn.ExplainCount.Should().Be(before + 2);

        // Seen before, on any connection to the database: no second EXPLAIN.
        using var other = Connect();
        other.Writes(insert).Should().BeTrue();
        other.Writes(select).Should().BeFalse();
        turn.ExplainCount.Should().Be(before + 2);

        // Answered from the text: never explained.
        other.Writes("BEGIN IMMEDIATE").Should().BeTrue();
        other.Writes("COMMIT").Should().BeFalse();
        turn.ExplainCount.Should().Be(before + 2);

        // A statement that fails to explain is a write, and is not remembered, so a later schema that makes it
        // valid gets it explained afresh.
        other.Writes("INSERT INTO later VALUES (1)").Should().BeTrue();
        turn.ExplainCount.Should().Be(before + 3);
        setup.Execute("CREATE TABLE later (x)");
        before = turn.ExplainCount;
        other.Writes("INSERT INTO later VALUES (1)").Should().BeTrue();
        turn.ExplainCount.Should().Be(before + 1);

        // What it costs, reported rather than asserted: a first-seen statement pays an EXPLAIN, a seen one a lookup.
        const int rounds = 2000;
        var firstSeen = Stopwatch.StartNew();
        for (var i = 0; i < rounds; i++)
        {
            other.Writes($"UPDATE t SET v = 'x' WHERE id = {i}");
        }

        firstSeen.Stop();
        var cached = Stopwatch.StartNew();
        for (var i = 0; i < rounds; i++)
        {
            other.Writes(insert);
        }

        cached.Stop();
        var prepare = Stopwatch.StartNew();
        for (var i = 0; i < rounds; i++)
        {
            using var statement = other.Prepare($"UPDATE t SET v = 'x' WHERE id = {i}");
        }

        prepare.Stop();
        Console.WriteLine(
            $"per statement: first-seen classification {firstSeen.Elapsed.TotalMicroseconds / rounds:F1} us, " +
            $"cached {cached.Elapsed.TotalMicroseconds / rounds:F2} us, the statement's own prepare " +
            $"{prepare.Elapsed.TotalMicroseconds / rounds:F1} us");
    }
}

/// <summary>How local databases are told apart for their write turns. Needs no native library.</summary>
[TestClass]
public class TursoWriteTurnPathTests
{
    [TestMethod]
    public void Spellings_Of_One_Local_Path_Share_A_Turn_Where_The_File_System_Ignores_Case()
    {
        var dir = Path.Combine(Path.GetTempPath(), "tursosync-turn-path-" + Guid.NewGuid().ToString("n"));
        var lower = TursoWriteTurn.ForLocalPath(Path.Combine(dir, "store.db"));
        var upper = TursoWriteTurn.ForLocalPath(Path.Combine(dir, "STORE.db"));
        var dotted = TursoWriteTurn.ForLocalPath(Path.Combine(dir, ".", "store.db"));

        dotted.Should().BeSameAs(lower);
        if (OperatingSystem.IsWindows() || OperatingSystem.IsMacOS())
        {
            upper.Should().BeSameAs(lower);
        }
        else
        {
            upper.Should().NotBeSameAs(lower);
        }

        TursoWriteTurn.ForLocalPath(":memory:").Should().BeNull();
        TursoWriteTurn.ForLocalPath("file:store.db?mode=memory").Should().BeNull();
    }
}
