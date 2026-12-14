using System.Collections.Concurrent;

namespace Turso.Sync;

/// <summary>
/// The write turn of one database within this process: the connections that want to write take it one at a time,
/// first come, first served.
///
/// <para>Without it, writers race for the engine's write lock. A statement that finds the lock held is retried by the
/// engine's busy handler after 1 to 50 ms and then every 100 ms, with no queue, while the writer that just committed
/// can take the lock again within microseconds. One connection writing back to back could then starve another for
/// the whole busy timeout, though the lock was free dozens of times meanwhile: on 2026-11-27 a migration's
/// back-to-back transactions failed 22 single-statement updates of other pooled connections that way in four
/// minutes. Here a writer that arrives while another of this process holds the turn waits in line, and when the
/// holder finishes the turn passes to the longest waiting, ahead of anyone who came later, the old holder included.
/// The engine's busy handler stays as the fallback for holders this cannot see: another process, or a database
/// object of its own.</para>
///
/// <para>A connection takes the turn before it steps a statement that will take the write lock, and keeps it until
/// that statement is done and the connection is back in autocommit (<see cref="TursoRawConnection"/> keeps the
/// count). Reads never take it and never wait for it. Taking it is admission, not a retry: nothing has run yet, so
/// nothing is repeated, and it cannot spin on a stale snapshot (the note in <see cref="TursoRawConnection"/>). A
/// waiter gives up after the connection's busy timeout and fails as a busy statement does, with
/// <see cref="TursoException.IsBusy"/>.</para>
///
/// <para>Nobody waits for the turn while holding <see cref="TursoSyncDatabase.ApplyGate"/>: the turn is taken before a
/// step takes the gate, and the gate is held only for one native call. A holder that then waits on the gate for a
/// checkpoint or pull apply cannot deadlock with a waiter here, since neither the apply nor the checkpoint needs
/// the turn.</para>
/// </summary>
internal sealed class TursoWriteTurn
{
    /// <summary>Local turns by full path. Case-insensitive on Windows and macOS, whose file systems are by default, so
    /// two spellings of one file share a turn; on a case-sensitive volume there, two files differing only in case then
    /// share one too, which only makes their writers take turns. Ordinal elsewhere.</summary>
    private static readonly ConcurrentDictionary<string, TursoWriteTurn> LocalTurns = new(
        OperatingSystem.IsWindows() || OperatingSystem.IsMacOS() ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal);

    private readonly object _lock = new();
    private readonly LinkedList<Waiter> _queue = new();
    private object? _holder;

    /// <summary>The turn for a local (non-sync) database at <paramref name="path"/>, shared by every connection of
    /// this process that opens the same file, or null for one that has no file of its own to share (in memory), or one
    /// opened by a <c>file:</c> URI, whose file this doesn't resolve: its writers meet only the engine's busy handler.
    /// Each local connection has a native database object of its own, so the turn can't live on one.</summary>
    internal static TursoWriteTurn? ForLocalPath(string? path)
    {
        if (string.IsNullOrEmpty(path)
            || path.Equals(":memory:", StringComparison.OrdinalIgnoreCase)
            || path.StartsWith("file:", StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        string key;
        try
        {
            key = Path.GetFullPath(path);
        }
        catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
        {
            return null;
        }

        return LocalTurns.GetOrAdd(key, static _ => new TursoWriteTurn());
    }

    /// <summary>How many connections are waiting for the turn.</summary>
    internal int WaitingCount
    {
        get
        {
            lock (_lock)
            {
                return _queue.Count;
            }
        }
    }

    /// <summary>The connection holding the turn, or null.</summary>
    internal object? Holder
    {
        get
        {
            lock (_lock)
            {
                return _holder;
            }
        }
    }

    /// <summary>Runs on the waiting thread once a connection has joined the line, with how many are now waiting. A
    /// test seam: it is how a test knows a writer is queued without sleeping.</summary>
    internal Action<int>? Queued { get; set; }

    /// <summary>The clock a waiter's busy timeout is measured on, in milliseconds. Tests replace it to run a wait out
    /// without waiting.</summary>
    internal Func<long> Clock { get; set; } = static () => Environment.TickCount64;

    /// <summary>
    /// Take the turn for <paramref name="owner"/>, waiting behind everyone already in line for up to
    /// <paramref name="timeoutMs"/> (0 or less never waits). Returns at once when <paramref name="owner"/> already
    /// holds it. Throws a busy <see cref="TursoException"/> when the wait runs out.
    /// </summary>
    internal void Enter(object owner, int timeoutMs)
    {
        Waiter waiter;
        int waiting;
        long start;
        lock (_lock)
        {
            if (ReferenceEquals(_holder, owner))
            {
                return;
            }

            // Free and nobody waiting: take it. Free with a line can't happen (a release hands the turn straight to
            // the first waiter), but a newcomer must never pass a waiter, so this checks the line too.
            if (_holder is null && _queue.Count == 0)
            {
                _holder = owner;
                return;
            }

            if (timeoutMs <= 0)
            {
                throw Busy(0);
            }

            start = Clock();
            waiter = new Waiter(owner);
            waiter.Node = _queue.AddLast(waiter);
            waiting = _queue.Count;
        }

        Queued?.Invoke(waiting);

        var deadline = start + timeoutMs;
        lock (_lock)
        {
            try
            {
                while (!waiter.Granted)
                {
                    var remaining = deadline - Clock();
                    if (remaining <= 0)
                    {
                        throw Busy(Clock() - start);
                    }

                    Monitor.Wait(_lock, (int)Math.Min(remaining, int.MaxValue));
                }
            }
            catch
            {
                // Whatever ends the wait (running out of time, an interrupted thread), the caller won't hold the turn,
                // so it must not stay in line to be handed it, nor keep it if it was handed it just now.
                if (waiter.Granted)
                {
                    Exit(owner);
                }
                else
                {
                    _queue.Remove(waiter.Node!);
                }

                throw;
            }
        }
    }

    /// <summary>Give up the turn <paramref name="owner"/> holds, handing it to the first waiter. Nothing when it
    /// doesn't hold it.</summary>
    internal void Exit(object owner)
    {
        lock (_lock)
        {
            if (!ReferenceEquals(_holder, owner))
            {
                return;
            }

            if (_queue.First is not { } first)
            {
                _holder = null;
                return;
            }

            // Handed over here, not left for the waiter to take when it wakes: the old holder may write again before
            // then, and it must queue behind the waiter rather than take the turn back.
            _queue.RemoveFirst();
            first.Value.Granted = true;
            _holder = first.Value.Owner;
            Monitor.PulseAll(_lock);
        }
    }

    /// <summary>Most statements' classifications remembered per database before the cache starts over. Far more than
    /// an application's distinct statements, unless it builds SQL text with values in it.</summary>
    private const int MaxClassifications = 2048;

    private readonly ConcurrentDictionary<string, bool> _classifications = new(StringComparer.Ordinal);
    private int _explains;

    /// <summary>How many statements have been classified through EXPLAIN, rather than from the cache or their text. A
    /// test seam for the cache.</summary>
    internal int ExplainCount => Volatile.Read(ref _explains);

    internal void CountExplain() => Interlocked.Increment(ref _explains);

    /// <summary>Whether <paramref name="sql"/> was found to take the write lock, if it has been classified before.</summary>
    internal bool TryGetClassification(string sql, out bool writes) => _classifications.TryGetValue(sql, out writes);

    /// <summary>Remember how <paramref name="sql"/> was classified.</summary>
    internal void RememberClassification(string sql, bool writes)
    {
        if (_classifications.Count >= MaxClassifications)
        {
            _classifications.Clear();
        }

        _classifications[sql] = writes;
    }

    private static TursoException Busy(long waitedMs) => new(
        $"statement_step: database is locked (waited {waitedMs} ms for another connection of this process to finish writing)",
        TursoStatus.Busy);

    private sealed class Waiter(object owner)
    {
        public object Owner { get; } = owner;

        public LinkedListNode<Waiter>? Node { get; set; }

        public bool Granted { get; set; }
    }
}
