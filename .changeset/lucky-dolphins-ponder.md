---
type: fix
"TursoSync"
---

Writers in one process now take turns on a database, first come, first served, instead of racing for the write lock. Before, a connection writing back to back (a migration's transactions, say) could take the lock again before another connection's busy retry came round, and that other write failed with "database is locked" after its busy timeout even though the lock had been free many times. Now a write waits its turn behind the process's other writers and goes ahead of anything that asked after it, including the previous writer's next write. The wait is bounded by the connection's busy timeout and fails with IsBusy as before, so a write may now wait up to the busy timeout for its turn where it used to retry for the same time. Reads never wait for a turn. Writers in other processes still meet the engine's busy handler as before. Nothing to change in your code.