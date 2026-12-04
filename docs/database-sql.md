# Using `database/sql` with skaidb

The driver registers as `"skaidb"`. Everything below is the standard
library API; this chapter is about what each call does against skaidb.

## `*sql.DB`

The pool. Create one per process (or per cluster) and share it. Its options
behave as usual:

```go
db.SetMaxOpenConns(32)              // upper bound on sockets to the cluster
db.SetMaxIdleConns(8)
db.SetConnMaxLifetime(30 * time.Minute) // recycle: rebalances across seeds over time
```

Recycling connections periodically (`SetConnMaxLifetime`) is worth doing on
a cluster: every new dial goes through the load-balancing policy (by default
the members in random order), so the pool drifts back to an even spread
after a node was down. `database/sql` hands out the most recently returned
idle connection first; `SetConnMaxIdleTime` closes the ones a quiet pool
does not need.

To choose the policy, enable member discovery or tune health ejection, set
the DSN options ([dsn.md](dsn.md#load-balancing)) or build the pool from a
connector, which also reports the members:

```go
c, err := skaidb.NewConnector(dsn, skaidb.LoadBalancing(skaidb.RoundRobin), skaidb.Discover(true))
if err != nil {
	return err
}
db := sql.OpenDB(c) // db.Close() closes c
for _, m := range c.Members() {
	log.Printf("%s %s %v open=%d", m.Endpoint, m.State, m.Latency, m.Open)
}
```

## `ExecContext`

For statements that do not return rows: DDL, `INSERT`, `UPDATE`, `DELETE`,
`USE`, `CREATE STREAM`…

```go
res, err := db.ExecContext(ctx, "UPDATE users SET age = ? WHERE id = ?", 37, 1)
n, _ := res.RowsAffected() // rows the server reports as affected
```

`RowsAffected` is the server's count for mutations and `0` for DDL.
`LastInsertId` always errors: skaidb does not carry a generated id on the
wire. Use `RETURNING` with `QueryRow` instead.

A row-producing statement passed to `Exec` succeeds and reports `0`
affected; the rows are discarded.

## `QueryContext` and `QueryRowContext`

```go
var name string
err := db.QueryRowContext(ctx, "SELECT name FROM users WHERE id = ?", 1).Scan(&name)
if errors.Is(err, sql.ErrNoRows) { /* no such user */ }
```

`QueryRow` is the idiomatic single-row read and the way to get a
`RETURNING` value back from a write.

`Query` returns `*sql.Rows`. Two things the driver relies on you doing:

1. `defer rows.Close()` — always, and non-negotiably on the
   [streaming](streaming.md) path.
2. check `rows.Err()` after the loop: a server error that ends a stream
   part-way arrives there, not from `Query`.

A non-row statement passed to `Query` returns an empty result set, which is
how `CALL` of a procedure with no `EMIT` behaves.

### Multiple result sets

A procedure that `EMIT`s several sets is read with `NextResultSet`:

```go
rows, err := db.QueryContext(ctx, "CALL monthly_report(?)", 9)
defer rows.Close()
for {
	cols, _ := rows.Columns()
	for rows.Next() { … }
	if err := rows.Err(); err != nil { return err }
	if !rows.NextResultSet() { break }
}
```

## `PrepareContext` and `*sql.Stmt`

A `*sql.Stmt` is prepared on the server, on whichever pooled connection runs
it, and executed with typed parameters — the same path `db.Exec` with
arguments takes. See [prepared-statements.md](prepared-statements.md).

## `Conn`

`db.Conn(ctx)` pins one physical connection. Use it when a sequence must
stay on one socket: a transaction, a batch on one prepared statement, or a
`USE` followed by statements that depend on it (prefer the DSN path for the
session database — it is applied to every pooled connection, while a `USE`
lasts for the `*sql.Conn` it was sent on and, sent through the `*sql.DB`,
for that one statement; see [dsn.md](dsn.md#session-database)).

The same goes for the session's settings, `SET CONSISTENCY ONE | QUORUM |
ALL`, `SET SCAN BUDGET ROWS <n> [BYTES <n>]` and `SET SEARCH WAIT ON`
(`skaidb.SetSearchWait(ctx, conn, true)` sends it; `SET SEARCH WAIT OFF`
or `DEFAULT` turns it off): sent on a `*sql.Conn` they hold for as long as
you keep it — a connection lost meanwhile fails its statements, none runs
elsewhere without them. When the connection goes back to the pool the
driver clears what its borrower left set (`SET SCAN BUDGET DEFAULT`,
`SET SEARCH WAIT DEFAULT`, `SET CONSISTENCY DEFAULT`, in that order)
before the next borrower's first statement, and closes a connection it cannot clear — a
server before 0.349 refuses `SET CONSISTENCY DEFAULT`. Sent through the
`*sql.DB`, a setting is over when the statement returns: the next statement
runs without it, on whichever connection it gets. The driver notes a
setting the server accepted by the statement's first words, written as the
server takes them (any case, any whitespace, `--` comments).

A search that must see the writes before it is another reason to pin a
connection: with the search wait on, a write on that `*sql.Conn` answers
once its rows are searchable, so the `MATCH()`/`SEARCH()` behind it finds
them. See [`SetSearchWait`](../README.md#setsearchwait).

It is also how to **read your own writes** at a weak consistency: the member
that coordinated a write reads it back at any level, `ONE` included, and a
`*sql.Conn` stays on one member. Run the write and the reads that must see
it on the same `*sql.Conn`; through the `*sql.DB` the next statement may
land on another member that has not applied the write yet. A pinned
connection whose member is ejected meanwhile keeps working until you close
it; the pool then discards it.

`conn.Raw(func(driverConn any) error { … })` exposes the driver's
connection, which implements `skaidb.BatchExecer`: one statement over many
parameter rows in one round trip. `skaidb.ExecBatchConn(ctx, conn, query,
rows)` wraps it; see [batch.md](batch.md).

Two goroutines must not share a `*sql.Conn` concurrently while one is
iterating a streamed result; the second statement fails with a "busy
streaming" error rather than corrupting the socket.

## `Begin` / `BeginTx`

Return `skaidb: transactions are not supported`: `*sql.Tx` is not wired to
skaidb's transactions. A transaction is `BEGIN` … `COMMIT` sent as
statements on one connection, which `skaidb.Transaction(ctx, db, fn)` does
on a pooled connection it holds for the duration — running `fn` again when
the `COMMIT` is refused with a conflict — and `skaidb.TransactionConn` does
on a `*sql.Conn` you hold. See
[Transactions](../README.md#transactions) in the README. Outside a
transaction every statement commits on its own.

A transaction is its connection's, so `BEGIN` is for a `*sql.Conn` (or the
helpers), not for `db.Exec`: through the `*sql.DB` each statement is a
borrow of its own. The driver notes a transaction a statement opened — its
first word is `BEGIN` — until a `COMMIT [TRANSACTION]` or
`ROLLBACK [TRANSACTION]` is answered, and a connection that goes back to
the pool with one still open is closed instead of pooled: the server drops
the transaction with it, and the next borrower gets a connection with
nothing open.

## `Ping`

Checks out a connection, dialling one if the pool is empty. There is no
lighter server round-trip; the dial itself (TCP, TLS, SCRAM, `USE`) is the
meaningful health check. An idle connection the server has closed
meanwhile is not checked out: the driver looks at its socket, drops it, and
the pool dials.

## Consistency per statement

`database/sql` has no slot for it, so the driver reads it from the context:

```go
rows, err := db.QueryContext(skaidb.WithConsistency(ctx, "one"), "SELECT …")
```

The DSN sets the default for the whole pool. See [dsn.md](dsn.md#consistency).
