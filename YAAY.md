# Our changes to SQLx

This is a fork of [transact-rs/sqlx](https://github.com/transact-rs/sqlx). `upstream` is their `main` as we last took it, and `main` is
that plus our changes. To update: fast-forward `upstream` to theirs, then merge it into `main`.

Used by `yaaytravel/yaay-app`, which pins a commit.

- **The first run of a statement takes one round trip instead of two** (`sqlx-postgres/src/connection/executor.rs`). SQLx prepares a
  statement, waits, and then runs it. Here the first run on a connection sends both together, each with its own `Sync`: with one for
  both, PlanetScale's PgBouncer often stopped for 40 ms in the middle of an answer over 12 KB. It prepares first, as before, when
  an argument needs something from the server (a type of its own that this connection has not seen, for example). When it turns out
  that a result column has such a type, its rows are read into memory before the type is asked for, once per connection and statement.
- **A pool hands out the connection that was used last** (`sqlx-core/src/pool/inner.rs`), not the one that has waited longest. It has
  most likely prepared the statement already. Connections that are not needed stay idle, so `idle_timeout` closes them.
- **A connection goes back to its pool at once** (`sqlx-core/src/pool/connection.rs`) when it has nothing left to read or undo. SQLx
  asks the server first, after every query, and until it answers no one else can have the connection. When something is left over,
  such as a dropped transaction, the pool still waits for that. `after_release` keeps its meaning.
- **Answers are acknowledged as they are read** (`sqlx-core/src/rt/rt_tokio/socket.rs`), not up to 40 ms later (`TCP_QUICKACK`, Linux).
  PlanetScale's PgBouncer often holds the rest of a larger answer back until then when the first half of a statement's first run
  has been answered. Together with the two `Sync`s above it stopped in 3 of 400 runs, about as rarely as with two round trips.
- **TLS sessions are resumed** (`sqlx-core/src/net/tls/tls_rustls.rs`). Upstream switched that off with #4553. Connections made with
  clones of the same options share their sessions, so all but the first handshake cost about a quarter of the CPU time.
  yaay-app tests it in `lib/rs/database/tests/shared_tls.rs`.
- **No tracing span per query**: upstream's #4270 is reverted. It copies parts of every statement, and Sentry would get a span with
  the full SQL for each one.
- **A result is read in the caller's tracing span** (`sqlx-core/src/ext/async_stream.rs`). SQLx wraps every stream in the span that was
  current when it was made and enters it again for each row, twice per query. Every span entered costs Sentry a copy of its
  scope. We read a result where we asked for it, so both are the same span.

Tests: `tests/postgres/first_run.rs`. They need a database with `tests/postgres/setup.sql`:

```bash
DATABASE_URL=postgres://... cargo test --no-default-features \
  --features any,macros,migrate,postgres,runtime-tokio,tls-rustls-ring,derive,_unstable-all-types
```
