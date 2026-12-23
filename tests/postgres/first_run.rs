//! The first run of a statement on a connection prepares and executes it in one round trip. These
//! are the cases where that differs from preparing it first.

use futures_util::TryStreamExt;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPoolOptions, Postgres};
use sqlx::{ConnectOptions, Connection, Executor, Row};
use sqlx_test::new;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// An enum from `setup.sql`, which a new connection has to ask the server about.
#[derive(Debug, PartialEq, sqlx::Type)]
#[sqlx(type_name = "status", rename_all = "lowercase")]
enum Status {
    New,
    Open,
    Closed,
}

/// How many statements the server holds for this connection. Asked without preparing another one.
async fn prepared_on_server(conn: &mut PgConnection) -> anyhow::Result<usize> {
    let rows = conn
        .fetch_all("SELECT name FROM pg_prepared_statements")
        .await?;
    Ok(rows.len())
}

fn options() -> anyhow::Result<PgConnectOptions> {
    Ok(dotenvy::var("DATABASE_URL")?.parse()?)
}

/// Options for one connection through a proxy that counts how often the client speaks after the
/// server did.
async fn counting_trips(
    options: PgConnectOptions,
) -> anyhow::Result<(PgConnectOptions, Arc<AtomicUsize>)> {
    let server = (options.get_host().to_owned(), options.get_port());
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let trips = Arc::new(AtomicUsize::new(0));

    let counted = Arc::clone(&trips);
    tokio::spawn(async move {
        let (mut client, _) = listener.accept().await?;
        let mut server = TcpStream::connect(server).await?;
        let (mut from_client, mut from_server) = ([0; 8192], [0; 8192]);
        let mut server_spoke_last = true;
        loop {
            tokio::select! {
                read = client.read(&mut from_client) => {
                    let read = read?;
                    if read == 0 {
                        return anyhow::Ok(());
                    }
                    if std::mem::replace(&mut server_spoke_last, false) {
                        counted.fetch_add(1, Ordering::SeqCst);
                    }
                    server.write_all(&from_client[..read]).await?;
                }
                read = server.read(&mut from_server) => {
                    let read = read?;
                    if read == 0 {
                        return anyhow::Ok(());
                    }
                    server_spoke_last = true;
                    client.write_all(&from_server[..read]).await?;
                }
            }
        }
    });

    let options = options
        .host("127.0.0.1")
        .port(port)
        .ssl_mode(sqlx::postgres::PgSslMode::Disable);
    Ok((options, trips))
}

/// Connects through a proxy that counts how often the client speaks after the server did.
async fn connect_counting_trips(
    options: PgConnectOptions,
) -> anyhow::Result<(PgConnection, Arc<AtomicUsize>)> {
    let (options, trips) = counting_trips(options).await?;
    let conn = options.connect().await?;
    trips.store(0, Ordering::SeqCst);
    Ok((conn, trips))
}

#[tokio::test]
async fn it_takes_one_round_trip() -> anyhow::Result<()> {
    let (mut conn, trips) = connect_counting_trips(options()?).await?;

    for run in 1..=3 {
        let sum: i32 = sqlx::query_scalar("SELECT $1 + $2")
            .bind(run)
            .bind(2_i32)
            .fetch_one(&mut conn)
            .await?;
        assert_eq!(sum, run as i32 + 2);
        assert_eq!(trips.load(Ordering::SeqCst), run as usize);
    }

    assert_eq!(conn.cached_statements_size(), 1);
    Ok(())
}

#[sqlx_macros::test]
async fn it_describes_new_types_after_reading_the_rows() -> anyhow::Result<()> {
    let mut conn = new::<Postgres>().await?;
    let sql = "SELECT s FROM unnest(enum_range(NULL::status)) s, generate_series(1, $1) ORDER BY s";

    // The second run uses what the first one learned and cached.
    for _ in 0..2 {
        let rows: Vec<Status> = sqlx::query_scalar(sql)
            .bind(200_i32)
            .fetch_all(&mut conn)
            .await?;
        assert_eq!(rows.len(), 600);
        assert_eq!(
            [&rows[0], &rows[200], &rows[599]],
            [&Status::New, &Status::Open, &Status::Closed]
        );
    }

    assert_eq!(prepared_on_server(&mut conn).await?, 1);
    assert_eq!(conn.cached_statements_size(), 1);
    Ok(())
}

#[sqlx_macros::test]
async fn it_describes_new_types_without_rows_and_in_a_transaction() -> anyhow::Result<()> {
    let mut conn = new::<Postgres>().await?;
    let mut tx = conn.begin().await?;

    let none: Option<Status> =
        sqlx::query_scalar("SELECT s FROM unnest(enum_range(NULL::status)) s WHERE $1")
            .bind(false)
            .fetch_optional(&mut *tx)
            .await?;
    assert_eq!(none, None);

    let one: Status = sqlx::query_scalar("SELECT 'open'::status")
        .fetch_one(&mut *tx)
        .await?;
    assert_eq!(one, Status::Open);

    tx.commit().await?;
    conn.ping().await?;
    Ok(())
}

#[sqlx_macros::test]
async fn it_can_stop_reading_early() -> anyhow::Result<()> {
    let mut conn = new::<Postgres>().await?;

    for column in ["n", "'open'::status"] {
        let sql = format!("SELECT {column} FROM generate_series(1, $1) n");
        let mut rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(1000_i32)
            .fetch(&mut conn);
        assert!(rows.try_next().await?.is_some());
        drop(rows);

        let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut conn).await?;
        assert_eq!(one, 1);
    }

    assert_eq!(
        prepared_on_server(&mut conn).await?,
        conn.cached_statements_size()
    );
    Ok(())
}

#[sqlx_macros::test]
async fn it_leaves_no_statement_behind_on_errors() -> anyhow::Result<()> {
    let mut conn = new::<Postgres>().await?;

    let failing = [
        // Does not parse, so there is no statement.
        "SELECT $1::int4 +",
        // Fails before the first row, and after some.
        "SELECT 1 / ($1::int4 - 3)",
        "SELECT 1 / (n - 3) FROM generate_series(1, $1::int4) n",
        // The same with a type to ask about.
        "SELECT 'open'::status, 1 / ($1::int4 - 3)",
        "SELECT 'open'::status, 1 / (n - 3) FROM generate_series(1, $1::int4) n",
    ];
    for sql in failing {
        for _ in 0..2 {
            let result = sqlx::query(sql).bind(3_i32).fetch_all(&mut conn).await;
            let Err(sqlx::Error::Database(error)) = result else {
                panic!("{sql}: {result:?}");
            };
            // The error that says what is wrong, not that the statement it was run with is missing.
            let expected = if sql.ends_with('+') { "42601" } else { "22012" };
            assert_eq!(error.code().as_deref(), Some(expected), "{sql}");

            let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&mut conn).await?;
            assert_eq!(one, 1, "{sql}");
            assert_eq!(
                prepared_on_server(&mut conn).await?,
                conn.cached_statements_size(),
                "{sql}"
            );
        }
    }

    Ok(())
}

#[sqlx_macros::test]
async fn it_closes_the_statement_it_replaces() -> anyhow::Result<()> {
    let mut conn = options()?.statement_cache_capacity(2).connect().await?;

    for column in ["1", "2", "'open'::status", "3", "'new'::status", "4"] {
        let sql = format!("SELECT {column}, $1::int4");
        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(7_i32)
            .fetch_one(&mut conn)
            .await?;
        assert_eq!(row.try_get::<i32, _>(1)?, 7);
        assert!(conn.cached_statements_size() <= 2);
        assert_eq!(
            prepared_on_server(&mut conn).await?,
            conn.cached_statements_size()
        );
    }

    Ok(())
}

#[sqlx_macros::test]
async fn a_pool_hands_out_the_connection_used_last() -> anyhow::Result<()> {
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .connect_with(options()?)
        .await?;
    let pid = "SELECT pg_backend_pid()";

    let mut first = pool.acquire().await?;
    let mut second = pool.acquire().await?;
    let second_pid: i32 = sqlx::query_scalar(pid).fetch_one(&mut *second).await?;
    let first_pid: i32 = sqlx::query_scalar(pid).fetch_one(&mut *first).await?;
    assert_ne!(first_pid, second_pid);

    first.return_to_pool().await;
    second.return_to_pool().await;
    for _ in 0..5 {
        let mut conn = pool.acquire().await?;
        let used: i32 = sqlx::query_scalar(pid).fetch_one(&mut *conn).await?;
        assert_eq!(used, second_pid);
        conn.return_to_pool().await;
    }

    Ok(())
}

#[sqlx_macros::test]
async fn a_pool_closes_only_the_connections_that_sat_idle() -> anyhow::Result<()> {
    let pool = PgPoolOptions::new()
        .max_connections(3)
        .idle_timeout(Duration::from_millis(500))
        .connect_with(options()?)
        .await?;

    let conns = [
        pool.acquire().await?,
        pool.acquire().await?,
        pool.acquire().await?,
    ];
    for mut conn in conns {
        conn.return_to_pool().await;
    }
    assert_eq!(pool.size(), 3);

    // One connection stays in use, more often than the timeout.
    for _ in 0..20 {
        let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&pool).await?;
        assert_eq!(one, 1);
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    assert_eq!(pool.size(), 1);
    Ok(())
}

#[sqlx_macros::test]
async fn a_pool_takes_a_connection_back_without_a_round_trip() -> anyhow::Result<()> {
    let (options, trips) = counting_trips(options()?).await?;
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .test_before_acquire(false)
        .connect_with(options)
        .await?;
    trips.store(0, Ordering::SeqCst);

    for run in 1..=3 {
        let one: Vec<i32> = sqlx::query_scalar("SELECT 1").fetch_all(&pool).await?;
        assert_eq!(one, [1]);
        // Back at once, not when a task got to it.
        assert_eq!(pool.num_idle(), 1);
        assert_eq!(trips.load(Ordering::SeqCst), run);
    }
    Ok(())
}

#[sqlx_macros::test]
async fn a_pool_finishes_what_was_dropped_before_it_lends_a_connection() -> anyhow::Result<()> {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options()?)
        .await?;

    // Rows left unread.
    {
        let mut rows = sqlx::query("SELECT generate_series(1, 5000)").fetch(&pool);
        let first: i32 = rows.try_next().await?.expect("5000 rows").get(0);
        assert_eq!(first, 1);
    }
    let two: i32 = sqlx::query_scalar("SELECT 2").fetch_one(&pool).await?;
    assert_eq!(two, 2);

    // A query given up on before it answered.
    let slow = sqlx::query("SELECT pg_sleep(0.3)").execute(&pool);
    assert!(tokio::time::timeout(Duration::from_millis(50), slow)
        .await
        .is_err());
    let three: i32 = sqlx::query_scalar("SELECT 3").fetch_one(&pool).await?;
    assert_eq!(three, 3);

    // A transaction dropped without a commit, and one that failed.
    for statement in ["SELECT 1", "SELECT 1 / 0"] {
        {
            let mut tx = pool.begin().await?;
            sqlx::query("SET LOCAL application_name = 'dropped'")
                .execute(&mut *tx)
                .await?;
            let _ = sqlx::query(statement).execute(&mut *tx).await;
        }
        let name: String = sqlx::query_scalar("SELECT current_setting('application_name')")
            .fetch_one(&pool)
            .await?;
        assert_ne!(name, "dropped");
    }
    Ok(())
}

#[sqlx_macros::test]
async fn a_pool_drops_a_connection_the_server_ended() -> anyhow::Result<()> {
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options()?)
        .await?;

    let ended = sqlx::query("SELECT pg_terminate_backend(pg_backend_pid())")
        .execute(&pool)
        .await;
    assert!(ended.is_err());
    let one: i32 = sqlx::query_scalar("SELECT 1").fetch_one(&pool).await?;
    assert_eq!(one, 1);
    Ok(())
}
