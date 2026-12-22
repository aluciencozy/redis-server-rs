use super::*;
use crate::ReplicationState;

fn test_server_state() -> ServerState {
    ServerState {
        db: Mutex::new(Database::new()),
        config: Config::new().unwrap(),
        replication_notify: tokio::sync::Notify::new(),
        replication: Mutex::new(ReplicationState {
            replication_id: "test-replication-id".to_owned(),
            offset: 0,
            replicas: Vec::new(),
        }),
    }
}

fn bulk(bytes: &[u8]) -> RespValue {
    RespValue::BulkString(bytes.to_vec())
}

async fn run(state: &ServerState, parts: &[&[u8]]) -> Result<RespValue, CommandError> {
    run_with_client(state, &mut ClientState::new(), parts).await
}

async fn run_with_client(
    state: &ServerState,
    client: &mut ClientState,
    parts: &[&[u8]],
) -> Result<RespValue, CommandError> {
    let value = RespValue::Array(parts.iter().map(|part| bulk(part)).collect());
    let raw = Bytes::from(value.encode());
    let frame = Frame { value, raw };
    match command_reply(frame, state, client).await? {
        CommandResponse::Reply(reply) | CommandResponse::ReplicationAck(reply) => Ok(reply),
        CommandResponse::FullResync(_) => panic!("expected a regular command reply"),
    }
}

fn aof_state(test: &str) -> ServerState {
    let mut state = test_server_state();
    state.config.appendonly = true;
    state.config.dir =
        std::env::temp_dir().join(format!("redis-server-rs-{test}-{}", std::process::id()));
    std::fs::create_dir(&state.config.dir).unwrap();
    state
}

fn attach_read_only_aof(state: &ServerState) {
    // A read-only file reliably fails write_all, even when running as root.
    let readonly = std::fs::File::open("Cargo.toml").unwrap();
    state.db.lock().unwrap().attach_aof(readonly);
}

#[tokio::test]
async fn aof_failure_blocks_later_writes_but_allows_reads() {
    let state = test_server_state();
    attach_read_only_aof(&state);

    let waiting = run(&state, &[b"BLPOP", b"jobs", b"0"]);
    tokio::pin!(waiting);
    assert_waiting(waiting.as_mut()).await;

    let error = Err(CommandError::AofWriteFailed);
    assert_eq!(run(&state, &[b"RPUSH", b"jobs", b"work"]).await, error);
    assert_eq!(
        timeout(Duration::from_secs(1), waiting).await.unwrap(),
        error
    );
    assert_eq!(run(&state, &[b"BLPOP", b"jobs", b"1"]).await, error);
    assert_eq!(run(&state, &[b"LPOP", b"jobs"]).await, error);
    assert_eq!(
        run(&state, &[b"LLEN", b"jobs"]).await,
        Ok(RespValue::Integer(1))
    );
    assert_eq!(state.replication.lock().unwrap().offset, 0);
}

#[tokio::test]
async fn aof_failure_during_exec_blocks_remaining_mutations() {
    let state = test_server_state();
    run(&state, &[b"RPUSH", b"jobs", b"work"]).await.unwrap();
    attach_read_only_aof(&state);

    let mut client = ClientState::new();
    let commands: &[&[&[u8]]] = &[
        &[b"MULTI"],
        &[b"INCR", b"count"],
        &[b"INCR", b"count"],
        &[b"BLPOP", b"jobs", b"0"],
        &[b"GET", b"count"],
        &[b"LLEN", b"jobs"],
    ];
    for command in commands {
        run_with_client(&state, &mut client, command).await.unwrap();
    }
    let error = CommandError::AofWriteFailed.into_reply();
    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"])
            .await
            .unwrap(),
        RespValue::Array(vec![
            error.clone(),
            error.clone(),
            error,
            bulk(b"1"),
            RespValue::Integer(1)
        ])
    );
}

#[tokio::test]
async fn aof_replays_binary_writes_without_logging_or_replicating_them_again() {
    let state = aof_state("restart");
    let root = state.config.dir.clone();
    let dir = root.join("appendonlydir");
    let file = crate::aof::open_aof(&state).unwrap();
    state.db.lock().unwrap().attach_aof(file);

    let value = b"\xff\0\r\n";
    run(&state, &[b"SET", b"key", value]).await.unwrap();
    run(&state, &[b"INCR", b"count"]).await.unwrap();
    let path = dir.join("appendonly.aof.1.incr.aof");
    let before = std::fs::read(&path).unwrap();

    run(&state, &[b"GET", b"key"]).await.unwrap();
    assert_eq!(
        run(&state, &[b"INCR", b"key"]).await,
        Err(CommandError::Database(DatabaseError::InvalidInteger))
    );
    drop(state);

    let mut restarted = test_server_state();
    restarted.config.dir = root.clone();
    restarted.config.appendonly = true;
    let file = crate::aof::open_aof(&restarted).unwrap();
    restarted.db.lock().unwrap().attach_aof(file);

    assert_eq!(
        run(&restarted, &[b"GET", b"key"]).await.unwrap(),
        bulk(value)
    );
    assert_eq!(
        run(&restarted, &[b"GET", b"count"]).await.unwrap(),
        bulk(b"1")
    );
    assert_eq!(restarted.replication.lock().unwrap().offset, 0);
    assert_eq!(std::fs::read(&path).unwrap(), before);
    run(&restarted, &[b"INCR", b"count"]).await.unwrap();
    assert!(std::fs::read(&path).unwrap().len() > before.len());
    drop(restarted);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn aof_rejects_an_incomplete_command_without_changing_the_file() {
    let state = aof_state("truncated");
    drop(crate::aof::open_aof(&state).unwrap());
    let path = state
        .config
        .dir
        .join("appendonlydir/appendonly.aof.1.incr.aof");
    let incomplete = b"*2\r\n$4\r\nINCR\r\n$3\r\nkey\r";
    std::fs::write(&path, incomplete).unwrap();
    let error = crate::aof::open_aof(&state).unwrap_err();
    assert_eq!(
        error.root_cause().to_string(),
        "incomplete command at the end of the AOF"
    );
    assert_eq!(std::fs::read(path).unwrap(), incomplete);
    std::fs::remove_dir_all(&state.config.dir).unwrap();
}

async fn queue_transaction(state: &ServerState, commands: &[&[&[u8]]]) -> ClientState {
    let mut client = ClientState::new();
    run_with_client(state, &mut client, &[b"MULTI"])
        .await
        .unwrap();
    for command in commands {
        assert_eq!(
            run_with_client(state, &mut client, command).await,
            Ok(RespValue::SimpleString(b"QUEUED".to_vec()))
        );
    }
    client
}

#[tokio::test]
async fn watch_aborts_exec_for_all_watchers_without_running_queued_commands() {
    let state = test_server_state();
    run(&state, &[b"SET", b"watched", b"old"]).await.unwrap();
    let mut first = ClientState::new();
    let mut second = ClientState::new();

    for client in [&mut first, &mut second] {
        assert_eq!(
            run_with_client(&state, client, &[b"WATCH", b"watched"]).await,
            Ok(RespValue::SimpleString(b"OK".to_vec()))
        );
        run_with_client(&state, client, &[b"MULTI"]).await.unwrap();
        assert_eq!(
            run_with_client(&state, client, &[b"SET", b"queued", b"value"]).await,
            Ok(RespValue::SimpleString(b"QUEUED".to_vec()))
        );
    }
    run(&state, &[b"SET", b"watched", b"new"]).await.unwrap();
    assert_eq!(
        run_with_client(&state, &mut first, &[b"UNWATCH"]).await,
        Ok(RespValue::SimpleString(b"QUEUED".to_vec()))
    );

    for client in [&mut first, &mut second] {
        assert_eq!(
            run_with_client(&state, client, &[b"EXEC"]).await,
            Ok(RespValue::NullArray)
        );
        assert_eq!(
            run(&state, &[b"GET", b"queued"]).await,
            Ok(RespValue::NullBulkString)
        );
    }
}

#[tokio::test]
async fn watch_tracks_each_key_and_ignores_unrelated_changes() {
    let state = test_server_state();
    let mut client = ClientState::new();
    for key in [b"first".as_slice(), b"second"] {
        run(&state, &[b"SET", key, b"old"]).await.unwrap();
    }

    for (changed, expected) in [
        (
            b"unrelated".as_slice(),
            RespValue::Array(vec![bulk(b"done")]),
        ),
        (b"first", RespValue::NullArray),
        (b"second", RespValue::NullArray),
    ] {
        run_with_client(&state, &mut client, &[b"WATCH", b"first", b"second"])
            .await
            .unwrap();
        run_with_client(&state, &mut client, &[b"MULTI"])
            .await
            .unwrap();
        run_with_client(&state, &mut client, &[b"ECHO", b"done"])
            .await
            .unwrap();
        run(&state, &[b"SET", changed, b"new"]).await.unwrap();

        assert_eq!(
            run_with_client(&state, &mut client, &[b"EXEC"]).await,
            Ok(expected),
            "changed key: {changed:?}"
        );
    }
}

#[tokio::test]
async fn watch_detects_creation_of_missing_or_previously_expired_keys() {
    for was_expired in [false, true] {
        let state = test_server_state();
        let mut client = ClientState::new();
        if was_expired {
            state.db.lock().unwrap().set_string(
                b"key".to_vec(),
                b"old".to_vec(),
                Some(Instant::now()),
            );
        }

        run_with_client(&state, &mut client, &[b"WATCH", b"key"])
            .await
            .unwrap();
        assert!(!client.dirty.load(Ordering::Relaxed));
        run_with_client(&state, &mut client, &[b"MULTI"])
            .await
            .unwrap();
        run(&state, &[b"SET", b"key", b"new"]).await.unwrap();

        assert_eq!(
            run_with_client(&state, &mut client, &[b"EXEC"]).await,
            Ok(RespValue::NullArray),
            "previously expired: {was_expired}"
        );
    }
}

#[tokio::test]
async fn exec_detects_expiration_of_a_watched_key_without_an_intervening_access() {
    let state = test_server_state();
    let mut client = ClientState::new();
    run(&state, &[b"SET", b"key", b"value"]).await.unwrap();
    run_with_client(&state, &mut client, &[b"WATCH", b"key"])
        .await
        .unwrap();
    run_with_client(&state, &mut client, &[b"MULTI"])
        .await
        .unwrap();

    // Make the deadline due without looking up the key or notifying its watchers.
    state.db.lock().unwrap().expire_now(b"key");

    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"]).await,
        Ok(RespValue::NullArray)
    );
}

#[tokio::test]
async fn failed_and_no_op_mutations_do_not_invalidate_watches() {
    let state = test_server_state();
    let mut client = ClientState::new();
    run(&state, &[b"SET", b"string", b"value"]).await.unwrap();
    run(&state, &[b"RPUSH", b"list", b"item"]).await.unwrap();
    run_with_client(
        &state,
        &mut client,
        &[b"WATCH", b"string", b"list", b"missing"],
    )
    .await
    .unwrap();
    run_with_client(&state, &mut client, &[b"MULTI"])
        .await
        .unwrap();
    run_with_client(&state, &mut client, &[b"LLEN", b"list"])
        .await
        .unwrap();

    assert_eq!(
        run(&state, &[b"INCR", b"string"]).await,
        Err(CommandError::Database(DatabaseError::InvalidInteger))
    );
    assert_eq!(
        run(&state, &[b"LPUSH", b"string", b"item"]).await,
        Err(CommandError::Database(DatabaseError::WrongType))
    );
    assert_eq!(
        run(&state, &[b"LPOP", b"list", b"0"]).await,
        Ok(RespValue::Array(vec![]))
    );
    assert_eq!(
        run(&state, &[b"LPOP", b"missing"]).await,
        Ok(RespValue::NullBulkString)
    );
    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![RespValue::Integer(1)]))
    );
}

#[tokio::test]
async fn exec_discard_and_unwatch_clear_watch_registrations_and_dirty_state() {
    for (command, dirty, expected) in [
        (b"EXEC".as_slice(), false, RespValue::Array(vec![])),
        (b"EXEC", true, RespValue::NullArray),
        (b"DISCARD", true, RespValue::SimpleString(b"OK".to_vec())),
        (b"UNWATCH", true, RespValue::SimpleString(b"OK".to_vec())),
    ] {
        let state = test_server_state();
        let mut client = ClientState::new();
        run_with_client(&state, &mut client, &[b"WATCH", b"first", b"second"])
            .await
            .unwrap();
        if command != b"UNWATCH" {
            run_with_client(&state, &mut client, &[b"MULTI"])
                .await
                .unwrap();
        }
        if dirty {
            run(&state, &[b"SET", b"first", b"value"]).await.unwrap();
        }
        assert_eq!(client.dirty.load(Ordering::Relaxed), dirty);

        assert_eq!(
            run_with_client(&state, &mut client, &[command]).await,
            Ok(expected),
            "command: {command:?}, initially dirty: {dirty}"
        );
        assert!(client.watched_keys.is_empty());
        assert!(!client.dirty.load(Ordering::Relaxed));
        let db = state.db.lock().unwrap();
        assert_eq!(db.watcher_count(b"first"), 0);
        assert_eq!(db.watcher_count(b"second"), 0);
    }
}

#[tokio::test]
async fn wait_counts_a_replica_that_joined_after_earlier_writes() {
    use crate::config::MasterAddress;
    use tokio::net::TcpListener;

    let primary = test_server_state();
    run(&primary, &[b"SET", b"before", b"1"]).await.unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master = MasterAddress {
        host: "127.0.0.1".into(),
        port: listener.local_addr().unwrap().port(),
    };
    let mut replica = test_server_state();
    replica.config.replicaof = Some(master);

    let serve = async {
        let (socket, _) = listener.accept().await.unwrap();
        crate::handle_connection(socket, &primary).await.unwrap();
    };
    let check = async {
        let master = replica.config.replicaof.as_ref().unwrap();
        let (mut handler, offset) = replication::handshake(master, 6381).await.unwrap();
        assert_eq!(offset, primary.replication.lock().unwrap().offset);
        replica.replication.lock().unwrap().offset = offset;

        let mut client = ClientState::new();
        run_with_client(&primary, &mut client, &[b"SET", b"after", b"2"])
            .await
            .unwrap();
        let wait = run_with_client(&primary, &mut client, &[b"WAIT", b"1", b"1000"]);
        tokio::select! {
            result = replication::master_loop(&mut handler, &replica) => panic!("{result:?}"),
            reply = wait => assert_eq!(reply.unwrap(), RespValue::Integer(1)),
        }
    };
    timeout(Duration::from_secs(3), async { tokio::join!(serve, check) })
        .await
        .unwrap();
}

// Send a pipeline in one write and check what arrives before the client
// sends anything else. Dropping the server future cancels any blocked command.
async fn check_pipeline(requests: &[u8], expected: &[u8]) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut socket = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server, _) = listener.accept().await.unwrap();
    let state = test_server_state();
    socket.write_all(requests).await.unwrap();
    let mut received = vec![0; expected.len()];
    timeout(Duration::from_secs(2), async {
        tokio::select! {
            result = crate::handle_connection(server, &state) => panic!("connection ended: {result:?}"),
            result = socket.read_exact(&mut received) => result.unwrap(),
        }
    }).await.unwrap();
    assert_eq!(received, expected);
}

#[tokio::test]
async fn pipeline_preserves_reply_order_before_an_incomplete_request() {
    check_pipeline(
        b"*1\r\n$4\r\nPING\r\n*1\r\n$3\r\nBAD\r\n*2\r\n$4\r\nECHO\r\n$2\r\nhi\r\n*1\r\n$4\r\nPI",
        b"+PONG\r\n-ERR unsupported command\r\n$2\r\nhi\r\n",
    )
    .await;
}

#[tokio::test]
async fn pipeline_sends_earlier_replies_before_blocking() {
    for command in [b"blpop".as_slice(), b"WAIT"] {
        let mut requests = b"*1\r\n$4\r\nPING\r\n".to_vec();
        requests.extend(RespValue::Array(vec![bulk(command), bulk(b"1"), bulk(b"0")]).encode());
        check_pipeline(&requests, b"+PONG\r\n").await;
    }
}

#[tokio::test]
async fn psync_sends_one_snapshot_before_the_first_propagated_write() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut socket = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server_socket, _) = listener.accept().await.unwrap();
    let state = Arc::new(test_server_state());
    let connection_state = Arc::clone(&state);
    let connection =
        tokio::spawn(
            async move { crate::handle_connection(server_socket, &connection_state).await },
        );

    let psync = RespValue::Array(vec![bulk(b"PSYNC"), bulk(b"?"), bulk(b"-1")]);
    let mut requests = b"*1\r\n$4\r\nPING\r\n".to_vec();
    requests.extend(psync.encode());
    socket.write_all(&requests).await.unwrap();

    let snapshot = include_bytes!("../../empty.rdb");
    let mut expected = format!(
        "+PONG\r\n+FULLRESYNC test-replication-id 0\r\n${}\r\n",
        snapshot.len()
    )
    .into_bytes();
    expected.extend_from_slice(snapshot);
    let mut received = vec![0; expected.len()];
    timeout(Duration::from_secs(1), socket.read_exact(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, expected);

    run(&state, &[b"SET", b"foo", b"bar"]).await.unwrap();
    let expected = b"*3\r\n$3\r\nSET\r\n$3\r\nfoo\r\n$3\r\nbar\r\n";
    let mut received = vec![0; expected.len()];
    timeout(Duration::from_secs(1), socket.read_exact(&mut received))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(received, expected);

    drop(socket);
    timeout(Duration::from_secs(1), connection)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}

#[tokio::test]
async fn disconnect_removes_only_the_disconnected_clients_watches() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    let state = Arc::new(test_server_state());
    let mut remaining = ClientState::new();
    run_with_client(&state, &mut remaining, &[b"WATCH", b"shared"])
        .await
        .unwrap();
    run_with_client(&state, &mut remaining, &[b"MULTI"])
        .await
        .unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut socket = TcpStream::connect(listener.local_addr().unwrap())
        .await
        .unwrap();
    let (server_socket, _) = listener.accept().await.unwrap();
    let connection_state = Arc::clone(&state);
    let connection =
        tokio::spawn(
            async move { crate::handle_connection(server_socket, &connection_state).await },
        );

    let watch = RespValue::Array(vec![bulk(b"WATCH"), bulk(b"shared"), bulk(b"private")]);
    timeout(Duration::from_secs(1), async {
        socket.write_all(&watch.encode()).await.unwrap();
        let mut reply = [0; 5];
        socket.read_exact(&mut reply).await.unwrap();
        assert_eq!(&reply, b"+OK\r\n");
    })
    .await
    .unwrap();
    assert_eq!(state.db.lock().unwrap().watcher_count(b"shared"), 2);
    assert_eq!(state.db.lock().unwrap().watcher_count(b"private"), 1);

    drop(socket);
    timeout(Duration::from_secs(1), connection)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(state.db.lock().unwrap().watcher_count(b"shared"), 1);
    assert_eq!(state.db.lock().unwrap().watcher_count(b"private"), 0);

    run(&state, &[b"SET", b"shared", b"value"]).await.unwrap();
    assert_eq!(
        run_with_client(&state, &mut remaining, &[b"EXEC"]).await,
        Ok(RespValue::NullArray)
    );
}

#[tokio::test]
async fn nested_multi_returns_an_error_and_preserves_the_queue() {
    let state = test_server_state();
    let mut client = queue_transaction(&state, &[&[b"INCR", b"key"]]).await;

    let error = run_with_client(&state, &mut client, &[b"MULTI"])
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "ERR MULTI calls can not be nested");
    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![RespValue::Integer(1)]))
    );
}

#[tokio::test]
async fn exec_runs_queued_commands_in_order() {
    let state = test_server_state();
    let mut client = ClientState::new();

    assert_eq!(
        run_with_client(&state, &mut client, &[b"MULTI"]).await,
        Ok(RespValue::SimpleString(b"OK".to_vec()))
    );
    assert_eq!(
        run_with_client(&state, &mut client, &[b"SET", b"key", b"5"]).await,
        Ok(RespValue::SimpleString(b"QUEUED".to_vec()))
    );
    assert_eq!(
        run_with_client(&state, &mut client, &[b"INCR", b"key"]).await,
        Ok(RespValue::SimpleString(b"QUEUED".to_vec()))
    );
    assert_eq!(
        run(&state, &[b"GET", b"key"]).await,
        Ok(RespValue::NullBulkString)
    );

    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![
            RespValue::SimpleString(b"OK".to_vec()),
            RespValue::Integer(6),
        ]))
    );
    assert_eq!(
        run_with_client(&state, &mut client, &[b"GET", b"key"]).await,
        Ok(bulk(b"6"))
    );
}

#[tokio::test]
async fn exec_returns_a_command_error_and_runs_the_remaining_commands() {
    let state = test_server_state();
    run(&state, &[b"SET", b"key", b"hello"]).await.unwrap();
    let mut client = queue_transaction(&state, &[&[b"INCR", b"key"], &[b"GET", b"key"]]).await;

    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![
            RespValue::Error(b"ERR value is not an integer or out of range".to_vec()),
            bulk(b"hello"),
        ]))
    );
}

#[tokio::test]
async fn clients_keep_independent_transaction_queues() {
    let state = test_server_state();
    let mut first = queue_transaction(&state, &[&[b"SET", b"first", b"one"]]).await;
    let mut second = queue_transaction(&state, &[&[b"SET", b"second", b"two"]]).await;

    assert_eq!(
        run_with_client(&state, &mut first, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![RespValue::SimpleString(
            b"OK".to_vec()
        )]))
    );
    assert_eq!(run(&state, &[b"GET", b"first"]).await, Ok(bulk(b"one")));
    assert_eq!(
        run(&state, &[b"GET", b"second"]).await,
        Ok(RespValue::NullBulkString)
    );

    assert_eq!(
        run_with_client(&state, &mut second, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![RespValue::SimpleString(
            b"OK".to_vec()
        )]))
    );
    assert_eq!(run(&state, &[b"GET", b"second"]).await, Ok(bulk(b"two")));
}

#[tokio::test(start_paused = true)]
async fn exec_blpop_returns_immediately_for_a_missing_key() {
    let state = test_server_state();
    let mut client = queue_transaction(&state, &[&[b"BLPOP", b"jobs", b"0"]]).await;

    let reply = timeout(
        Duration::from_secs(1),
        run_with_client(&state, &mut client, &[b"EXEC"]),
    )
    .await
    .expect("EXEC must not wait for a push");

    assert_eq!(reply, Ok(RespValue::Array(vec![RespValue::NullArray])));
}

#[tokio::test]
async fn exec_blpop_pops_an_existing_item() {
    let state = test_server_state();
    run(&state, &[b"RPUSH", b"jobs", b"work"]).await.unwrap();
    let mut client = queue_transaction(&state, &[&[b"BLPOP", b"jobs", b"0"]]).await;

    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![RespValue::Array(vec![
            bulk(b"jobs"),
            bulk(b"work")
        ])]))
    );
    assert_eq!(
        run(&state, &[b"LLEN", b"jobs"]).await,
        Ok(RespValue::Integer(0))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_execs_return_separate_runs_of_increments() {
    let state = Arc::new(test_server_state());
    let incr: &[&[u8]] = &[b"INCR", b"counter"];
    let commands = [incr; 64];
    let first = queue_transaction(&state, &commands).await;
    let second = queue_transaction(&state, &commands).await;
    let start = std::sync::Arc::new(tokio::sync::Barrier::new(2));

    let spawn_exec = |mut client: ClientState| {
        let state = state.clone();
        let start = start.clone();
        tokio::spawn(async move {
            start.wait().await;
            run_with_client(&state, &mut client, &[b"EXEC"])
                .await
                .unwrap()
        })
    };
    let first = spawn_exec(first);
    let second = spawn_exec(second);
    let (first, second) = tokio::join!(first, second);
    let (first, second) = (first.unwrap(), second.unwrap());

    let lower = RespValue::Array((1..=64).map(RespValue::Integer).collect());
    let upper = RespValue::Array((65..=128).map(RespValue::Integer).collect());
    assert!(
        (first == lower && second == upper) || (first == upper && second == lower),
        "transactions interleaved: {first:?}, {second:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn exec_serves_blocked_clients_after_running_all_commands() {
    let state = test_server_state();
    let blocked = run(&state, &[b"BLPOP", b"jobs", b"0"]);
    tokio::pin!(blocked);
    assert_waiting(blocked.as_mut()).await;

    let mut client = queue_transaction(
        &state,
        &[
            &[b"RPUSH", b"jobs", b"a"],
            &[b"LPOP", b"jobs"],
            &[b"RPUSH", b"jobs", b"b"],
        ],
    )
    .await;

    assert_eq!(
        run_with_client(&state, &mut client, &[b"EXEC"]).await,
        Ok(RespValue::Array(vec![
            RespValue::Integer(1),
            bulk(b"a"),
            RespValue::Integer(1)
        ]))
    );
    assert_eq!(
        timeout(Duration::from_secs(1), blocked).await.unwrap(),
        Ok(RespValue::Array(vec![bulk(b"jobs"), bulk(b"b")]))
    );
}

#[tokio::test]
async fn discard_drops_queued_commands_and_ends_the_transaction() {
    let state = test_server_state();
    let mut client = ClientState::new();
    run_with_client(&state, &mut client, &[b"MULTI"])
        .await
        .unwrap();
    run_with_client(&state, &mut client, &[b"SET", b"key", b"value"])
        .await
        .unwrap();

    assert_eq!(
        run_with_client(&state, &mut client, &[b"DISCARD"]).await,
        Ok(RespValue::SimpleString(b"OK".to_vec()))
    );
    assert_eq!(
        run_with_client(&state, &mut client, &[b"GET", b"key"]).await,
        Ok(RespValue::NullBulkString)
    );
}

#[tokio::test]
async fn exec_and_discard_require_an_active_transaction() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"EXEC"]).await,
        Err(CommandError::ExecWithoutMulti)
    );
    assert_eq!(
        run(&state, &[b"DISCARD"]).await,
        Err(CommandError::DiscardWithoutMulti)
    );
}

#[tokio::test]
async fn incr_creates_a_missing_key_with_value_one() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"INCR", b"key"]).await,
        Ok(RespValue::Integer(1))
    );
    assert_eq!(run(&state, &[b"GET", b"key"]).await, Ok(bulk(b"1")));
}

#[tokio::test]
async fn incr_updates_positive_and_negative_integers() {
    let state = test_server_state();

    for (initial, expected) in [("5", 6), ("-5", -4)] {
        run(&state, &[b"SET", b"key", initial.as_bytes()])
            .await
            .unwrap();

        assert_eq!(
            run(&state, &[b"INCR", b"key"]).await,
            Ok(RespValue::Integer(expected))
        );
        assert_eq!(
            run(&state, &[b"GET", b"key"]).await,
            Ok(bulk(expected.to_string().as_bytes()))
        );
    }
}

#[tokio::test]
async fn incr_rejects_a_nonnumeric_value_without_changing_it() {
    let state = test_server_state();
    run(&state, &[b"SET", b"key", b"hello"]).await.unwrap();

    assert_eq!(
        run(&state, &[b"INCR", b"key"]).await,
        Err(CommandError::Database(DatabaseError::InvalidInteger))
    );
    assert_eq!(run(&state, &[b"GET", b"key"]).await, Ok(bulk(b"hello")));
}

#[tokio::test]
async fn incr_rejects_overflow_without_changing_the_value() {
    let state = test_server_state();
    let max = i64::MAX.to_string();
    run(&state, &[b"SET", b"key", max.as_bytes()])
        .await
        .unwrap();

    assert_eq!(
        run(&state, &[b"INCR", b"key"]).await,
        Err(CommandError::Database(DatabaseError::IntegerOverflow))
    );
    assert_eq!(
        run(&state, &[b"GET", b"key"]).await,
        Ok(bulk(max.as_bytes()))
    );
}

#[tokio::test]
async fn incr_returns_wrong_type_for_a_list() {
    let state = test_server_state();
    run(&state, &[b"RPUSH", b"key", b"5"]).await.unwrap();

    assert_eq!(
        run(&state, &[b"INCR", b"key"]).await,
        Err(CommandError::Database(DatabaseError::WrongType))
    );
    assert_eq!(run(&state, &[b"LPOP", b"key"]).await, Ok(bulk(b"5")));
}

#[tokio::test]
async fn incr_replaces_an_expired_key_with_value_one() {
    let state = test_server_state();
    state
        .db
        .lock()
        .unwrap()
        .set_string(b"key".to_vec(), b"5".to_vec(), Some(Instant::now()));

    assert_eq!(
        run(&state, &[b"INCR", b"key"]).await,
        Ok(RespValue::Integer(1))
    );
    assert_eq!(run(&state, &[b"GET", b"key"]).await, Ok(bulk(b"1")));
}

async fn assert_waiting(reply: impl std::future::Future) {
    // Give BLPOP a chance to register its waiter before another command runs.
    tokio::select! {
        biased;
        _ = reply => panic!("BLPOP returned before an item was available"),
        _ = std::future::ready(()) => {}
    }
}

#[test]
fn wait_parses_milliseconds_and_treats_zero_as_no_timeout() {
    let args = vec![bulk(b"2"), bulk(b"500")].into_iter();
    assert_eq!(
        parse_wait_args(args),
        Ok((2, Some(Duration::from_millis(500))))
    );

    let args = vec![bulk(b"3"), bulk(b"0")].into_iter();
    assert_eq!(parse_wait_args(args), Ok((3, None)));
}

#[tokio::test]
async fn blpop_rejects_negative_and_nonfinite_timeouts() {
    let state = test_server_state();

    for seconds in [b"-1".as_slice(), b"NaN", b"inf"] {
        assert_eq!(
            run(&state, &[b"BLPOP", b"jobs", seconds]).await,
            Err(CommandError::InvalidTimeout)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn blpop_with_zero_timeout_waits_for_a_push() {
    let state = test_server_state();
    let reply = run(&state, &[b"BLPOP", b"jobs", b"0"]);
    tokio::pin!(reply);

    assert_waiting(reply.as_mut()).await;
    tokio::time::advance(Duration::from_secs(5)).await;
    assert_waiting(reply.as_mut()).await;

    run(&state, &[b"RPUSH", b"jobs", b"work"]).await.unwrap();
    assert_eq!(
        timeout(Duration::from_secs(1), reply)
            .await
            .unwrap()
            .unwrap(),
        RespValue::Array(vec![bulk(b"jobs"), bulk(b"work")])
    );
}

#[tokio::test(start_paused = true)]
async fn blpop_times_out_after_half_a_second_and_leaves_later_push_available() {
    let state = test_server_state();
    let start = tokio::time::Instant::now();

    assert_eq!(
        timeout(
            Duration::from_millis(600),
            run(&state, &[b"BLPOP", b"jobs", b"0.5"])
        )
        .await
        .unwrap()
        .unwrap(),
        RespValue::NullArray
    );
    assert!(start.elapsed() >= Duration::from_millis(500));

    run(&state, &[b"RPUSH", b"jobs", b"work"]).await.unwrap();
    assert_eq!(
        run(&state, &[b"LPOP", b"jobs"]).await.unwrap(),
        bulk(b"work")
    );
}

#[tokio::test(start_paused = true)]
async fn blpop_delivers_to_next_waiter_after_first_times_out() {
    let state = test_server_state();
    let first = run(&state, &[b"BLPOP", b"jobs", b"0.1"]);
    let second = run(&state, &[b"BLPOP", b"jobs", b"2"]);
    tokio::pin!(first, second);

    assert_waiting(first.as_mut()).await;
    assert_waiting(second.as_mut()).await;
    assert_eq!(
        timeout(Duration::from_secs(1), first)
            .await
            .unwrap()
            .unwrap(),
        RespValue::NullArray
    );

    run(&state, &[b"RPUSH", b"jobs", b"work"]).await.unwrap();
    assert_eq!(
        second.await.unwrap(),
        RespValue::Array(vec![bulk(b"jobs"), bulk(b"work")])
    );
}

#[tokio::test]
async fn info_returns_replication_among_multiple_sections() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"INFO", b"server", b"RePlIcAtIoN", b"memory"]).await,
        Ok(bulk(
            b"role:master\r\nmaster_repl_offset:0\r\nmaster_replid:test-replication-id"
        ))
    );
}

#[tokio::test]
async fn ping_accepts_mixed_case_and_returns_pong() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"PiNg"]).await.unwrap(),
        RespValue::SimpleString(b"PONG".to_vec())
    );
}

#[tokio::test]
async fn echo_preserves_binary_bytes() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"ECHO", b"\xff\r\n"]).await.unwrap(),
        bulk(b"\xff\r\n")
    );
}

#[tokio::test]
async fn set_stores_bytes_that_get_returns() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"SET", b"key", b"\xff\0"]).await.unwrap(),
        RespValue::SimpleString(b"OK".to_vec())
    );
    assert_eq!(
        run(&state, &[b"GET", b"key"]).await.unwrap(),
        bulk(b"\xff\0")
    );
}

#[tokio::test]
async fn get_returns_null_for_missing_and_expired_keys() {
    let state = test_server_state();
    state
        .db
        .lock()
        .unwrap()
        .set_string(b"expired".to_vec(), b"old".to_vec(), Some(Instant::now()));

    for key in [b"missing", b"expired"] {
        assert_eq!(
            run(&state, &[b"GET", key]).await.unwrap(),
            RespValue::NullBulkString
        );
    }
    assert!(state.db.lock().unwrap().is_empty());
}

#[tokio::test]
async fn lpush_creates_a_list_at_an_expired_string_key() {
    let state = test_server_state();
    state
        .db
        .lock()
        .unwrap()
        .set_string(b"key".to_vec(), b"old".to_vec(), Some(Instant::now()));

    assert_eq!(
        run(&state, &[b"LPUSH", b"key", b"item"]).await.unwrap(),
        RespValue::Integer(1)
    );
    assert_eq!(
        run(&state, &[b"LRANGE", b"key", b"0", b"-1"])
            .await
            .unwrap(),
        RespValue::Array(vec![bulk(b"item")])
    );
}

#[tokio::test]
async fn set_with_zero_expiry_preserves_existing_value() {
    let state = test_server_state();
    run(&state, &[b"SET", b"key", b"old"]).await.unwrap();

    assert_eq!(
        run(&state, &[b"SET", b"key", b"new", b"PX", b"0"]).await,
        Err(CommandError::InvalidExpireTime)
    );
    assert_eq!(run(&state, &[b"GET", b"key"]).await.unwrap(), bulk(b"old"));
}

#[tokio::test]
async fn lpush_prepends_and_rpush_appends_items_in_order() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"RPUSH", b"list", b"c", b"d"]).await.unwrap(),
        RespValue::Integer(2)
    );
    assert_eq!(
        run(&state, &[b"LPUSH", b"list", b"b", b"a"]).await.unwrap(),
        RespValue::Integer(4)
    );
    assert_eq!(
        run(&state, &[b"RPUSH", b"list", b"e"]).await.unwrap(),
        RespValue::Integer(5)
    );
    assert_eq!(
        run(&state, &[b"LLEN", b"list"]).await.unwrap(),
        RespValue::Integer(5)
    );
    assert_eq!(
        run(&state, &[b"LRANGE", b"list", b"0", b"-1"])
            .await
            .unwrap(),
        RespValue::Array(vec![
            bulk(b"a"),
            bulk(b"b"),
            bulk(b"c"),
            bulk(b"d"),
            bulk(b"e")
        ])
    );
}

#[tokio::test]
async fn lrange_uses_inclusive_negative_indices() {
    let state = test_server_state();
    run(&state, &[b"RPUSH", b"list", b"a", b"b", b"c", b"d"])
        .await
        .unwrap();

    assert_eq!(
        run(&state, &[b"LRANGE", b"list", b"-3", b"-2"])
            .await
            .unwrap(),
        RespValue::Array(vec![bulk(b"b"), bulk(b"c")])
    );
}

#[tokio::test]
async fn lrange_rejects_extra_arguments() {
    let state = test_server_state();
    run(&state, &[b"RPUSH", b"list", b"a", b"b", b"c", b"d"])
        .await
        .unwrap();

    assert_eq!(
        run(&state, &[b"LRANGE", b"list", b"-3", b"-2", b"0"]).await,
        Err(CommandError::WrongNumberOfArguments),
    );
}

#[tokio::test]
async fn lpop_with_count_returns_an_array_then_single_pop_removes_last_item() {
    let state = test_server_state();
    run(&state, &[b"RPUSH", b"list", b"a", b"b", b"c"])
        .await
        .unwrap();

    assert_eq!(
        run(&state, &[b"LPOP", b"list", b"2"]).await.unwrap(),
        RespValue::Array(vec![bulk(b"a"), bulk(b"b")])
    );
    assert_eq!(run(&state, &[b"LPOP", b"list"]).await.unwrap(), bulk(b"c"));
    assert_eq!(
        run(&state, &[b"LPOP", b"list"]).await.unwrap(),
        RespValue::NullBulkString
    );
    assert!(state.db.lock().unwrap().is_empty());
}

#[tokio::test]
async fn lpop_rejects_a_noninteger_count_without_removing_items() {
    let state = test_server_state();
    run(&state, &[b"RPUSH", b"list", b"a"]).await.unwrap();

    assert_eq!(
        run(&state, &[b"LPOP", b"list", b"nope"]).await,
        Err(CommandError::InvalidInteger)
    );
    assert_eq!(run(&state, &[b"LPOP", b"list"]).await.unwrap(), bulk(b"a"));
}

#[tokio::test]
async fn lpush_returns_wrong_type_for_a_string_key() {
    let state = test_server_state();
    run(&state, &[b"SET", b"key", b"value"]).await.unwrap();

    assert_eq!(
        run(&state, &[b"LPUSH", b"key", b"item"]).await,
        Err(CommandError::Database(DatabaseError::WrongType))
    );
}

#[tokio::test]
async fn dispatcher_distinguishes_unknown_commands_from_extra_arguments() {
    let state = test_server_state();

    assert_eq!(
        run(&state, &[b"UNKNOWN"]).await,
        Err(CommandError::UnsupportedCommand)
    );
    assert_eq!(
        run(&state, &[b"PING", b"extra"]).await,
        Err(CommandError::WrongNumberOfArguments)
    );
}
