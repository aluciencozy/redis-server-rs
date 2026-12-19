use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use thiserror::Error;
use tokio::sync::oneshot;
use tokio::time::timeout;

use crate::db::{Database, DatabaseError, ListEnd};
use crate::resp::{Frame, RespValue};

use crate::{
    ServerState,
    config::{AppendFSync, Config},
    replication,
};

#[derive(Debug, Error, PartialEq, Eq)]
pub(super) enum CommandError {
    #[error("ERR wrong number of arguments")]
    WrongNumberOfArguments,

    #[error("ERR unsupported command")]
    UnsupportedCommand,

    #[error("WRONGTYPE Operation against a key holding the wrong kind of value")]
    WrongType,

    #[error("ERR invalid UTF-8")]
    InvalidUtf8,

    #[error("ERR value is not an integer or out of range")]
    InvalidInteger,

    #[error("ERR invalid expire time in 'set' command")]
    InvalidExpireTime,

    #[error("ERR blocking response channel closed")]
    ChannelClosed,

    #[error("ERR invalid timeout given")]
    InvalidTimeout,

    #[error("ERR EXEC without MULTI")]
    ExecWithoutMulti,

    #[error("ERR DISCARD without MULTI")]
    DiscardWithoutMulti,

    #[error("ERR WATCH inside MULTI is not allowed")]
    WatchInsideMulti,

    #[error("ERR failed to write to append-only file")]
    AofWriteFailed,

    #[error(transparent)]
    Database(#[from] DatabaseError),
}

impl CommandError {
    pub(super) fn into_reply(self) -> RespValue {
        RespValue::Error(self.to_string().into_bytes())
    }
}

pub(crate) struct Command {
    name: Vec<u8>,
    args: CommandArgs,
    raw: Bytes,
}

impl Command {
    fn is_write(&self) -> bool {
        match &self.name {
            c if c.eq_ignore_ascii_case(b"INCR") => true,
            c if c.eq_ignore_ascii_case(b"LPOP") => true,
            c if c.eq_ignore_ascii_case(b"LPUSH") => true,
            c if c.eq_ignore_ascii_case(b"RPUSH") => true,
            c if c.eq_ignore_ascii_case(b"SET") => true,
            _ => false,
        }
    }
}

type CommandArgs = std::vec::IntoIter<RespValue>;

type Transaction = Option<Vec<Command>>;

type WatchedKeys = HashSet<Vec<u8>>;

static NEXT_CLIENT_ID: AtomicU64 = AtomicU64::new(0);

pub(super) struct ClientState {
    id: u64,
    transaction: Transaction,
    watched_keys: WatchedKeys,
    dirty: Arc<AtomicBool>,
    // This is where the master's offset was right after this client's last write.
    // If another client writes, the master moves ahead. That's fine. WAIT only
    // needs to know if the replicas got this client's writes.
    last_write_offset: u64,
}

impl ClientState {
    pub(super) fn new() -> Self {
        Self {
            id: NEXT_CLIENT_ID.fetch_add(1, Ordering::Relaxed),
            transaction: None,
            watched_keys: HashSet::new(),
            dirty: Arc::new(AtomicBool::new(false)),
            last_write_offset: 0,
        }
    }
}

pub(super) enum CommandResponse {
    Reply(RespValue),
    FullResync(RespValue),
    ReplicationAck(RespValue),
}

pub(super) async fn command_reply(
    frame: Frame,
    state: &ServerState,
    client: &mut ClientState,
) -> Result<CommandResponse, CommandError> {
    use CommandResponse::{FullResync, Reply};

    let command = parse_command(frame)?;

    if command.name.eq_ignore_ascii_case(b"EXEC") {
        return exec(command.args, state, client).map(Reply);
    }

    if command.name.eq_ignore_ascii_case(b"MULTI") {
        return multi(command.args, &mut client.transaction).map(Reply);
    }

    if command.name.eq_ignore_ascii_case(b"DISCARD") {
        return discard(command.args, &mut state.db.lock().unwrap(), client).map(Reply);
    }

    if command.name.eq_ignore_ascii_case(b"WATCH") {
        return watch(command.args, &state.db, client).map(Reply);
    }

    // Keep the original bytes with each queued command. EXEC needs them
    // to send successful writes to the replicas in order.
    if let Some(queue) = client.transaction.as_mut() {
        queue.push(command);

        return Ok(Reply(RespValue::SimpleString(b"QUEUED".to_vec())));
    }

    if command.name.eq_ignore_ascii_case(b"REPLCONF") {
        return replconf(command.args, state);
    }

    if command.name.eq_ignore_ascii_case(b"PSYNC") {
        return psync(command.args, state).map(FullResync);
    }

    if command.name.eq_ignore_ascii_case(b"UNWATCH") {
        return unwatch(command.args, &mut state.db.lock().unwrap(), client).map(Reply);
    }

    execute_command(command, state, client).await.map(Reply)
}

fn parse_command(frame: Frame) -> Result<Command, CommandError> {
    let Frame { value, raw } = frame;

    let RespValue::Array(items) = value else {
        return Err(CommandError::UnsupportedCommand);
    };

    let mut args = items.into_iter();

    let Some(RespValue::BulkString(name)) = args.next() else {
        return Err(CommandError::UnsupportedCommand);
    };

    Ok(Command { name, args, raw })
}

async fn execute_command(
    command: Command,
    state: &ServerState,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    // BLPOP and WAIT can pause this task. Other clients must still be able
    // to change the database while this task waits.
    if command.name.eq_ignore_ascii_case(b"BLPOP") {
        return blpop(command.args, &state.db).await;
    }

    if command.name.eq_ignore_ascii_case(b"WAIT") {
        return wait(command.args, state, client.last_write_offset).await;
    }

    let mut db = state.db.lock().unwrap();

    let reply = dispatch_command(command, state, &mut db, client);
    db.flush_pending_waiters();

    reply
}

fn dispatch_command(
    command: Command,
    state: &ServerState,
    db: &mut Database,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let is_write = command.is_write();

    let Command { name, args, raw } = command;

    let reply = apply_command(&name, args, state, db)?;

    if is_write {
        db.write_to_aof(&raw).map_err(|error| {
            eprintln!("Failed to append command to AOF: {error}");
            CommandError::AofWriteFailed
        })?;

        // If this is a master server.
        if state.config.replicaof.is_none() {
            // Queue the write while we still hold the database lock. This keeps
            // the order of writes the same on the master and its replicas.
            client.last_write_offset = replication::propagate(state, raw);
        }
    }

    Ok(reply)
}

// Replay only the writes we log. Running the full dispatcher here would
// send old commands to replicas and advance the replication offset.
pub(super) fn replay_write(frame: Frame, state: &ServerState) -> Result<(), CommandError> {
    let command = parse_command(frame)?;
    if !command.is_write() {
        return Err(CommandError::UnsupportedCommand);
    }

    let mut db = state.db.lock().unwrap();
    apply_command(&command.name, command.args, state, &mut db)?;
    Ok(())
}

fn apply_command(
    name: &[u8],
    args: CommandArgs,
    state: &ServerState,
    db: &mut Database,
) -> Result<RespValue, CommandError> {
    match name {
        c if c.eq_ignore_ascii_case(b"CONFIG") => config(args, &state.config),
        c if c.eq_ignore_ascii_case(b"INFO") => info(args, state),
        c if c.eq_ignore_ascii_case(b"UNWATCH") => unwatch_in_transaction(args),
        c if c.eq_ignore_ascii_case(b"INCR") => incr(args, db),
        c if c.eq_ignore_ascii_case(b"BLPOP") => blpop_nowait(args, db),
        c if c.eq_ignore_ascii_case(b"LPOP") => lpop(args, db),
        c if c.eq_ignore_ascii_case(b"LLEN") => llen(args, db),
        c if c.eq_ignore_ascii_case(b"LPUSH") => push_list(args, db, ListEnd::Front),
        c if c.eq_ignore_ascii_case(b"LRANGE") => lrange(args, db),
        c if c.eq_ignore_ascii_case(b"RPUSH") => push_list(args, db, ListEnd::Back),
        c if c.eq_ignore_ascii_case(b"SET") => set(args, db),
        c if c.eq_ignore_ascii_case(b"GET") => get(args, db),
        c if c.eq_ignore_ascii_case(b"ECHO") => echo(args),
        c if c.eq_ignore_ascii_case(b"PING") => ping(args),
        _ => Err(CommandError::UnsupportedCommand),
    }
}

fn config(mut args: CommandArgs, config: &Config) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(subcommand)), Some(RespValue::BulkString(key)), None) =
        (args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if !subcommand.eq_ignore_ascii_case(b"GET") {
        return Err(CommandError::UnsupportedCommand);
    }

    let (name, value) = match key.to_ascii_lowercase().as_slice() {
        b"dir" => ("dir", config.dir.as_os_str().as_encoded_bytes().to_vec()),
        b"appenddirname" => (
            "appenddirname",
            config.appenddirname.as_os_str().as_encoded_bytes().to_vec(),
        ),
        b"appendfilename" => (
            "appendfilename",
            config.appendfilename.as_encoded_bytes().to_vec(),
        ),
        b"appendonly" => {
            let value = if config.appendonly { "yes" } else { "no" };
            ("appendonly", value.as_bytes().to_vec())
        }
        b"appendfsync" => {
            let value = match config.appendfsync {
                AppendFSync::Always => "always",
                AppendFSync::EverySec => "everysec",
                AppendFSync::No => "no",
            };
            ("appendfsync", value.as_bytes().to_vec())
        }
        b"port" => ("port", config.port.to_string().into_bytes()),
        b"replicaof" => {
            let value = match &config.replicaof {
                Some(master) => format!("{} {}", master.host, master.port),
                None => String::new(),
            };
            ("replicaof", value.into_bytes())
        }
        _ => return Ok(RespValue::Array(Vec::new())),
    };

    Ok(RespValue::Array(vec![
        RespValue::BulkString(name.as_bytes().to_vec()),
        RespValue::BulkString(value),
    ]))
}

async fn wait(
    args: CommandArgs,
    state: &ServerState,
    target_offset: u64,
) -> Result<RespValue, CommandError> {
    let (count, duration) = parse_wait_args(args)?;
    let getack = Bytes::from_static(b"*3\r\n$8\r\nREPLCONF\r\n$6\r\nGETACK\r\n$1\r\n*\r\n");

    // If we restarted the timer after every ACK, WAIT could take longer
    // than the client asked for.
    let deadline = duration.map(|duration| tokio::time::Instant::now() + duration);

    {
        let replication = state.replication.lock().unwrap();

        let acknowledged = replication.acknowledged_count(target_offset);

        if acknowledged >= count {
            return Ok(RespValue::Integer(acknowledged as i64));
        }
    }

    // GETACK adds bytes to the replication stream. Keep the client's
    // target at the end of its last write.
    replication::propagate(state, getack);

    loop {
        // What if an ACK comes in right after we check the count? Create the
        // future first so we still get that notification when we call await.
        let notified = state.replication_notify.notified();

        let acknowledged = state
            .replication
            .lock()
            .unwrap()
            .acknowledged_count(target_offset);

        if acknowledged >= count {
            return Ok(RespValue::Integer(acknowledged as i64));
        }

        match deadline {
            Some(deadline) => {
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    let acknowledged = state
                        .replication
                        .lock()
                        .unwrap()
                        .acknowledged_count(target_offset);

                    return Ok(RespValue::Integer(acknowledged as i64));
                }
            }
            None => notified.await,
        }
    }
}

fn psync(_args: CommandArgs, state: &ServerState) -> Result<RespValue, CommandError> {
    // TODO: Check the PSYNC arguments before starting a full sync.
    let replication_info = state.replication.lock().unwrap();

    let info = format!(
        "FULLRESYNC {} {}",
        replication_info.replication_id, replication_info.offset
    )
    .into_bytes();

    Ok(RespValue::SimpleString(info))
}

fn replconf(args: CommandArgs, state: &ServerState) -> Result<CommandResponse, CommandError> {
    if let [
        RespValue::BulkString(subcommand),
        RespValue::BulkString(arg),
    ] = args.as_slice()
        && subcommand.eq_ignore_ascii_case(b"GETACK")
        && arg == b"*"
    {
        let offset = state.replication.lock().unwrap().offset;

        return Ok(CommandResponse::ReplicationAck(RespValue::Array(vec![
            RespValue::BulkString(b"REPLCONF".to_vec()),
            RespValue::BulkString(b"ACK".to_vec()),
            RespValue::BulkString(offset.to_string().into_bytes()),
        ])));
    }

    Ok(CommandResponse::Reply(RespValue::SimpleString(
        b"OK".to_vec(),
    )))
}

fn info(args: CommandArgs, state: &ServerState) -> Result<RespValue, CommandError> {
    if args.as_slice().is_empty() {
        // TODO: Handle INFO without section names.
        return Err(CommandError::WrongNumberOfArguments);
    }

    let mut replication_requested = false;

    for arg in args {
        let RespValue::BulkString(section) = arg else {
            return Err(CommandError::WrongType);
        };

        replication_requested |= section.eq_ignore_ascii_case(b"replication");
    }

    if replication_requested {
        match &state.config.replicaof {
            Some(_) => Ok(RespValue::BulkString(b"role:slave".to_vec())),
            None => {
                let replication_info = state.replication.lock().unwrap();

                let info = format!(
                    "role:master\r\nmaster_repl_offset:{}\r\nmaster_replid:{}",
                    replication_info.offset, replication_info.replication_id
                )
                .into_bytes();

                Ok(RespValue::BulkString(info))
            }
        }
    } else {
        Err(CommandError::UnsupportedCommand)
    }
}

pub(crate) fn clear_watch_state(db: &mut Database, client: &mut ClientState) {
    for key in &client.watched_keys {
        db.unregister_watcher(key, client.id);
    }

    client.watched_keys.clear();

    client.dirty.store(false, Ordering::Relaxed);
}

// EXEC clears the watches before it runs queued commands. A queued
// UNWATCH only needs to check its arguments and return OK.
fn unwatch_in_transaction(mut args: CommandArgs) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn unwatch(
    mut args: CommandArgs,
    db: &mut Database,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    clear_watch_state(db, client);

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn watch(
    mut args: CommandArgs,
    store: &Mutex<Database>,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let Some(RespValue::BulkString(key)) = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if client.transaction.is_some() {
        return Err(CommandError::WatchInsideMulti);
    };

    let mut keys = vec![key];
    for arg in args {
        let RespValue::BulkString(key) = arg else {
            return Err(CommandError::WrongNumberOfArguments);
        };

        keys.push(key);
    }

    let mut db = store.lock().unwrap();
    for key in keys {
        db.remove_if_expired(&key);
        client.watched_keys.insert(key.clone());

        let dirty = Arc::clone(&client.dirty);
        db.register_watcher(key, client.id, dirty);
    }

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn discard(
    mut args: CommandArgs,
    db: &mut Database,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if client.transaction.is_none() {
        return Err(CommandError::DiscardWithoutMulti);
    };

    client.transaction = None;
    clear_watch_state(db, client);

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn exec(
    mut args: CommandArgs,
    state: &ServerState,
    client: &mut ClientState,
) -> Result<RespValue, CommandError> {
    if args.next().is_some() {
        return Err(CommandError::WrongNumberOfArguments);
    }

    let Some(queue) = client.transaction.take() else {
        return Err(CommandError::ExecWithoutMulti);
    };

    let mut replies = Vec::with_capacity(queue.len());

    // Hold one lock from the WATCH check through the last queued command.
    // This prevents another client from changing the data between commands.
    let mut db = state.db.lock().unwrap();

    // A watched key can expire even if no client reads it before EXEC.
    for key in &client.watched_keys {
        db.remove_if_expired(key);
    }

    let dirty = client.dirty.load(Ordering::Relaxed);

    clear_watch_state(&mut db, client);

    if dirty {
        return Ok(RespValue::NullArray);
    }

    for command in queue {
        let reply = match dispatch_command(command, state, &mut db, client) {
            Ok(reply) => reply,
            Err(error) => error.into_reply(),
        };

        replies.push(reply);
    }

    db.flush_pending_waiters();

    Ok(RespValue::Array(replies))
}

fn multi(mut args: CommandArgs, transaction: &mut Transaction) -> Result<RespValue, CommandError> {
    let None = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    if transaction.is_some() {
        // TODO: Return a specific error for a second MULTI in the same transaction.
        return Err(CommandError::UnsupportedCommand);
    };

    *transaction = Some(Vec::new());

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn incr(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let value = db.incr(&key)?;

    Ok(RespValue::Integer(value))
}

fn parse_wait_args(mut args: CommandArgs) -> Result<(usize, Option<Duration>), CommandError> {
    let (Some(RespValue::BulkString(count)), Some(RespValue::BulkString(millis)), None) =
        (args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let count = std::str::from_utf8(&count)
        .map_err(|_| CommandError::InvalidUtf8)?
        .parse::<usize>()
        .map_err(|_| CommandError::InvalidInteger)?;
    let millis = std::str::from_utf8(&millis)
        .map_err(|_| CommandError::InvalidUtf8)?
        .parse::<u64>()
        .map_err(|_| CommandError::InvalidTimeout)?;

    let duration = (millis != 0).then(|| Duration::from_millis(millis));
    Ok((count, duration))
}

fn parse_blpop_args(mut args: CommandArgs) -> Result<(Vec<u8>, Option<Duration>), CommandError> {
    let (Some(RespValue::BulkString(key)), Some(RespValue::BulkString(seconds)), None) =
        (args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let seconds = std::str::from_utf8(&seconds)
        .map_err(|_| CommandError::InvalidUtf8)?
        .parse::<f64>()
        .map_err(|_| CommandError::InvalidTimeout)?;

    let duration = if seconds == 0.0 {
        None
    } else {
        Some(Duration::try_from_secs_f64(seconds).map_err(|_| CommandError::InvalidTimeout)?)
    };

    Ok((key, duration))
}

// EXEC holds the database lock. If BLPOP waited here, how would another
// client get the lock to push an item?
fn blpop_nowait(args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (key, _) = parse_blpop_args(args)?;

    if let Some(mut items) = db.pop_front(&key, 1)?
        && let Some(item) = items.pop()
    {
        return Ok(RespValue::Array(vec![
            RespValue::BulkString(key),
            RespValue::BulkString(item),
        ]));
    }

    Ok(RespValue::NullArray)
}

async fn blpop(args: CommandArgs, store: &Mutex<Database>) -> Result<RespValue, CommandError> {
    let (key, duration) = parse_blpop_args(args)?;

    let mut receiver = {
        // Check the list and register the waiter under the same lock. Otherwise,
        // a push could arrive between these steps and leave the client waiting.
        let mut db = store.lock().unwrap();

        if let Some(mut items) = db.pop_front(&key, 1)?
            && let Some(item) = items.pop()
        {
            return Ok(RespValue::Array(vec![
                RespValue::BulkString(key),
                RespValue::BulkString(item),
            ]));
        }

        // The next push can send an item to this client through the channel.
        let (tx, rx) = oneshot::channel();

        db.register_waiter(key.clone(), tx);

        rx
    };

    // The lock is now free. Another client can push an item while we wait.
    // A timeout returns a null array. A closed channel returns an error.
    let item = match duration {
        Some(duration) => match timeout(duration, &mut receiver).await {
            Ok(Ok(item)) => item,
            Ok(Err(_)) => return Err(CommandError::ChannelClosed),
            Err(_) => {
                // A push can send an item just as BLPOP times out. Take the lock and
                // close the receiver so no more sends can succeed. Then check if we
                // already got the item.
                let mut db = store.lock().unwrap();

                receiver.close();
                db.prune_closed_waiters(&key);

                match receiver.try_recv() {
                    Ok(item) => item,
                    Err(_) => return Ok(RespValue::NullArray),
                }
            }
        },
        None => receiver.await.map_err(|_| CommandError::ChannelClosed)?,
    };

    Ok(RespValue::Array(vec![
        RespValue::BulkString(key),
        RespValue::BulkString(item),
    ]))
}

fn lpop(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let Some(RespValue::BulkString(key)) = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let count = match (args.next(), args.next()) {
        (None, None) => None,
        (Some(RespValue::BulkString(count)), None) => {
            let Ok(count_text) = std::str::from_utf8(&count) else {
                return Err(CommandError::InvalidUtf8);
            };
            let Ok(count) = count_text.parse::<usize>() else {
                return Err(CommandError::InvalidInteger);
            };
            Some(count)
        }
        _ => return Err(CommandError::WrongNumberOfArguments),
    };

    let Some(mut items) = db.pop_front(&key, count.unwrap_or(1))? else {
        return if count.is_some() {
            Ok(RespValue::NullArray)
        } else {
            Ok(RespValue::NullBulkString)
        };
    };

    let reply = if count.is_some() {
        RespValue::Array(items.into_iter().map(RespValue::BulkString).collect())
    } else {
        match items.pop() {
            Some(item) => RespValue::BulkString(item),
            None => RespValue::NullBulkString,
        }
    };

    Ok(reply)
}

fn llen(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let len = db.list_len(&key)?;
    Ok(RespValue::Integer(len as i64))
}

fn push_list(
    mut args: CommandArgs,
    db: &mut Database,
    end: ListEnd,
) -> Result<RespValue, CommandError> {
    let Some(RespValue::BulkString(key)) = args.next() else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let mut items = Vec::new();
    for arg in args {
        let RespValue::BulkString(value) = arg else {
            return Err(CommandError::WrongNumberOfArguments);
        };
        items.push(value);
    }

    if items.is_empty() {
        return Err(CommandError::WrongNumberOfArguments);
    }

    let len = db.push_list(key.clone(), items, end)?;

    Ok(RespValue::Integer(len as i64))
}

fn lrange(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (
        Some(RespValue::BulkString(list_key)),
        Some(RespValue::BulkString(start)),
        Some(RespValue::BulkString(stop)),
        None,
    ) = (args.next(), args.next(), args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let (Ok(start_str), Ok(stop_str)) = (std::str::from_utf8(&start), std::str::from_utf8(&stop))
    else {
        return Err(CommandError::InvalidUtf8);
    };

    let (Ok(start), Ok(stop)) = (start_str.parse::<isize>(), stop_str.parse::<isize>()) else {
        return Err(CommandError::InvalidInteger);
    };

    let items = db.list_range(&list_key, start, stop)?;
    Ok(RespValue::Array(
        items.into_iter().map(RespValue::BulkString).collect(),
    ))
}

fn set(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), Some(RespValue::BulkString(value))) =
        (args.next(), args.next())
    else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let expiry_bytes = match args.next() {
        None => None,
        Some(RespValue::BulkString(option)) if option.eq_ignore_ascii_case(b"PX") => {
            let (Some(RespValue::BulkString(millis)), None) = (args.next(), args.next()) else {
                return Err(CommandError::WrongNumberOfArguments);
            };
            Some(millis)
        }
        _ => return Err(CommandError::WrongNumberOfArguments),
    };

    let expires_at = match expiry_bytes {
        None => None,
        Some(bytes) => {
            let deadline = std::str::from_utf8(&bytes)
                .ok()
                .and_then(|text| text.parse::<u64>().ok())
                .filter(|&millis| millis > 0)
                .and_then(|millis| Instant::now().checked_add(Duration::from_millis(millis)));

            let Some(deadline) = deadline else {
                return Err(CommandError::InvalidExpireTime);
            };

            Some(deadline)
        }
    };

    db.set_string(key, value, expires_at);

    Ok(RespValue::SimpleString(b"OK".to_vec()))
}

fn get(mut args: CommandArgs, db: &mut Database) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(key)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    let value = db.get_string(&key)?;
    Ok(match value {
        Some(bytes) => RespValue::BulkString(bytes),
        None => RespValue::NullBulkString,
    })
}

fn echo(mut args: CommandArgs) -> Result<RespValue, CommandError> {
    let (Some(RespValue::BulkString(argument)), None) = (args.next(), args.next()) else {
        return Err(CommandError::WrongNumberOfArguments);
    };

    Ok(RespValue::BulkString(argument))
}

fn ping(mut args: CommandArgs) -> Result<RespValue, CommandError> {
    if args.next().is_none() {
        Ok(RespValue::SimpleString(b"PONG".to_vec()))
    } else {
        Err(CommandError::WrongNumberOfArguments)
    }
}

#[cfg(test)]
mod tests {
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
        let connection = tokio::spawn(async move {
            crate::handle_connection(server_socket, &connection_state).await
        });

        let psync = RespValue::Array(vec![bulk(b"PSYNC"), bulk(b"?"), bulk(b"-1")]);
        socket.write_all(&psync.encode()).await.unwrap();

        let snapshot = include_bytes!("../empty.rdb");
        let mut expected = format!(
            "+FULLRESYNC test-replication-id 0\r\n${}\r\n",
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
        let connection = tokio::spawn(async move {
            crate::handle_connection(server_socket, &connection_state).await
        });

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
        state.db.lock().unwrap().set_string(
            b"expired".to_vec(),
            b"old".to_vec(),
            Some(Instant::now()),
        );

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
}
