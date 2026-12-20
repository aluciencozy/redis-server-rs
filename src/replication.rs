use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::net::TcpStream;
use tokio::sync::{Notify, mpsc};

use crate::resp::{HandlerError, RespHandler};
use crate::{ClientState, CommandResponse, ServerState, commands};
use crate::{config::MasterAddress, resp::RespValue};

// This runs on the replica. Keep the same connection for the handshake,
// the RDB file, and all commands that follow.
pub(super) async fn handshake(
    master: &MasterAddress,
    port: u16,
) -> anyhow::Result<(RespHandler, u64)> {
    let stream = TcpStream::connect((master.host.as_str(), master.port)).await?;
    stream.set_nodelay(true)?;

    let mut handler = RespHandler::new(stream);

    let ping = RespValue::Array(vec![RespValue::BulkString(b"PING".to_vec())]);

    handler.write_frame(&ping.encode()).await?;

    let response = handler.read_frame().await?.map(|frame| frame.value);

    if response != Some(RespValue::SimpleString(b"PONG".to_vec())) {
        anyhow::bail!("Expected PONG, received {response:?}");
    }

    // Tell the master which port this replica listens on. The master
    // sends writes over the connection that the replica already opened.
    let listening_port = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"listening-port".to_vec()),
        RespValue::BulkString(port.to_string().into_bytes()),
    ]);

    handler.write_frame(&listening_port.encode()).await?;

    let response = handler.read_frame().await?.map(|frame| frame.value);

    if response != Some(RespValue::SimpleString(b"OK".to_vec())) {
        anyhow::bail!("Expected OK after REPLCONF listening-port, received {response:?}");
    }

    let replica_capabilities = RespValue::Array(vec![
        RespValue::BulkString(b"REPLCONF".to_vec()),
        RespValue::BulkString(b"capa".to_vec()),
        RespValue::BulkString(b"psync2".to_vec()),
    ]);

    handler.write_frame(&replica_capabilities.encode()).await?;

    let response = handler.read_frame().await?.map(|frame| frame.value);

    if response != Some(RespValue::SimpleString(b"OK".to_vec())) {
        anyhow::bail!("Expected OK after REPLCONF capa, received {response:?}");
    }

    // The replica has no saved position. PSYNC ? -1 requests a full copy.
    let psync = RespValue::Array(vec![
        RespValue::BulkString(b"PSYNC".to_vec()),
        RespValue::BulkString(b"?".to_vec()),
        RespValue::BulkString(b"-1".to_vec()),
    ]);

    handler.write_frame(&psync.encode()).await?;

    let Some(RespValue::SimpleString(response)) =
        handler.read_frame().await?.map(|frame| frame.value)
    else {
        anyhow::bail!("Expected FULLRESYNC <replication_id> <offset> after PSYNC ? -1");
    };

    let mut parts = std::str::from_utf8(&response)?.split_ascii_whitespace();

    let offset: u64 = match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("FULLRESYNC"), Some(_), Some(offset), None) => offset.parse()?,
        _ => anyhow::bail!("Expected FULLRESYNC <replication_id> <offset>"),
    };

    handler.read_rdb().await?;

    Ok((handler, offset))
}

// The master sends the length and then the file. The next command
// starts immediately after the last byte of the file.
pub(super) async fn send_rdb(handler: &mut RespHandler) -> std::io::Result<()> {
    let contents = include_bytes!("../empty.rdb");

    let header = format!("${}\r\n", contents.len());

    handler.write_frame(header.as_bytes()).await?;
    handler.write_frame(contents).await?;

    Ok(())
}

// The master runs one copy of this loop for each connected replica.
pub(super) async fn replica_loop(
    handler: &mut RespHandler,
    mut rx: mpsc::UnboundedReceiver<Bytes>,
    acknowledged_offset: &AtomicU64,
    replication_notify: &Notify,
) -> Result<(), HandlerError> {
    loop {
        // A replica doesn't reply to every SET. If we waited for a reply
        // after each write, we could get stuck here with more writes in rx.
        tokio::select! {
            message = rx.recv() => {
                let Some(message) = message else {
                    return Ok(());
                };

                handler.write_frame(&message).await?;
            },

            frame = handler.read_frame() => {
                let Some(frame) = frame? else {
                    return Ok(());
                };

                // The replica may already be further ahead. This is the most
                // it has confirmed so far. Update the count before waking WAIT.
                if let Some(offset) = parse_ack(frame.value) {
                    acknowledged_offset.fetch_max(offset, Ordering::Relaxed);
                    replication_notify.notify_waiters();
                }
            },
        }
    }
}

fn parse_ack(value: RespValue) -> Option<u64> {
    let RespValue::Array(items) = value else {
        return None;
    };

    let [
        RespValue::BulkString(command),
        RespValue::BulkString(subcommand),
        RespValue::BulkString(offset),
    ] = items.as_slice()
    else {
        return None;
    };

    if !command.eq_ignore_ascii_case(b"REPLCONF") || !subcommand.eq_ignore_ascii_case(b"ACK") {
        return None;
    }

    std::str::from_utf8(offset).ok()?.parse().ok()
}

// This loop runs on the replica. Apply commands to its local database.
// Only an ACK goes back to the master.
pub(super) async fn master_loop(
    handler: &mut RespHandler,
    state: &ServerState,
) -> anyhow::Result<()> {
    let mut client = ClientState::new();

    while let Some(frame) = handler.read_frame().await? {
        let frame_len = frame.raw.len() as u64;
        let response = commands::command_reply(frame, state, &mut client).await?;

        if let CommandResponse::ReplicationAck(reply) = response {
            handler.write_frame(&reply.encode()).await?;
        }

        // Say we've processed 31 bytes. We send ACK 31 first, then count
        // GETACK itself. So the next ACK includes those extra 37 bytes.
        state.replication.lock().unwrap().offset += frame_len;
    }

    Ok(())
}

pub(super) fn propagate(state: &ServerState, raw: Bytes) -> u64 {
    let mut replication = state.replication.lock().unwrap();

    // Each sender puts the same bytes in a separate queue. Cloning Bytes
    // shares the data. Remove a sender if its receiver has closed.
    replication
        .replicas
        .retain(|replica| replica.sender.send(raw.clone()).is_ok());

    replication.offset += raw.len() as u64;

    replication.offset
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt;
    use tokio::net::TcpListener;
    use tokio::time::{Duration, timeout};

    #[tokio::test]
    async fn replica_loop_keeps_the_highest_acknowledged_offset() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut replica = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let mut handler = RespHandler::new(stream);
        let (_tx, rx) = mpsc::unbounded_channel();
        let offset = AtomicU64::new(0);

        for value in ["31", "invalid", "12"] {
            let ack = format!(
                "*3\r\n$8\r\nREPLCONF\r\n$3\r\nACK\r\n${}\r\n{value}\r\n",
                value.len()
            );
            replica.write_all(ack.as_bytes()).await.unwrap();
        }
        replica.shutdown().await.unwrap();

        let notify = Notify::new();
        let notified = notify.notified();
        timeout(
            Duration::from_secs(1),
            replica_loop(&mut handler, rx, &offset, &notify),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(offset.load(Ordering::Relaxed), 31);
        timeout(Duration::from_secs(1), notified).await.unwrap();
    }
}
