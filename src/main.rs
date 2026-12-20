use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use anyhow::Context;
use bytes::Bytes;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};

use crate::commands::{ClientState, CommandResponse, clear_watch_state};
use crate::config::Config;
use crate::db::Database;
use crate::replication::handshake;
use crate::resp::{HandlerError, RespHandler};

mod aof;
mod commands;
mod config;
mod db;
mod replication;
mod resp;

struct Replica {
    sender: mpsc::UnboundedSender<Bytes>,
    acknowledged_offset: Arc<AtomicU64>,
}

struct ReplicationState {
    replication_id: String,
    offset: u64,
    replicas: Vec<Replica>,
}

impl ReplicationState {
    fn acknowledged_count(&self, target_offset: u64) -> usize {
        self.replicas
            .iter()
            .filter(|r| {
                !r.sender.is_closed()
                    && r.acknowledged_offset.load(Ordering::Relaxed) >= target_offset
            })
            .count()
    }
}

struct ServerState {
    db: Mutex<Database>,
    config: Config,
    replication: Mutex<ReplicationState>,
    replication_notify: Notify,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let config = Config::from_args(std::env::args_os().skip(1))?;

    // Each server has its own state. All tasks on that server share the state.
    let state = Arc::new(ServerState {
        db: Mutex::new(Database::new()),
        config,
        replication_notify: Notify::new(),
        replication: Mutex::new(ReplicationState {
            replication_id: "8371b4fb1155b71f4a04d3e1bc3e18c4a990aeeb".to_string(),
            offset: 0,
            replicas: Vec::new(),
        }),
    });

    if state.config.appendonly {
        // Attach the file after replay so we don't append the same commands again.
        let file = aof::open_aof(&state)?;
        state.db.lock().unwrap().attach_aof(file);
    }

    let address = SocketAddr::from(([127, 0, 0, 1], state.config.port));
    let listener = TcpListener::bind(address)
        .await
        .with_context(|| format!("failed to listen on {address}"))?;

    // If this server is a replica, connect to the master first.
    // The replica reads the RDB file from the master.
    if let Some(master) = &state.config.replicaof {
        let (mut handler, offset) = handshake(master, state.config.port).await?;

        // Initialize this replica's offset
        state.replication.lock().unwrap().offset = offset;

        // The master_loop task reads commands from the master.
        // The main task can then accept client connections.
        // Cloning the Arc lets both tasks use the same database.
        let state = Arc::clone(&state);

        tokio::spawn(async move {
            if let Err(err) = replication::master_loop(&mut handler, &state).await {
                eprintln!("master connection error: {err}");
            }
        });
    };

    // Both the master and its replicas can accept client connections.
    loop {
        let (socket, _) = listener
            .accept()
            .await
            .context("failed to accept a connection")?;

        // Start one task for each connection. Each task shares the server state.
        let state = Arc::clone(&state);

        tokio::spawn(async move {
            if let Err(err) = handle_connection(socket, &state).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

async fn handle_connection(stream: TcpStream, state: &ServerState) -> Result<(), HandlerError> {
    stream.set_nodelay(true)?;

    let mut handler = RespHandler::new(stream);
    let mut client = ClientState::new();

    let result = connection_loop(&mut client, state, &mut handler).await;

    // Stop watching keys for this client if the client disconnects
    // or the connection fails.
    clear_watch_state(&mut state.db.lock().unwrap(), &mut client);

    result
}

async fn connection_loop(
    client: &mut ClientState,
    state: &ServerState,
    handler: &mut RespHandler,
) -> Result<(), HandlerError> {
    // Read one request at a time from this client.
    while let Some(frame) = handler.read_frame().await? {
        match commands::command_reply(frame, state, client).await {
            // Send the reply to the client that sent the request.
            Ok(CommandResponse::Reply(reply)) => handler.write_frame(&reply.encode()).await?,

            // The replica sent PSYNC to request a copy of the master's data.
            Ok(CommandResponse::FullResync(reply)) => {
                // We're on the master here. Each replica gets its own tx and rx.
                // Both stay on the master.
                let (tx, rx) = mpsc::unbounded_channel();

                let replica = Replica {
                    sender: tx,
                    acknowledged_offset: Arc::new(AtomicU64::new(0)),
                };

                // Why clone the Arc? We move replica into the list below, but
                // replica_loop still needs to update the same number that WAIT reads.
                let acknowledged_offset = Arc::clone(&replica.acknowledged_offset);

                // Save tx before sending the RDB file. This lets propagate() add
                // commands to the queue while the master sends the file.
                state.replication.lock().unwrap().replicas.push(replica);

                // Send FULLRESYNC <id> <offset>. For now, the master sends
                // an empty RDB file after this reply.
                handler.write_frame(&reply.encode()).await?;
                replication::send_rdb(handler).await?;

                // This rx goes with this TCP connection. That's how we know which
                // replica to send the bytes to. ACKs come back over the same socket.
                return replication::replica_loop(
                    handler,
                    rx,
                    &acknowledged_offset,
                    &state.replication_notify,
                )
                .await;
            }

            // Reply to GETACK with the number of bytes this server has processed.
            Ok(CommandResponse::ReplicationAck(reply)) => {
                handler.write_frame(&reply.encode()).await?
            }

            // Send the error to the client. Then read the next request.
            Err(error) => handler.write_frame(&error.into_reply().encode()).await?,
        }
    }

    Ok(())
}
