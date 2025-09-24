use std::{env, net::SocketAddr, sync::Arc};
use tokio::{
    io::{self, AsyncBufReadExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, Mutex},
};
use tokio_util::codec::{Framed, LinesCodec};
use futures::{SinkExt, StreamExt};
use uuid::Uuid;

/// Type alias for the sender side used to forward strings to a peer's write task.
type PeerSender = mpsc::UnboundedSender<String>;

#[tokio::main]
async fn main() -> io::Result<()> {
    // Basic CLI usage:
    // cargo run -- 127.0.0.1:7000 127.0.0.1:7001,127.0.0.1:7002
    //
    // arg0 = bind address; arg1 = comma-separated peers to connect to (optional)
    let mut args = env::args().skip(1);
    let bind_addr = args
        .next()
        .unwrap_or_else(|| "127.0.0.1:7000".to_string());
    let peers_arg = args.next();

    let bind_addr: SocketAddr = bind_addr.parse().expect("invalid bind addr");

    // Shared list of peer senders (so we can broadcast). Mutex is fine for this simple example.
    let peers = Arc::new(Mutex::new(Vec::<PeerSender>::new()));

    // Start listener
    let listener = TcpListener::bind(bind_addr).await?;
    println!("Listening on {}", listener.local_addr()?);

    // If user gave peers to connect to, attempt to connect to each.
    if let Some(list) = peers_arg {
        for addr in list.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let addr = addr.to_string();
            let peers_clone = peers.clone();
            tokio::spawn(async move {
                if let Ok(stream) = TcpStream::connect(&addr).await {
                    println!("Connected to initial peer {}", addr);
                    if let Err(e) = handle_connection(stream, peers_clone).await {
                        eprintln!("connection to {} ended: {:?}", addr, e);
                    }
                } else {
                    eprintln!("failed to connect to {}", addr);
                }
            });
        }
    }

    // Task: accept incoming connections
    let peers_for_accept = peers.clone();
    tokio::spawn(async move {
        loop {
            match listener.accept().await {
                Ok((stream, remote)) => {
                    println!("Accepted connection from {}", remote);
                    let peers_clone = peers_for_accept.clone();
                    tokio::spawn(async move {
                        if let Err(e) = handle_connection(stream, peers_clone).await {
                            eprintln!("connection handler error: {:?}", e);
                        }
                    });
                }
                Err(e) => {
                    eprintln!("failed to accept socket; error = {:?}", e);
                }
            }
        }
    });

    // Task: read stdin and broadcast lines to all peers
    let peers_for_input = peers.clone();
    tokio::spawn(async move {
        let mut stdin = tokio::io::BufReader::new(tokio::io::stdin()).lines();
        let my_id = Uuid::new_v4();
        while let Ok(Some(line)) = stdin.next_line().await {
            let message = format!("{}: {}", &my_id.simple(), line);
            broadcast(&message, &peers_for_input).await;
        }
    });

    // Keep main alive indefinitely (or you could add a graceful shutdown signal)
    futures::future::pending::<()>().await;
    Ok(())
}

/// Broadcast a message to all connected peers (removes closed senders).
async fn broadcast(message: &str, peers: &Arc<Mutex<Vec<PeerSender>>>) {
    let mut lock = peers.lock().await;
    let mut i = 0usize;
    while i < lock.len() {
        let sender = &lock[i];
        // If send fails (receiver dropped), remove this peer from list
        if sender.send(message.to_string()).is_err() {
            lock.swap_remove(i);
        } else {
            i += 1;
        }
    }
}

/// Handles a single connection (incoming or outgoing).
/// Splits connection into a framed LinesCodec (text lines).
/// Creates a write task that listens on an mpsc channel for outbound messages.
/// Spawns a read loop here that prints inbound messages.
async fn handle_connection(stream: TcpStream, peers: Arc<Mutex<Vec<PeerSender>>>) -> io::Result<()> {
    let addr = stream.peer_addr()?;
    let framed = Framed::new(stream, LinesCodec::new());

    // Each connection gets its own mpsc channel for outbound messages.
    // The UnboundedSender is stored in the shared peers list so other parts can broadcast.
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();

    // Register this peer's sender so we can broadcast to it.
    {
        let mut lock = peers.lock().await;
        lock.push(tx.clone());
    }

    // Split the framed connection into sink and stream
    let (mut framed_sink, mut framed_stream) = framed.split::<String>();

    // Writer task: pull strings from rx and send them to the framed sink as lines.
    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            // If sending fails, the connection is probably closed; just break.
            if framed_sink.send(msg).await.is_err() {
                break;
            }
        }
    });

    // Read loop (in this async function): pull lines from the framed stream and print them.
    
    while let Some(Ok(line)) = framed_stream.next().await {
        println!("[{}] {}", addr, line);
    }

    // If we reach here, the read loop ended (peer closed or error). Clean up.
    // Dropping tx will cause writer to end as well.
    drop(tx);

    // Wait for writer to finish to avoid leaking background tasks.
    let _ = writer.await;
    println!("Connection {} closed", addr);

    // Also remove any dead senders from the shared list (optional cleanup):
    let mut lock = peers.lock().await;
    lock.retain(|s| !s.is_closed()); // keep only open senders
    Ok(())
}
