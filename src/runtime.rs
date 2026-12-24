//! Single-threaded local development runtime. Slow peers can delay the event loop.
use crate::{
    Role,
    client::{Clients, Completion},
    durable::DurableNode,
    engine::Engine,
    kv::{Command, Outcome},
    timer::{Config, Timer},
    transport::{TcpTransport, Transport, bind},
    wire::{Message, read_frame, write_frame},
};
use std::{
    collections::BTreeMap,
    io::{self, Read, Write},
    net::SocketAddr,
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

pub fn serve(
    id: u64,
    path: impl AsRef<Path>,
    peers: BTreeMap<u64, SocketAddr>,
    stop: &AtomicBool,
) -> io::Result<()> {
    let address = *peers
        .get(&id)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "missing local address"))?;
    let mut transport = TcpTransport::new(peers.clone(), Duration::from_millis(100))?;
    let listener = bind(address)?;
    listener.set_nonblocking(true)?;
    let node = DurableNode::open(path, id, peers.keys().copied())?;
    let timer = Timer::new(
        Config {
            election_min: 1200,
            election_max: 2400,
            heartbeat: 200,
        },
        id.wrapping_add(47),
        0,
    )
    .map_err(io::Error::other)?;
    let mut engine = Engine::new(node, timer, peers.keys().copied().collect());
    let mut clients = Clients::new(64);
    let mut waiting = BTreeMap::new();
    let start = Instant::now();
    let mut previous_role = engine.node.state().role.clone();
    let mut previous_term = engine.node.state().term;
    while !stop.load(Ordering::Relaxed) {
        let now = start.elapsed().as_millis() as u64;
        // Bound inbound admission per iteration so timers continue to run under traffic.
        for _ in 0..8 {
            match listener.accept() {
                Ok((mut stream, peer)) => {
                    if !peer.ip().is_loopback() {
                        continue;
                    }
                    stream.set_read_timeout(Some(Duration::from_millis(100)))?;
                    stream.set_write_timeout(Some(Duration::from_millis(100)))?;
                    let mut header = [0; 4];
                    if stream.read_exact(&mut header).is_err() {
                        continue;
                    }
                    if &header == b"RKC1" {
                        if stream.read_exact(&mut header).is_err() {
                            continue;
                        }
                        let len = u32::from_be_bytes(header) as usize;
                        if len > 256 * 1024 {
                            continue;
                        }
                        let mut data = vec![0; len];
                        if stream.read_exact(&mut data).is_err() {
                            continue;
                        }
                        let Ok(command) = Command::decode(&data) else {
                            let _ = stream.write_all(b"\0\0\0\x07INVALID");
                            continue;
                        };
                        let client = command.client;
                        if engine.node.state().role != Role::Leader || waiting.contains_key(&client)
                        {
                            let _ = stream.write_all(b"\0\0\0\x05RETRY");
                            continue;
                        }
                        match clients.submit(&mut engine.node, command) {
                            Ok(_) => {
                                waiting.insert(client, (stream, Instant::now()));
                            }
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                let _ = stream.write_all(b"\0\0\0\x05RETRY");
                            }
                            Err(e) => return Err(e),
                        }
                        continue;
                    }
                    let request = match read_frame(&mut header.as_slice().chain(&mut stream)) {
                        Ok(request) => request,
                        Err(_) => continue,
                    };
                    if matches!(request, Message::Response(_)) {
                        continue;
                    }
                    // Persistence errors stop the service; never acknowledge them as success.
                    let reply = engine.receive(now, request)?;
                    let _ = write_frame(&mut stream, &Message::Response(reply));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) => return Err(error),
            }
        }
        for (peer, request) in engine.tick(now)? {
            if let Ok(reply) = transport.exchange(peer, &request) {
                engine.response(peer, &request, &reply)?;
            }
        }
        for client in waiting.keys().copied().collect::<Vec<_>>() {
            let result = clients.poll(&engine.node, client)?;
            let response = match result {
                Completion::Pending if waiting[&client].1.elapsed() < Duration::from_secs(4) => {
                    continue;
                }
                Completion::Pending | Completion::RetryUnknown => {
                    clients.abandon(client);
                    "RETRY".to_owned()
                }
                Completion::Committed(outcome) => match outcome {
                    Outcome::Value(None) => "ABSENT".into(),
                    Outcome::Value(Some(value)) => format!("VALUE {value}"),
                    Outcome::Swapped(true) => "SWAPPED".into(),
                    Outcome::Swapped(false) => "UNMATCHED".into(),
                    Outcome::StaleRequest => "STALE".into(),
                    Outcome::ReusedSequence => "CONFLICT".into(),
                },
            };
            if let Some((mut socket, _)) = waiting.remove(&client) {
                let _ = socket
                    .write_all(&(response.len() as u32).to_be_bytes())
                    .and_then(|_| socket.write_all(response.as_bytes()));
            }
        }
        if engine.node.state().role != previous_role || engine.node.state().term != previous_term {
            previous_role = engine.node.state().role.clone();
            previous_term = engine.node.state().term;
            println!("node={id} term={previous_term} role={previous_role:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}
