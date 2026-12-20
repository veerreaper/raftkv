//! Single-threaded local development runtime. Slow peers can delay the event loop.
use crate::{
    durable::DurableNode,
    engine::Engine,
    timer::{Config, Timer},
    transport::{TcpTransport, Transport, bind},
    wire::{Message, read_frame, write_frame},
};
use std::{
    collections::BTreeMap,
    io,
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
                    let request = match read_frame(&mut stream) {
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
        if engine.node.state().role != previous_role || engine.node.state().term != previous_term {
            previous_role = engine.node.state().role.clone();
            previous_term = engine.node.state().term;
            println!("node={id} term={previous_term} role={previous_role:?}");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    Ok(())
}
