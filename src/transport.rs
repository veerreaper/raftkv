//! RPC transport boundary. TCP is currently restricted to loopback development use.
use crate::{
    Reply,
    durable::DurableNode,
    wire::{Message, read_frame, write_frame},
};
use std::{
    collections::BTreeMap,
    io,
    net::{SocketAddr, TcpListener, TcpStream},
    time::Duration,
};

pub trait Transport {
    fn exchange(&mut self, peer: u64, request: &Message) -> io::Result<Reply>;
}

pub struct TcpTransport {
    peers: BTreeMap<u64, SocketAddr>,
    timeout: Duration,
}

impl TcpTransport {
    pub fn new(peers: BTreeMap<u64, SocketAddr>, timeout: Duration) -> io::Result<Self> {
        if timeout.is_zero() || peers.values().any(|address| !address.ip().is_loopback()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "positive timeout and loopback peers required",
            ));
        }
        Ok(Self { peers, timeout })
    }
}
impl Transport for TcpTransport {
    fn exchange(&mut self, peer: u64, request: &Message) -> io::Result<Reply> {
        let address = self
            .peers
            .get(&peer)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown peer"))?;
        let mut stream = TcpStream::connect_timeout(address, self.timeout)?;
        configure(&stream, self.timeout)?;
        write_frame(&mut stream, request)?;
        match read_frame(&mut stream)? {
            Message::Response(reply) => Ok(reply),
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "expected RPC response",
            )),
        }
    }
}

fn configure(stream: &TcpStream, timeout: Duration) -> io::Result<()> {
    stream.set_read_timeout(Some(timeout))?;
    stream.set_write_timeout(Some(timeout))?;
    stream.set_nodelay(true)
}

/// Dispatches through the durable boundary. Caller owns the node exclusively.
pub fn dispatch(node: &mut DurableNode, message: Message) -> io::Result<Reply> {
    match message {
        Message::Snapshot { term, data } => node.install_snapshot(term, &data),
        Message::Vote(request) => node.request_vote(&request),
        Message::Append(request) => node.append_entries(&request),
        Message::Response(_) => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected response",
        )),
    }
}

pub fn bind(address: SocketAddr) -> io::Result<TcpListener> {
    if !address.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "development RPC only binds loopback",
        ));
    }
    TcpListener::bind(address)
}

/// Handle exactly one connection. The runtime controls acceptance and shutdown.
pub fn serve_connection(
    node: &mut DurableNode,
    mut stream: TcpStream,
    timeout: Duration,
) -> io::Result<()> {
    if !stream.peer_addr()?.ip().is_loopback() || timeout.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "invalid development connection",
        ));
    }
    configure(&stream, timeout)?;
    let request = read_frame(&mut stream)?;
    let reply = dispatch(node, request)?;
    write_frame(&mut stream, &Message::Response(reply))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::VoteRequest;
    #[test]
    fn tcp_acknowledged_vote_is_durable() {
        let path = std::env::temp_dir().join(format!("raftkv-tcp-durable-{}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut node = DurableNode::open(&path, 2, [1, 2, 3]).unwrap();
        let listener = bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let address = listener.local_addr().unwrap();
        let thread = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            serve_connection(&mut node, stream, Duration::from_secs(3)).unwrap();
        });
        let mut transport =
            TcpTransport::new(BTreeMap::from([(2, address)]), Duration::from_secs(3)).unwrap();
        let reply = transport
            .exchange(
                2,
                &Message::Vote(VoteRequest {
                    term: 5,
                    candidate: 1,
                    last_index: 0,
                    last_term: 0,
                }),
            )
            .unwrap();
        assert!(reply.accepted);
        thread.join().unwrap();
        {
            let mut recovered = DurableNode::open(&path, 2, [1, 2, 3]).unwrap();
            assert_eq!(recovered.state().voted_for, Some(1));
            assert!(
                !recovered
                    .request_vote(&VoteRequest {
                        term: 5,
                        candidate: 3,
                        last_index: 0,
                        last_term: 0
                    })
                    .unwrap()
                    .accepted
            );
        }
        std::fs::remove_file(path).unwrap();
    }
    #[test]
    fn unauthenticated_transport_is_not_exposed_externally() {
        assert!(bind("0.0.0.0:0".parse().unwrap()).is_err());
        assert!(
            TcpTransport::new(
                BTreeMap::from([(1, "192.0.2.1:9000".parse().unwrap())]),
                Duration::from_secs(1)
            )
            .is_err()
        );
    }
}
