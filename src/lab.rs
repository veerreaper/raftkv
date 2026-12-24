//! Stateless, loopback-only UI for the in-memory simulator.
use crate::{Role, simulation::Cluster, visual::snapshot};
use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    time::Duration,
};

fn replay(path: &str) -> Result<String, String> {
    let mut c = Cluster::new(5);
    let mut cut = None;
    let mut frames = vec![snapshot(&c, "Select a node and start an election")];
    if path.len() > 383 {
        return Err("Reset after 128 steps".into());
    }
    for op in path.split(',').filter(|s| !s.is_empty()) {
        let [action, n] = op.as_bytes() else {
            return Err("Bad action".into());
        };
        if !(b'0'..=b'4').contains(n) {
            return Err("Bad node".into());
        }
        let i = usize::from(*n - b'0');
        let mut send = false;
        let label =
            match action {
                b'e' if c.is_alive(i) => {
                    c.campaign(i);
                    send = true;
                    "Election"
                }
                b'w' => {
                    c.propose(i, vec![1])?;
                    "Proposed a write"
                }
                b'r' if c.is_alive(i) && c.nodes[i].role == Role::Leader => {
                    c.replicate(i);
                    send = true;
                    "Replication round"
                }
                b'x' => {
                    c.crash(i);
                    "Stopped"
                }
                b's' => {
                    if !c.is_alive(i) {
                        c.restart(i)
                    }
                    "Started"
                }
                b'p' => {
                    c.partition(&[i]);
                    cut = Some(i);
                    "Isolated"
                }
                b'h' => {
                    c.heal();
                    cut = None;
                    "Healed network"
                }
                _ => return Err(
                    "Select a live node for elections and a live leader for writes or replication"
                        .into(),
                ),
            };
        c.check_safety()?;
        let mut frame = snapshot(&c, &format!("{label} · N{i}"));
        frame.pop();
        let source = if send {
            i.to_string()
        } else {
            "null".to_owned()
        };
        let isolated = cut.map_or_else(|| "null".into(), |v| v.to_string());
        frame.push_str(&format!(",\"source\":{source},\"isolated\":{isolated}}}"));
        frames.push(frame)
    }
    Ok(format!("[{}]", frames.join(",")))
}
fn respond(mut stream: TcpStream) -> io::Result<()> {
    stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    stream.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut request = String::new();
    let mut r = BufReader::new((&stream).take(8192));
    while !request.ends_with("\r\n\r\n") {
        if r.read_line(&mut request)? == 0 {
            return Ok(());
        }
    }
    if !request
        .lines()
        .any(|l| l.eq_ignore_ascii_case("host: 127.0.0.1:7879"))
    {
        return Ok(());
    }
    let path = request
        .lines()
        .next()
        .and_then(|l| l.strip_prefix("GET "))
        .and_then(|l| l.strip_suffix(" HTTP/1.1"))
        .unwrap_or("");
    let (status, mime, body) = if path == "/" {
        (
            200,
            "text/html",
            include_str!("../web/replay.html")
                .replace("__FRAMES__", &replay("").unwrap())
                .replace("<!--LAB-->", include_str!("../web/lab.html")),
        )
    } else if let Some(actions) = path.strip_prefix("/simulate/") {
        match replay(actions) {
            Ok(data) => (200, "application/json", data),
            Err(err) => (400, "text/plain", err),
        }
    } else {
        (404, "text/plain", "Not found".into())
    };
    write!(
        stream,
        "HTTP/1.1 {status} Response\r\nConnection: close\r\nContent-Type: {mime}; charset=utf-8\r\nX-Frame-Options: DENY\r\nCache-Control: no-store\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}
pub fn serve() -> io::Result<()> {
    let listener = TcpListener::bind("127.0.0.1:7879")?;
    println!("RaftKV lab http://127.0.0.1:7879");
    for stream in listener.incoming() {
        if let Err(e) = respond(stream?) {
            eprintln!("{e}")
        }
    }
    Ok(())
}
#[test]
fn interactive_failover() {
    let path = "e0,w0,r0,r0,p0,e1,w1,r1,r1,x0,h1,s0,r1,r1";
    let result = replay(path).unwrap();
    assert_eq!(result, replay(path).unwrap());
    assert!(result.contains("\"commit\":2"));
    assert!(result.contains("\"isolated\":0"));
    assert!(replay("e9").is_err());
    assert!(replay("x0,w0").is_err());
    assert!(replay(&"e0,".repeat(200)).is_err())
}
