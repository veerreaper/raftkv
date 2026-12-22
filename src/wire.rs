//! Versioned, length-bounded binary RPC codec. Transport must authenticate peers.
use crate::{AppendRequest, Entry, Reply, VoteRequest};
use std::io::{self, Read, Write};

pub const MAX_FRAME: usize = 8 * 1024 * 1024;
#[derive(Debug, Clone)]
pub enum Message {
    Vote(VoteRequest),
    Append(AppendRequest),
    Response(Reply),
    Snapshot { term: u64, data: Vec<u8> },
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid Raft RPC frame")
}
fn put(out: &mut Vec<u8>, n: u64) {
    out.extend(n.to_le_bytes());
}
fn take<'a>(input: &mut &'a [u8], count: usize) -> io::Result<&'a [u8]> {
    let value = input.get(..count).ok_or_else(invalid)?;
    *input = &input[count..];
    Ok(value)
}
fn number(input: &mut &[u8]) -> io::Result<u64> {
    Ok(u64::from_le_bytes(
        take(input, 8)?.try_into().map_err(|_| invalid())?,
    ))
}
fn index(input: &mut &[u8]) -> io::Result<usize> {
    usize::try_from(number(input)?).map_err(|_| invalid())
}

impl Message {
    pub fn encode(&self) -> io::Result<Vec<u8>> {
        let mut out = b"RK01".to_vec();
        match self {
            Self::Snapshot { term, data } => {
                if data.len().saturating_add(21) > MAX_FRAME {
                    return Err(invalid());
                }
                out.push(3);
                put(&mut out, *term);
                put(&mut out, data.len() as u64);
                out.extend(data);
            }
            Self::Vote(vote) => {
                out.push(0);
                put(&mut out, vote.term);
                put(&mut out, vote.candidate);
                put(&mut out, vote.last_index as u64);
                put(&mut out, vote.last_term);
            }
            Self::Append(append) => {
                out.push(1);
                put(&mut out, append.term);
                put(&mut out, append.previous_index as u64);
                put(&mut out, append.previous_term);
                put(&mut out, append.leader_commit as u64);
                put(&mut out, append.entries.len() as u64);
                for entry in &append.entries {
                    if out
                        .len()
                        .saturating_add(16)
                        .saturating_add(entry.command.len())
                        > MAX_FRAME
                    {
                        return Err(invalid());
                    }
                    put(&mut out, entry.term);
                    put(&mut out, entry.command.len() as u64);
                    out.extend(&entry.command);
                }
            }
            Self::Response(reply) => {
                out.push(2);
                put(&mut out, reply.term);
                out.push(u8::from(reply.accepted));
            }
        }
        Ok(out)
    }
    pub fn decode(mut input: &[u8]) -> io::Result<Self> {
        if input.len() > MAX_FRAME || take(&mut input, 4)? != b"RK01" {
            return Err(invalid());
        }
        let tag = take(&mut input, 1)?[0];
        let term = number(&mut input)?;
        let result = match tag {
            3 => {
                let length = index(&mut input)?;
                Self::Snapshot {
                    term,
                    data: take(&mut input, length)?.to_vec(),
                }
            }
            0 => Self::Vote(VoteRequest {
                term,
                candidate: number(&mut input)?,
                last_index: index(&mut input)?,
                last_term: number(&mut input)?,
            }),
            1 => {
                let previous_index = index(&mut input)?;
                let previous_term = number(&mut input)?;
                let leader_commit = index(&mut input)?;
                let count = index(&mut input)?;
                if count > input.len() / 16 {
                    return Err(invalid());
                }
                let mut entries = Vec::with_capacity(count);
                for _ in 0..count {
                    let entry_term = number(&mut input)?;
                    let length = index(&mut input)?;
                    if entry_term > term {
                        return Err(invalid());
                    }
                    entries.push(Entry {
                        term: entry_term,
                        command: take(&mut input, length)?.to_vec(),
                    });
                }
                if previous_index.checked_add(entries.len()).is_none() {
                    return Err(invalid());
                }
                Self::Append(AppendRequest {
                    term,
                    previous_index,
                    previous_term,
                    leader_commit,
                    entries,
                })
            }
            2 => {
                let flag = take(&mut input, 1)?[0];
                if flag > 1 {
                    return Err(invalid());
                }
                Self::Response(Reply {
                    term,
                    accepted: flag == 1,
                })
            }
            _ => return Err(invalid()),
        };
        if !input.is_empty() {
            return Err(invalid());
        }
        Ok(result)
    }
}

pub fn write_frame(writer: &mut impl Write, message: &Message) -> io::Result<()> {
    let payload = message.encode()?;
    writer.write_all(&(payload.len() as u32).to_be_bytes())?;
    writer.write_all(&payload)?;
    writer.flush()
}
pub fn read_frame(reader: &mut impl Read) -> io::Result<Message> {
    let mut header = [0; 4];
    reader.read_exact(&mut header)?;
    let length = u32::from_be_bytes(header) as usize;
    if !(5..=MAX_FRAME).contains(&length) {
        return Err(invalid());
    }
    let mut payload = vec![0; length];
    reader.read_exact(&mut payload)?;
    Message::decode(&payload)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn rpc_roundtrip_and_every_truncated_prefix() {
        let messages = [
            Message::Snapshot {
                term: 3,
                data: vec![0, 255, 1, 2],
            },
            Message::Vote(VoteRequest {
                term: 3,
                candidate: 9,
                last_index: 7,
                last_term: 2,
            }),
            Message::Append(AppendRequest {
                term: 3,
                previous_index: 1,
                previous_term: 2,
                leader_commit: 1,
                entries: vec![Entry {
                    term: 3,
                    command: vec![0, 255, 4],
                }],
            }),
            Message::Response(Reply {
                term: 3,
                accepted: false,
            }),
        ];
        for message in messages {
            let mut bytes = Vec::new();
            write_frame(&mut bytes, &message).unwrap();
            let decoded = read_frame(&mut bytes.as_slice()).unwrap();
            assert_eq!(message.encode().unwrap(), decoded.encode().unwrap());
            for length in 0..bytes.len() {
                assert!(read_frame(&mut &bytes[..length]).is_err());
            }
        }
    }
    #[test]
    fn oversize_frame_rejected_before_payload_read() {
        let bytes = u32::MAX.to_be_bytes();
        assert_eq!(
            read_frame(&mut bytes.as_slice()).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }
    #[test]
    fn tcp_loopback_roundtrip() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(3)))
                .unwrap();
            let message = read_frame(&mut stream).unwrap();
            write_frame(&mut stream, &message).unwrap();
        });
        let mut stream =
            std::net::TcpStream::connect_timeout(&address, std::time::Duration::from_secs(3))
                .unwrap();
        stream
            .set_read_timeout(Some(std::time::Duration::from_secs(3)))
            .unwrap();
        write_frame(
            &mut stream,
            &Message::Response(Reply {
                term: 8,
                accepted: true,
            }),
        )
        .unwrap();
        assert!(matches!(
            read_frame(&mut stream).unwrap(),
            Message::Response(Reply {
                term: 8,
                accepted: true
            })
        ));
        server.join().unwrap();
    }
}
