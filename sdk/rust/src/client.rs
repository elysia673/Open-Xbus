use crate::{
    handshake, valid_json, valid_name,
    wire::{self, invalid, Frame},
    Reply,
};
use serde_json::json;
use std::io::{self, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

// A fragmented reply must not restart the timeout on each read.
#[derive(Debug)]
struct Socket {
    stream: UnixStream,
    end: Instant,
}
impl Socket {
    fn remaining(&self) -> io::Result<Duration> {
        self.end
            .checked_duration_since(Instant::now())
            .filter(|d| !d.is_zero())
            .ok_or_else(|| io::ErrorKind::TimedOut.into())
    }
}
impl Read for Socket {
    fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.remaining()?))?;
        self.stream.read(b)
    }
}
impl Write for Socket {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.remaining()?))?;
        self.stream.write(b)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

#[derive(Debug)]
struct Session {
    input: BufReader<Socket>,
    seq: u32,
}
#[derive(Debug)]
struct Broker {
    path: String,
    name: String,
    idle: Mutex<Option<Session>>,
}

/// A lazy XBUS client. Clones share one idle connection. Concurrent calls
/// use separate connections, and failed exchanges are never replayed.
#[derive(Clone, Debug)]
pub struct Client {
    broker: Arc<Broker>,
    deadline: Option<Instant>,
}

fn valid_route(s: &str) -> bool {
    (1..=64).contains(&s.len()) && s.bytes().all(|b| b > 0x20 && b != 0x7f)
}

impl Client {
    /// Choose a client name distinct from registered modules.
    pub fn new(path: &str, name: &str) -> Self {
        Self {
            broker: Arc::new(Broker {
                path: path.into(),
                name: name.into(),
                idle: Mutex::new(None),
            }),
            deadline: None,
        }
    }

    pub(crate) fn for_request(&self, ms: u32) -> Self {
        let mut client = self.clone();
        if ms != 0 && ms != u32::MAX {
            client.deadline = Some(Instant::now() + Duration::from_millis(ms.into()));
        }
        client
    }

    /// Open an independent full-duplex stream. The timeout bounds setup only.
    pub fn open_stream(
        &self,
        target: &str,
        op: &str,
        params: &[u8],
        timeout: Duration,
    ) -> io::Result<crate::DuplexStream> {
        if !valid_name(&self.broker.name)
            || !valid_route(target)
            || target.contains('.')
            || !valid_route(op)
            || params.len() > 64000
            || !valid_json(params)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid stream target, operation or parameters",
            ));
        }
        let end = Instant::now() + timeout.min(Duration::from_millis((u32::MAX - 1).into()));
        let end = self.deadline.map_or(end, |d| d.min(end));
        if end <= Instant::now() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let mut socket = BufReader::new(Socket {
            stream: UnixStream::connect(&self.broker.path)?,
            end,
        });
        let feat = handshake(
            &mut socket,
            json!({"xbus":1,"ver":[1,1],"role":"client","name":self.broker.name,"feat":0x120}),
        )?;
        if feat & 0x100 == 0 {
            return Err(invalid("broker lacks stream support"));
        }
        let mut seq = 0;
        let open = Frame {
            kind: crate::stream::OPEN,
            id: 1,
            destination: target.into(),
            op: op.into(),
            body: params.to_vec(),
            timeout_ms: socket.get_ref().remaining()?.as_millis().max(1) as u32,
            ..Default::default()
        };
        open.send(socket.get_mut(), &mut seq)?;
        Frame {
            kind: crate::stream::WINDOW,
            id: 1,
            stream_value: crate::stream::MAX,
            ..Default::default()
        }
        .send(socket.get_mut(), &mut seq)?;
        let ack = Frame::read(&mut socket)?;
        if ack.id != 1
            || ack.kind != crate::stream::WINDOW
            || ack.code != 0
            || !(1..=crate::stream::MAX).contains(&ack.stream_value)
        {
            return Err(invalid(&format!("stream open failed (code {})", ack.code)));
        }
        let buffered = socket.buffer().to_vec();
        let socket = socket.into_inner().stream;
        socket.set_read_timeout(None)?;
        socket.set_write_timeout(Some(Duration::from_secs(5)))?;
        crate::DuplexStream::client(socket, buffered, seq, ack.stream_value)
    }

    /// RPC errors are returned in Reply.code. Local errors return Err.
    pub fn call(
        &self,
        target: &str,
        op: &str,
        body: &[u8],
        timeout: Duration,
    ) -> io::Result<Reply> {
        self.exchange(wire::REQUEST, target, op, body, timeout)
    }

    /// Writes a one-way message without waiting for a delivery acknowledgement.
    pub fn notify(&self, target: &str, op: &str, body: &[u8], timeout: Duration) -> io::Result<()> {
        self.exchange(wire::NOTIFY, target, op, body, timeout)
            .map(|_| ())
    }

    fn exchange(
        &self,
        kind: u16,
        target: &str,
        op: &str,
        body: &[u8],
        timeout: Duration,
    ) -> io::Result<Reply> {
        let now = Instant::now();
        if !valid_name(&self.broker.name)
            || !valid_route(target)
            || target.contains('.')
            || !valid_route(op)
            || body.len() > 65536
            || !valid_json(body)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid client, target, operation or JSON body",
            ));
        }
        let end = now + timeout.min(Duration::from_millis((u32::MAX - 1).into()));
        let end = self.deadline.map_or(end, |d| d.min(end));
        if end <= Instant::now() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let f = Frame {
            kind,
            destination: target.into(),
            op: op.into(),
            body: body.to_vec(),
            ..Frame::default()
        };
        self.transfer(f, end).map_err(|e| {
            if e.kind() == io::ErrorKind::WouldBlock {
                io::ErrorKind::TimedOut.into()
            } else {
                e
            }
        })
    }

    fn transfer(&self, mut f: Frame, end: Instant) -> io::Result<Reply> {
        // No lock is held across I/O. Return the session only after validating the reply.
        let cached = self.broker.idle.lock().unwrap().take();
        let mut session = if let Some(mut s) = cached {
            s.input.get_mut().end = end;
            s
        } else {
            let mut input = BufReader::new(Socket {
                stream: UnixStream::connect(&self.broker.path)?,
                end,
            });
            handshake(
                &mut input,
                json!({"xbus":1,"ver":[1,1],"role":"client","name":self.broker.name,"feat":0x20}),
            )?;
            Session { input, seq: 0 }
        };
        if f.kind == wire::REQUEST {
            f.id = u64::from(session.seq) + 1;
            f.timeout_ms = session.input.get_ref().remaining()?.as_millis().max(1) as u32;
        }
        f.send(session.input.get_mut(), &mut session.seq)?;
        let result = if f.kind == wire::NOTIFY {
            Reply::default()
        } else {
            let r = Frame::read(&mut session.input)?;
            if r.kind != wire::REPLY || r.id != f.id || !valid_json(&r.body) {
                return Err(invalid("invalid RPC reply"));
            }
            Reply {
                code: r.code,
                body: r.body,
            }
        };
        *self.broker.idle.lock().unwrap() = Some(session);
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_bad_reply_and_bound_timeout() {
        let c = Client::new("/unused", "caller");
        let (stream, mut peer) = UnixStream::pair().unwrap();
        *c.broker.idle.lock().unwrap() = Some(Session {
            input: BufReader::new(Socket {
                stream,
                end: Instant::now(),
            }),
            seq: 0,
        });
        Frame::response(2, Reply::default())
            .send(&mut peer, &mut 0)
            .unwrap();
        let err = c
            .for_request(1000)
            .call("node/echo", "read", b"{}", Duration::from_secs(10))
            .unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(c.broker.idle.lock().unwrap().is_none());
        let req = Frame::read(&mut peer).unwrap();
        assert_eq!((req.kind, req.id), (wire::REQUEST, 1));
        assert_eq!(req.destination, "node/echo");
        assert_eq!(req.op, "read");
        assert!((1..=1000).contains(&req.timeout_ms));
    }

    #[test]
    fn reject_invalid_input_before_dial() {
        let c = Client::new("/unused", "caller");
        for (target, op, body) in [
            ("", "read", "{}"),
            ("m.op", "read", "{}"),
            ("m", "read temp", "{}"),
            ("m", "read", "{"),
        ] {
            let err = c
                .notify(target, op, body.as_bytes(), Duration::from_secs(1))
                .unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
        assert_eq!(
            c.call("m", "state", b"", Duration::ZERO)
                .unwrap_err()
                .kind(),
            io::ErrorKind::TimedOut
        );
    }
}
