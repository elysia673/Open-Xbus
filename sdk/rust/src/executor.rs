use crate::{
    wire::{self, invalid, Frame},
    Client, Handler, Module, Reply, TIMEOUT, UNAVAILABLE,
};
use std::io;
use std::net::Shutdown;
use std::os::unix::net::UnixStream;
use std::sync::{
    atomic::{AtomicBool, Ordering},
    mpsc::{sync_channel, SyncSender, TrySendError},
    Mutex,
};
use std::time::Instant;

/// Process-local worker count and maximum number of waiting frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Execution {
    pub concurrency: usize,
    pub queue_capacity: usize,
}

impl Module {
    pub(super) fn check_execution(&self) -> io::Result<()> {
        if !(1..=256).contains(&self.max_concurrency) {
            return Err(invalid("invalid max_concurrency"));
        }
        if let Some(e) = self.execution {
            if !(1..=self.max_concurrency).contains(&e.concurrency)
                || !(1..=65536).contains(&e.queue_capacity)
            {
                return Err(invalid("local execution exceeds module or queue limits"));
            }
            if e.concurrency > 1
                && self
                    .handlers
                    .iter()
                    .any(|h| matches!(h, Handler::Serial(_)))
            {
                return Err(invalid(
                    "parallel execution requires on_parallel for every operation",
                ));
            }
        }
        Ok(())
    }

    pub(super) fn supervised(&mut self, args: &[String]) -> io::Result<()> {
        if args.first().is_some_and(|n| n != &self.name) {
            return Err(invalid("package module name mismatch"));
        }
        self.execution = match args {
            [] | [_] => None,
            [_, flag, n, q] if flag == "--local" => Some(Execution {
                concurrency: n.parse().map_err(|_| invalid("invalid concurrency"))?,
                queue_capacity: q.parse().map_err(|_| invalid("invalid queue capacity"))?,
            }),
            _ => return Err(invalid("invalid supervisor options")),
        };
        self.check_execution()
    }
}

// Heartbeats, overload errors and worker replies share a single wire sequence.
#[derive(Clone)]
pub(super) struct Writer(std::sync::Arc<Mutex<(UnixStream, u32)>>);
impl Writer {
    pub fn new(socket: UnixStream) -> Self {
        Self::with_seq(socket, 0)
    }
    pub fn with_seq(socket: UnixStream, seq: u32) -> Self {
        Self(std::sync::Arc::new(Mutex::new((socket, seq))))
    }
    pub fn send(&self, frame: Frame) -> io::Result<()> {
        let mut guard = self.0.lock().unwrap();
        let (stream, seq) = &mut *guard;
        let result = frame.send(stream, seq);
        if result.is_err() {
            let _ = stream.shutdown(Shutdown::Both);
        }
        result
    }
    fn reply(&self, kind: u16, id: u64, result: Reply) -> io::Result<()> {
        if kind == wire::REQUEST {
            self.send(Frame::response(id, result))
        } else {
            Ok(())
        }
    }
}

struct Job {
    frame: Frame,
    received: Instant,
}
impl Job {
    fn run(mut self, module: &Module, client: &Client) -> Reply {
        let ms = self.frame.timeout_ms;
        if ms != 0 && ms != u32::MAX {
            let elapsed = self.received.elapsed().as_millis();
            if elapsed >= u128::from(ms) {
                return Reply::error(TIMEOUT);
            }
            self.frame.timeout_ms -= elapsed as u32;
        }
        module.dispatch(self.frame, client)
    }
}

pub(super) struct Dispatcher<'a> {
    pub module: &'a Module,
    pub client: &'a Client,
    pub writer: &'a Writer,
    pub streams: &'a crate::stream::Streams,
    pub stop: &'a AtomicBool,
}
impl Dispatcher<'_> {
    fn respond(&self, kind: u16, id: u64, result: Reply) -> io::Result<()> {
        if self.streams.enabled
            && kind == wire::REQUEST
            && result.code == 0
            && result.body.len() > 65484
            && result.body.len() <= 16 * 1024 * 1024
            && crate::valid_json(&result.body)
        {
            self.streams.bulk(id, result.body)
        } else {
            self.writer.reply(kind, id, result)
        }
    }

    // Keep the reader independent of queued work. On any exit, drop the
    // sender, discard waiting jobs and join active handlers before returning.
    pub fn serve(
        &self,
        read: impl FnOnce(&dyn Fn(Frame) -> io::Result<()>) -> io::Result<()>,
    ) -> io::Result<()> {
        let Some(e) = self.module.execution else {
            return read(&|f| self.respond(f.kind, f.id, self.module.dispatch(f, self.client)));
        };
        let (tx, rx) = sync_channel::<Job>(e.queue_capacity);
        let rx = Mutex::new(rx);
        let closed = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..e.concurrency {
                std::thread::Builder::new().spawn_scoped(scope, || loop {
                    let received = rx.lock().unwrap().recv();
                    let Ok(job) = received else { break };
                    if closed.load(Ordering::Acquire) || self.stop.load(Ordering::Relaxed) {
                        break;
                    }
                    let (kind, id) = (job.frame.kind, job.frame.id);
                    let result = job.run(self.module, self.client);
                    if self.respond(kind, id, result).is_err() {
                        closed.store(true, Ordering::Release);
                        break;
                    }
                })?;
            }
            let result = read(&|frame| self.submit(&tx, frame));
            closed.store(true, Ordering::Release);
            drop(tx);
            result
        })
    }
    fn submit(&self, tx: &SyncSender<Job>, frame: Frame) -> io::Result<()> {
        let (kind, id) = (frame.kind, frame.id);
        match tx.try_send(Job {
            frame,
            received: Instant::now(),
        }) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => self.writer.reply(kind, id, Reply::error(UNAVAILABLE)),
            Err(TrySendError::Disconnected(_)) => Err(invalid("worker pool disconnected")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn limits_and_legacy_handlers() {
        let mut m = Module::new("echo", "1.0.0");
        m.max_concurrency = 4;
        let options = |n: &str, q: &str| ["echo", "--local", n, q].map(String::from);
        for (n, q) in [("0", "1"), ("5", "1"), ("2", "65537"), ("2", "0")] {
            assert!(m.supervised(&options(n, q)).is_err());
        }
        m.on_parallel("read", |r| Reply::ok(r.body)).unwrap();
        m.supervised(&options("2", "16")).unwrap();
        m.on("write", |_| Reply::default()).unwrap();
        assert!(m.check_execution().is_err());
        m.supervised(&options("1", "16")).unwrap();
        m.supervised(&["echo".into()]).unwrap();
        assert_eq!(m.execution, None);
    }

    #[test]
    fn expired_jobs_skip_handler() {
        let mut m = Module::new("echo", "1.0.0");
        m.on_parallel("read", |_| Reply::default()).unwrap();
        let job = Job {
            frame: Frame {
                kind: wire::REQUEST,
                method: 1,
                timeout_ms: 100,
                ..Frame::default()
            },
            received: Instant::now() - Duration::from_secs(1),
        };
        let client = Client::new("/unused", "test");
        assert_eq!(job.run(&m, &client).code, TIMEOUT);
    }
}
