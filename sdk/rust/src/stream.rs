//! Bidirectional XBUS streams. The reader handles flow control even when
//! a download has exhausted its window or a subscription is idle.
mod mux;
use crate::{
    executor::Writer, wire::Frame, Handler, Module, CLOSED, NOT_SUPPORTED, PROTOCOL, TIMEOUT,
    UNAVAILABLE,
};
pub use mux::MuxSession;
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Read},
    net::Shutdown,
    os::unix::net::UnixStream,
    sync::{Arc, Condvar, Mutex},
    thread,
    time::Duration,
};
pub(crate) const OPEN: u16 = 9;
const DATA: u16 = 10;
pub(crate) const WINDOW: u16 = 11;
const END: u16 = 12;
const CANCEL: u16 = 13;
const ERROR: u16 = 14;
pub(crate) const MAX: u32 = 256 * 1024;
pub(crate) type OutputHandler = dyn Fn(&[u8], &mut OutputStream) -> Result<(), i32> + Send + Sync;
pub(crate) type DuplexHandler = dyn Fn(&[u8], &mut DuplexStream) -> Result<(), i32> + Send + Sync;
impl Module {
    /// Register a binary duplex stream with JSON OPEN parameters.
    pub fn on_stream(
        &mut self,
        op: &str,
        handler: impl Fn(&[u8], &mut DuplexStream) -> Result<(), i32> + Send + Sync + 'static,
    ) -> io::Result<()> {
        self.register(op, Handler::Duplex(Arc::new(handler)))?;
        self.streams_enabled = true;
        Ok(())
    }

    /// Enable automatic windowed replies for large JSON lists.
    pub fn enable_large_replies(&mut self) {
        self.streams_enabled = true;
    }
    /// Serve a download or subscription. The request parameters are JSON.
    pub fn on_output(
        &mut self,
        op: &str,
        handler: impl Fn(&[u8], &mut OutputStream) -> Result<(), i32> + Send + Sync + 'static,
    ) -> io::Result<()> {
        self.register(op, Handler::Output(Arc::new(handler)))?;
        self.streams_enabled = true;
        Ok(())
    }
}

#[derive(Default)]
struct State {
    data: VecDeque<u8>,
    next: u32,
    eof: bool,
    accepted: bool,
    credit: u32,
    error: i32,
}
#[derive(Default)]
struct Flow {
    state: Mutex<State>,
    ready: Condvar,
    duplex: bool,
    mux: bool,
}
impl Flow {
    fn chunk(&self) -> usize {
        if self.mux {
            mux::CHUNK
        } else {
            32768
        }
    }
    fn fail(&self, code: i32) {
        let mut s = self.state.lock().unwrap();
        if s.error == 0 {
            s.error = code;
        }
        self.ready.notify_all();
    }
    fn feed(&self, f: Frame) -> Result<(), i32> {
        let mut s = self.state.lock().unwrap();
        if s.error != 0 {
            return Ok(());
        }
        let max = if self.mux { mux::CREDIT } else { MAX };
        if self.mux && !s.accepted && !matches!(f.kind, CANCEL | ERROR) {
            if f.kind != WINDOW || f.stream_value != max {
                return Err(PROTOCOL);
            }
            s.accepted = true;
        }
        match f.kind {
            WINDOW if (1..=max - s.credit).contains(&f.stream_value) => s.credit += f.stream_value,
            END if !s.eof && f.stream_value == s.next => s.eof = true,
            DATA if !self.duplex => return Err(NOT_SUPPORTED),
            DATA if !s.eof
                && f.stream_value == s.next
                && (1..=self.chunk()).contains(&f.body.len())
                && s.data.len() + f.body.len() <= max as usize =>
            {
                s.data.extend(f.body);
                s.next = s.next.wrapping_add(1);
            }
            ERROR if f.code != 0 => s.error = f.code,
            CANCEL => s.error = CLOSED,
            _ => return Err(PROTOCOL),
        }
        self.ready.notify_all();
        Ok(())
    }
    fn wait(
        &self,
        timeout: Duration,
        ready: impl Fn(&State) -> bool,
    ) -> Result<std::sync::MutexGuard<'_, State>, i32> {
        let (s, _) = self
            .ready
            .wait_timeout_while(self.state.lock().unwrap(), timeout, |s| {
                s.error == 0 && !ready(s)
            })
            .unwrap();
        if s.error != 0 {
            Err(s.error)
        } else if !ready(&s) {
            Err(TIMEOUT)
        } else {
            Ok(s)
        }
    }
}
#[derive(Clone)]
enum Transport {
    Bus(Writer),
    Mux(Arc<mux::Link>),
}
#[derive(Clone)]
struct Endpoint {
    id: u64,
    flow: Arc<Flow>,
    writer: Transport,
}
impl Endpoint {
    fn send(&self, kind: u16, stream_value: u32, body: Vec<u8>, code: i32) -> Result<(), i32> {
        let f = Frame {
            kind,
            id: self.id,
            stream_value,
            body,
            code,
            ..Default::default()
        };
        match &self.writer {
            Transport::Mux(link) => link.send(f),
            Transport::Bus(writer) => writer.send(f).map_err(|_| {
                self.flow.fail(CLOSED);
                CLOSED
            }),
        }
    }
}
pub struct InputStream(Endpoint);
impl InputStream {
    /// Returns zero on peer half-close. TIMEOUT consumes no bytes.
    pub fn read(&mut self, buf: &mut [u8], timeout: Duration) -> Result<usize, i32> {
        if buf.is_empty() {
            return Err(crate::INVALID_ARG);
        }
        let mut s = self.0.flow.wait(timeout, |s| s.eof || !s.data.is_empty())?;
        let n = buf.len().min(s.data.len());
        if n == 0 {
            return Ok(0);
        }
        for (b, v) in buf.iter_mut().zip(s.data.drain(..n)) {
            *b = v
        }
        let grant = !s.eof;
        drop(s);
        if grant {
            self.0.send(WINDOW, n as u32, vec![], 0)?;
        }
        Ok(n)
    }
}
pub struct OutputStream {
    ep: Endpoint,
    seq: u32,
    finished: bool,
}
impl OutputStream {
    pub fn cancelled(&self) -> bool {
        self.ep.flow.state.lock().unwrap().error != 0 || crate::stopping()
    }
    pub fn finish(&mut self) -> Result<(), i32> {
        if !self.finished {
            self.ep.send(END, self.seq, vec![], 0)?;
            self.finished = true;
        }
        Ok(())
    }
    pub fn write(&mut self, mut data: &[u8]) -> Result<(), i32> {
        if self.finished {
            return Err(CLOSED);
        }
        while !data.is_empty() {
            let mut s = self
                .ep
                .flow
                .wait(Duration::from_secs(10), |s| s.credit > 0)?;
            let n = data.len().min(s.credit as usize).min(self.ep.flow.chunk());
            s.credit -= n as u32;
            drop(s);
            self.ep.send(DATA, self.seq, data[..n].to_vec(), 0)?;
            self.seq = self.seq.wrapping_add(1);
            data = &data[n..];
        }
        Ok(())
    }
}
/// Independent read and write directions, each with a 256 KiB window.
pub struct DuplexStream {
    input: InputStream,
    output: OutputStream,
    pump: Option<(UnixStream, thread::JoinHandle<()>)>,
}
impl DuplexStream {
    fn new(id: u64, writer: Writer, flow: Arc<Flow>) -> Self {
        Self::from_endpoint(Endpoint {
            id,
            flow,
            writer: Transport::Bus(writer),
        })
    }
    fn from_endpoint(ep: Endpoint) -> Self {
        Self {
            input: InputStream(ep.clone()),
            output: OutputStream {
                ep,
                seq: 0,
                finished: false,
            },
            pump: None,
        }
    }
    pub(crate) fn client(
        socket: UnixStream,
        buffered: Vec<u8>,
        seq: u32,
        credit: u32,
    ) -> io::Result<Self> {
        let flow = Arc::new(Flow {
            duplex: true,
            ..Default::default()
        });
        flow.state.lock().unwrap().credit = credit;
        let mut stream = Self::new(1, Writer::with_seq(socket.try_clone()?, seq), flow.clone());
        let mut reader = io::Cursor::new(buffered).chain(socket.try_clone()?);
        let task = thread::Builder::new().spawn(move || {
            while let Ok(f) = Frame::read(&mut reader) {
                if f.id != 1 {
                    flow.fail(PROTOCOL);
                    return;
                }
                let stop = matches!(f.kind, CANCEL | ERROR);
                if let Err(e) = flow.feed(f) {
                    flow.fail(e);
                    return;
                }
                if stop {
                    return;
                }
            }
            flow.fail(CLOSED);
        })?;
        stream.pump = Some((socket, task));
        Ok(stream)
    }
    pub fn split(&mut self) -> (&mut InputStream, &mut OutputStream) {
        (&mut self.input, &mut self.output)
    }
    pub fn read(&mut self, buf: &mut [u8], timeout: Duration) -> Result<usize, i32> {
        self.input.read(buf, timeout)
    }
    pub fn write(&mut self, data: &[u8]) -> Result<(), i32> {
        self.output.write(data)
    }
    pub fn finish(&mut self) -> Result<(), i32> {
        self.output.finish()
    }
    pub fn cancelled(&self) -> bool {
        self.output.cancelled()
    }
    pub fn cancel(&self) {
        self.input.0.flow.fail(CLOSED);
        if let Transport::Mux(link) = &self.input.0.writer {
            link.cancel(self.input.0.id);
        } else {
            let _ = self.input.0.send(CANCEL, 0, vec![], 0);
        }
    }
}
impl Drop for DuplexStream {
    fn drop(&mut self) {
        if let Transport::Mux(link) = &self.input.0.writer {
            let state = self.input.0.flow.state.lock().unwrap();
            let cancel = state.error == 0 && !(self.output.finished && state.eof);
            drop(state);
            link.release(self.input.0.id, cancel);
        }
        if let Some((socket, task)) = self.pump.take() {
            let done = self.output.finished && self.input.0.flow.state.lock().unwrap().eof;
            if !done && !self.cancelled() {
                self.cancel()
            }
            let _ = socket.shutdown(Shutdown::Both);
            let _ = task.join();
        }
    }
}
type Jobs = HashMap<u64, (Arc<Flow>, thread::JoinHandle<()>)>;
pub(crate) struct Streams {
    writer: Writer,
    jobs: Mutex<Jobs>,
    pub enabled: bool,
}
impl Streams {
    pub fn new(writer: Writer, enabled: bool) -> Self {
        Self {
            writer,
            enabled,
            jobs: Mutex::default(),
        }
    }
    fn reject(&self, id: u64, code: i32) -> io::Result<()> {
        self.writer.send(Frame {
            kind: ERROR,
            id,
            code,
            ..Default::default()
        })
    }
    fn begin(
        &self,
        id: u64,
        total: u32,
        duplex: bool,
        work: impl FnOnce(&mut DuplexStream) -> Result<(), i32> + Send + 'static,
    ) -> io::Result<()> {
        let mut jobs = self.jobs.lock().unwrap();
        jobs.retain(|_, (_, j)| !j.is_finished());
        if jobs.len() >= 32 || jobs.contains_key(&id) {
            return self.reject(id, UNAVAILABLE);
        }
        let flow = Arc::new(Flow {
            duplex,
            ..Default::default()
        });
        let mut stream = DuplexStream::new(id, self.writer.clone(), flow.clone());
        let job = thread::Builder::new().spawn(move || {
            let (kind, value) = if total == 0 {
                (WINDOW, MAX)
            } else {
                (OPEN, total)
            };
            if stream.input.0.send(kind, value, vec![], 0).is_err() {
                return;
            }
            let rc = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work(&mut stream)))
                .unwrap_or(Err(crate::INTERNAL));
            if !stream.cancelled() {
                match rc {
                    Ok(()) => {
                        let _ = stream.finish();
                    }
                    Err(code) => {
                        let _ = stream.input.0.send(ERROR, 0, vec![], code);
                    }
                }
            }
        });
        match job {
            Ok(j) => {
                jobs.insert(id, (flow, j));
                Ok(())
            }
            Err(_) => self.reject(id, UNAVAILABLE),
        }
    }
    pub fn bulk(&self, id: u64, data: Vec<u8>) -> io::Result<()> {
        self.begin(id, data.len() as u32, false, move |stream| {
            stream.write(&data)
        })
    }
    pub fn receive(&self, module: &Module, f: Frame) -> io::Result<()> {
        if f.kind == OPEN {
            if f.stream_value != 0 {
                return self.reject(f.id, NOT_SUPPORTED);
            }
            let i = if f.method != 0 {
                Some((f.method - 1) as usize)
            } else {
                module.ops.iter().position(|x| x == &f.op)
            };
            let Some(i) =
                i.filter(|&i| i < module.ops.len() && (f.op.is_empty() || module.ops[i] == f.op))
            else {
                return self.reject(f.id, NOT_SUPPORTED);
            };
            if let Handler::Duplex(handler) = &module.handlers[i] {
                let handler = handler.clone();
                return self.begin(f.id, 0, true, move |stream| handler(&f.body, stream));
            }
            let Handler::Output(handler) = &module.handlers[i] else {
                return self.reject(f.id, NOT_SUPPORTED);
            };
            let handler = handler.clone();
            return self.begin(f.id, 0, false, move |stream| {
                handler(&f.body, &mut stream.output)
            });
        }
        let jobs = self.jobs.lock().unwrap();
        if let Some((flow, _)) = jobs.get(&f.id) {
            let id = f.id;
            if let Err(code) = flow.feed(f) {
                flow.fail(code);
                return self.reject(id, code);
            }
        }
        Ok(())
    }
}
impl Drop for Streams {
    fn drop(&mut self) {
        let jobs = self.jobs.get_mut().unwrap();
        for (flow, _) in jobs.values() {
            flow.fail(CLOSED);
        }
        for (_, (_, j)) in jobs.drain() {
            let _ = j.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::net::UnixStream;

    #[test]
    fn client_preserves_buffered_data_and_cancels_an_unfinished_stream() {
        let (mut peer, socket) = UnixStream::pair().unwrap();
        let timeout = Duration::from_secs(2);
        peer.set_read_timeout(Some(timeout)).unwrap();
        let mut initial = Vec::new();
        Frame {
            kind: DATA,
            id: 1,
            body: vec![0, 255],
            ..Default::default()
        }
        .send(&mut initial, &mut 0)
        .unwrap();
        let mut stream = DuplexStream::client(socket, initial, 2, MAX).unwrap();
        let (input, output) = stream.split();
        let mut bytes = [0; 2];
        assert_eq!(input.read(&mut bytes, timeout), Ok(2));
        assert_eq!(bytes, [0, 255]);
        assert_eq!(Frame::read(&mut peer).unwrap().kind, WINDOW);
        output.write(b"reply").unwrap();
        assert_eq!(Frame::read(&mut peer).unwrap().body, b"reply");
        output.finish().unwrap();
        assert_eq!(Frame::read(&mut peer).unwrap().kind, END);
        assert!(output.write(b"late").is_err());
        drop(stream);
        assert_eq!(Frame::read(&mut peer).unwrap().kind, CANCEL);
    }

    #[test]
    fn window_bounds_chunks_and_cancel_wakes_writer() {
        let (mut peer, socket) = UnixStream::pair().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let streams = Streams::new(Writer::new(socket), true);
        let mut module = Module::new("test", "1.0.0");
        let (tx, rx) = std::sync::mpsc::channel();
        module
            .on_output("read", move |params, out| {
                let result = out.write(params);
                tx.send(result).unwrap();
                result
            })
            .unwrap();
        let send = |kind, credit| {
            streams.receive(
                &module,
                Frame {
                    id: 7,
                    kind,
                    stream_value: credit,
                    method: 1,
                    body: if kind == OPEN {
                        b"abc".to_vec()
                    } else {
                        vec![]
                    },
                    ..Frame::default()
                },
            )
        };
        send(OPEN, 0).unwrap();
        assert_eq!(Frame::read(&mut peer).unwrap().kind, WINDOW);
        send(WINDOW, 2).unwrap();
        let data = Frame::read(&mut peer).unwrap();
        assert_eq!(
            (data.kind, data.stream_value, data.body),
            (DATA, 0, b"ab".to_vec())
        );
        send(CANCEL, 0).unwrap();
        assert_eq!(rx.recv_timeout(Duration::from_secs(2)).unwrap(), Err(-4));
    }

    #[test]
    fn duplex_early_output_binary_window_and_half_close() {
        let (mut peer, socket) = UnixStream::pair().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let streams = Streams::new(Writer::new(socket), true);
        let mut module = Module::new("echo", "1");
        module
            .on_stream("open", |_, stream| {
                stream.write(b"ready")?;
                let mut buf = [0; 4096];
                loop {
                    let n = stream.read(&mut buf, Duration::from_secs(1))?;
                    if n == 0 {
                        break;
                    }
                    stream.write(&buf[..n])?;
                }
                stream.write(b"done")
            })
            .unwrap();
        let send = |kind, stream_value, body: Vec<u8>| {
            streams
                .receive(
                    &module,
                    Frame {
                        id: 42,
                        kind,
                        op: "open".into(),
                        stream_value,
                        body,
                        ..Default::default()
                    },
                )
                .unwrap()
        };
        send(OPEN, 0, vec![]);
        send(WINDOW, MAX, vec![]);
        assert_eq!(Frame::read(&mut peer).unwrap().stream_value, MAX);
        assert_eq!(Frame::read(&mut peer).unwrap().body, b"ready");
        for i in 0..80 {
            let chunk = vec![i as u8; 4096];
            send(DATA, i, chunk.clone());
            let window = Frame::read(&mut peer).unwrap();
            assert_eq!((window.kind, window.stream_value), (WINDOW, 4096));
            let f = Frame::read(&mut peer).unwrap();
            assert_eq!((f.kind, f.stream_value, f.body), (DATA, i + 1, chunk));
            send(WINDOW, 4096, vec![]);
        }
        send(END, 80, vec![]);
        assert_eq!(Frame::read(&mut peer).unwrap().body, b"done");
        let f = Frame::read(&mut peer).unwrap();
        assert_eq!((f.kind, f.stream_value), (END, 82));
    }

    #[test]
    fn rejects_invalid_stream_frames_and_wakes_blocked_readers() {
        let flow = Arc::new(Flow {
            duplex: true,
            ..Default::default()
        });
        let data = |seq, len| Frame {
            kind: DATA,
            stream_value: seq,
            body: vec![0; len],
            ..Default::default()
        };
        assert_eq!(flow.feed(data(1, 1)), Err(-10));
        assert_eq!(flow.feed(data(0, 0)), Err(-10));
        for i in 0..8 {
            flow.feed(data(i, 32768)).unwrap();
        }
        assert_eq!(flow.feed(data(8, 1)), Err(-10));
        assert_eq!(flow.feed(Frame::control(END)), Err(-10));
        let (socket, _peer) = UnixStream::pair().unwrap();
        let mut stream = DuplexStream::new(1, Writer::new(socket), flow.clone());
        flow.feed(Frame::control(CANCEL)).unwrap();
        assert_eq!(stream.read(&mut [0; 4], Duration::ZERO), Err(-4));
        assert_eq!(stream.write(b"after cancel"), Err(-4));
    }
}
