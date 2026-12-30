//! One XBUS duplex stream carries many independently flow-controlled byte
//! streams. See sdk/mux.md for the shared Go/Rust wire contract.
use super::*;
use crate::{wire::PING, Client, INTERNAL, INVALID_ARG, TOO_LARGE};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, SyncSender};

pub(super) const CREDIT: u32 = 64 << 10;
pub(super) const CHUNK: usize = 16 << 10;
const PARAMS: usize = 4096;
const HEADER: usize = 16;
const MAX_STREAMS: usize = 256;
type HandlerFn = dyn Fn(&[u8], &[u8], &mut DuplexStream) -> Result<(), i32> + Send + Sync;
type Packet = (Frame, Option<mpsc::Sender<Result<(), i32>>>);

fn validate(limit: usize) -> io::Result<()> {
    if !(1..=MAX_STREAMS).contains(&limit) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "mux limit must be 1..256",
        ));
    }
    Ok(())
}

impl Module {
    /// Register a multiplexed operation. Each handler receives the original
    /// session parameters, logical OPEN parameters and an independent stream.
    pub fn on_mux(
        &mut self,
        op: &str,
        limit: usize,
        handler: impl Fn(&[u8], &[u8], &mut DuplexStream) -> Result<(), i32> + Send + Sync + 'static,
    ) -> io::Result<()> {
        validate(limit)?;
        let handler: Arc<HandlerFn> = Arc::new(handler);
        self.on_stream(op, move |params, parent| {
            let (link, rx) = Link::new(parent, limit, true);
            link.run(parent, rx, Some((Arc::from(params), handler.clone())))
        })
    }
}

impl Client {
    /// Open one physical stream. Timeout applies to setup only.
    pub fn open_mux(
        &self,
        target: &str,
        op: &str,
        params: &[u8],
        timeout: Duration,
        limit: usize,
    ) -> io::Result<MuxSession> {
        validate(limit)?;
        let stream = self.open_stream(target, op, params, timeout)?;
        MuxSession::start(stream, limit)
    }
}

/// Share by reference or Arc. Dropping the session closes all logical streams.
pub struct MuxSession {
    link: Arc<Link>,
    task: Option<thread::JoinHandle<()>>,
}
impl MuxSession {
    fn start(mut parent: DuplexStream, limit: usize) -> io::Result<Self> {
        let (link, rx) = Link::new(&parent, limit, false);
        let runner = link.clone();
        let task = thread::Builder::new().spawn(move || {
            let _ = runner.run(&mut parent, rx, None);
        })?;
        Ok(Self {
            link,
            task: Some(task),
        })
    }
    /// Open a logical stream. The timeout bounds the wait for admission.
    pub fn open(&self, params: &[u8], timeout: Duration) -> Result<DuplexStream, i32> {
        if params.len() > PARAMS {
            return Err(TOO_LARGE);
        }
        if !crate::valid_json(params) {
            return Err(INVALID_ARG);
        }
        if timeout.is_zero() {
            return Err(TIMEOUT);
        }
        let mut reg = self.link.reg.lock().unwrap();
        if reg.error != 0 {
            return Err(reg.error);
        }
        if reg.active.len() >= self.link.limit || reg.last >= u32::MAX as u64 {
            return Err(UNAVAILABLE);
        }
        reg.last += 1;
        let id = reg.last;
        let stream = self.link.child(&mut reg, id);
        // Keep ID allocation and enqueue ordered even with concurrent callers.
        let queued = self.link.tx.try_send(Some((
            Frame {
                kind: OPEN,
                id,
                body: params.to_vec(),
                ..Default::default()
            },
            None,
        )));
        drop(reg);
        if queued.is_err() {
            self.link.stop(UNAVAILABLE);
            return Err(UNAVAILABLE);
        }
        drop(stream.input.0.flow.wait(timeout, |s| s.accepted)?);
        Ok(stream)
    }
    pub fn close(&self) {
        self.link.stop(CLOSED)
    }
    pub fn closed(&self) -> bool {
        self.link.reg.lock().unwrap().error != 0
    }
}
impl Drop for MuxSession {
    fn drop(&mut self) {
        self.close();
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

#[derive(Default)]
struct Registry {
    last: u64,
    active: HashMap<u64, Arc<Flow>>,
    error: i32,
}
pub(super) struct Link {
    parent: Endpoint,
    server: bool,
    limit: usize,
    reg: Mutex<Registry>,
    tx: SyncSender<Option<Packet>>,
}
type Server = (Arc<[u8]>, Arc<HandlerFn>);
impl Link {
    fn new(
        parent: &DuplexStream,
        limit: usize,
        server: bool,
    ) -> (Arc<Self>, Receiver<Option<Packet>>) {
        let (tx, rx) = mpsc::sync_channel(3 * limit + 16);
        (
            Arc::new(Self {
                parent: parent.input.0.clone(),
                server,
                limit,
                reg: Mutex::default(),
                tx,
            }),
            rx,
        )
    }
    fn child(self: &Arc<Self>, reg: &mut Registry, id: u64) -> DuplexStream {
        let flow = Arc::new(Flow {
            duplex: true,
            mux: true,
            ..Default::default()
        });
        if self.server {
            let mut s = flow.state.lock().unwrap();
            s.accepted = true;
            s.credit = CREDIT;
        }
        reg.active.insert(id, flow.clone());
        DuplexStream::from_endpoint(Endpoint {
            id,
            flow,
            writer: Transport::Mux(self.clone()),
        })
    }
    pub(super) fn cancel(&self, id: u64) {
        // The server counts a cancelled handler until it actually returns.
        if self.server || self.reg.lock().unwrap().active.remove(&id).is_some() {
            let _ = self.control(Frame {
                kind: CANCEL,
                id,
                ..Default::default()
            });
        }
    }
    pub(super) fn release(&self, id: u64, abort: bool) {
        if abort && !self.server {
            self.cancel(id)
        } else {
            self.reg.lock().unwrap().active.remove(&id);
        }
    }
    fn stop(&self, code: i32) {
        let mut reg = self.reg.lock().unwrap();
        if reg.error != 0 {
            return;
        }
        reg.error = code;
        for flow in reg.active.values() {
            flow.fail(code)
        }
        drop(reg);
        let _ = self.tx.try_send(None);
        let notify = self.parent.flow.state.lock().unwrap().error == 0;
        self.parent.flow.fail(CLOSED);
        if notify {
            let _ = self.parent.send(CANCEL, 0, vec![], 0);
        }
    }
    // The reader never waits on a physical write. Control floods are bounded.
    fn control(&self, f: Frame) -> Result<(), i32> {
        self.tx.try_send(Some((f, None))).map_err(|_| {
            self.stop(UNAVAILABLE);
            UNAVAILABLE
        })
    }
    fn reject(&self, id: u64, code: i32) -> Result<(), i32> {
        self.control(Frame {
            kind: ERROR,
            id,
            code: if code < 0 { code } else { INTERNAL },
            ..Default::default()
        })
    }
    // One outstanding chunk per writer. Each subsequent chunk rejoins the
    // tail of the shared FIFO so a bulk upload cannot monopolize the session.
    pub(super) fn send(&self, f: Frame) -> Result<(), i32> {
        let (tx, rx) = mpsc::channel();
        self.tx.send(Some((f, Some(tx)))).map_err(|_| CLOSED)?;
        rx.recv().unwrap_or(Err(CLOSED))
    }
    fn write_loop(&self, output: &mut OutputStream, rx: Receiver<Option<Packet>>) {
        while !output.cancelled() {
            let (f, done) = match rx.recv_timeout(Duration::from_secs(10)) {
                Ok(Some(p)) => p,
                Ok(None) | Err(RecvTimeoutError::Disconnected) => return,
                Err(RecvTimeoutError::Timeout) => {
                    if self.reg.lock().unwrap().active.is_empty() {
                        continue;
                    }
                    (
                        Frame {
                            kind: PING,
                            ..Default::default()
                        },
                        None,
                    )
                }
            };
            let result = output.write(&encode(f));
            if let Some(done) = done {
                let _ = done.send(result);
            }
            if let Err(code) = result {
                self.stop(code);
                return;
            }
        }
    }
    fn run(
        self: &Arc<Self>,
        parent: &mut DuplexStream,
        rx: Receiver<Option<Packet>>,
        server: Option<Server>,
    ) -> Result<(), i32> {
        let (input, output) = parent.split();
        thread::scope(|scope| {
            if thread::Builder::new()
                .spawn_scoped(scope, || self.write_loop(output, rx))
                .is_err()
            {
                self.stop(UNAVAILABLE);
                return Err(UNAVAILABLE);
            }
            let mut workers = Vec::new();
            let code = loop {
                let result =
                    read_frame(input).and_then(|f| self.receive(f, server.as_ref(), &mut workers));
                if let Err(code) = result {
                    break code;
                }
            };
            self.stop(code);
            for job in workers {
                let _ = job.join();
            }
            Err(code)
        })
    }
    fn receive(
        self: &Arc<Self>,
        f: Frame,
        server: Option<&Server>,
        workers: &mut Vec<thread::JoinHandle<()>>,
    ) -> Result<(), i32> {
        if f.kind == PING {
            return Ok(());
        }
        let id = f.id;
        let mut reg = self.reg.lock().unwrap();
        if reg.error != 0 {
            return Err(reg.error);
        }
        if f.kind == OPEN {
            let (params, handler) = server.ok_or(PROTOCOL)?;
            if id != reg.last + 1 {
                return Err(PROTOCOL);
            }
            reg.last = id;
            if reg.active.len() >= self.limit {
                drop(reg);
                return self.reject(id, UNAVAILABLE);
            }
            if !crate::valid_json(&f.body) {
                drop(reg);
                return self.reject(id, INVALID_ARG);
            }
            let mut stream = self.child(&mut reg, id);
            drop(reg);
            let (params, handler) = (params.clone(), handler.clone());
            workers.retain(|w| !w.is_finished());
            let link = self.clone();
            let job = thread::Builder::new().spawn(move || {
                if link
                    .control(Frame {
                        kind: WINDOW,
                        id,
                        stream_value: CREDIT,
                        ..Default::default()
                    })
                    .is_err()
                    || stream.cancelled()
                {
                    return;
                }
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    handler(&params, &f.body, &mut stream)
                }))
                .unwrap_or(Err(INTERNAL));
                if !stream.cancelled() {
                    match result {
                        Ok(()) => {
                            let _ = stream.finish();
                        }
                        Err(code) => {
                            let _ = link.reject(id, code);
                        }
                    }
                }
            });
            return match job {
                Ok(handle) => {
                    workers.push(handle);
                    Ok(())
                }
                Err(_) => self.reject(id, UNAVAILABLE),
            };
        }
        if id > reg.last {
            return Err(PROTOCOL);
        }
        let flow = reg.active.get(&id).cloned();
        drop(reg);
        // Late WINDOW/CANCEL after release is safe because IDs never repeat.
        if let Some(flow) = flow {
            if let Err(code) = flow.feed(f) {
                flow.fail(code);
                return self.reject(id, code);
            }
        }
        Ok(())
    }
}

fn encode(f: Frame) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER + f.body.len());
    out.extend_from_slice(b"XM\x01");
    out.push(f.kind as u8);
    out.extend_from_slice(&(f.id as u32).to_be_bytes());
    let value = if f.kind == ERROR {
        f.code as u32
    } else {
        f.stream_value
    };
    out.extend_from_slice(&value.to_be_bytes());
    out.extend_from_slice(&(f.body.len() as u32).to_be_bytes());
    out.extend_from_slice(&f.body);
    out
}

fn read_exact(input: &mut InputStream, mut dst: &mut [u8]) -> Result<(), i32> {
    while !dst.is_empty() {
        match input.read(dst, Duration::from_secs(1)) {
            Ok(0) => return Err(CLOSED),
            Ok(n) => dst = &mut dst[n..],
            Err(TIMEOUT) if !crate::stopping() && input.0.flow.state.lock().unwrap().error == 0 => {
                continue
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}
fn read_frame(input: &mut InputStream) -> Result<Frame, i32> {
    let mut h = [0; HEADER];
    read_exact(input, &mut h)?;
    let word = |n: usize| u32::from_be_bytes(h[n..n + 4].try_into().unwrap());
    let (kind, id, value, len) = (h[3] as u16, word(4) as u64, word(8), word(12) as usize);
    if &h[..3] != b"XM\x01" || (id == 0) != (kind == PING) {
        return Err(PROTOCOL);
    }
    match kind {
        OPEN if len <= PARAMS && value == 0 => {}
        DATA if (1..=CHUNK).contains(&len) => {}
        ERROR if len == 0 && (value as i32) < 0 => {}
        END | WINDOW if len == 0 => {}
        PING | CANCEL if len == 0 && value == 0 => {}
        _ => return Err(PROTOCOL),
    }
    let mut body = vec![0; len];
    read_exact(input, &mut body)?;
    Ok(Frame {
        kind,
        id,
        stream_value: value,
        code: if kind == ERROR { value as i32 } else { 0 },
        body,
        ..Default::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    const WAIT: Duration = Duration::from_secs(4);

    fn pair() -> (DuplexStream, DuplexStream) {
        let (a, b) = UnixStream::pair().unwrap();
        let connect = |socket| DuplexStream::client(socket, vec![], 0, MAX).unwrap();
        (connect(a), connect(b))
    }

    fn echo_pair(local: usize, remote: usize) -> (MuxSession, thread::JoinHandle<()>) {
        let (left, mut right) = pair();
        let (server, rx) = Link::new(&right, remote, true);
        let handler: Arc<HandlerFn> = Arc::new(|_, params, d| {
            if params == b"true" {
                return Err(-12);
            }
            let mut buf = [0; CHUNK];
            loop {
                let n = d.read(&mut buf, WAIT)?;
                if n == 0 {
                    return Ok(());
                }
                d.write(&buf[..n])?;
            }
        });
        let server = thread::spawn(move || {
            let _ = server.run(&mut right, rx, Some((Arc::from(&b"{}"[..]), handler)));
        });
        (MuxSession::start(left, local).unwrap(), server)
    }

    #[test]
    fn concurrent_channels_share_one_transport() {
        let (mux, server) = echo_pair(40, 40);
        let channels: Vec<_> = (0..40).map(|_| mux.open(b"{}", WAIT).unwrap()).collect();
        assert!(matches!(mux.open(b"", WAIT), Err(UNAVAILABLE)));
        thread::scope(|scope| {
            for (i, mut d) in channels.into_iter().enumerate() {
                scope.spawn(move || {
                    let payload = vec![i as u8; CREDIT as usize * 3];
                    thread::scope(|io| {
                        let (rx, tx) = d.split();
                        io.spawn(|| {
                            tx.write(&payload).unwrap();
                            tx.finish().unwrap();
                        });
                        let mut buf = [0; 8192];
                        let mut got = vec![];
                        loop {
                            let n = rx.read(&mut buf, WAIT).unwrap();
                            if n == 0 {
                                break;
                            }
                            got.extend_from_slice(&buf[..n]);
                        }
                        assert_eq!(got.len(), payload.len());
                        assert!(got == payload);
                    });
                });
            }
        });
        drop(mux);
        server.join().unwrap();
    }

    #[test]
    fn limit_error_and_cancel_are_local_to_one_channel() {
        let (mux, server) = echo_pair(5, 2);
        let mut slow = mux.open(b"", WAIT).unwrap();
        let mut fast = mux.open(b"{}", WAIT).unwrap();
        assert!(matches!(mux.open(b"", WAIT), Err(UNAVAILABLE)));
        assert!(matches!(mux.open(b"{", WAIT), Err(INVALID_ARG)));
        slow.write(&vec![1; CREDIT as usize]).unwrap();
        fast.write(b"ok").unwrap();
        fast.finish().unwrap();
        let mut buf = [0; 2];
        assert_eq!(fast.read(&mut buf, WAIT), Ok(2));
        assert_eq!(&buf, b"ok");
        assert_eq!(fast.read(&mut buf, WAIT), Ok(0));
        slow.cancel();
        assert!(!mux
            .link
            .reg
            .lock()
            .unwrap()
            .active
            .contains_key(&slow.input.0.id));
        let denied = match mux.open(b"true", WAIT) {
            Err(code) => code,
            Ok(mut d) => d.read(&mut buf, WAIT).unwrap_err(),
        };
        assert_eq!(denied, -12);
        let mut survivor = mux.open(b"{}", WAIT).unwrap();
        mux.close();
        assert!(survivor.read(&mut buf, WAIT).is_err());
        server.join().unwrap();
    }

    #[test]
    fn admission_timeout_releases_slot_and_rejects_late_ack() {
        let (left, mut right) = pair();
        let mux = MuxSession::start(left, 1).unwrap();
        assert!(matches!(
            mux.open(b"{}", Duration::from_millis(25)),
            Err(TIMEOUT)
        ));
        assert!(mux.link.reg.lock().unwrap().active.is_empty());
        let open = read_frame(&mut right.input).unwrap();
        let cancel = read_frame(&mut right.input).unwrap();
        assert_eq!(
            (open.kind, open.id, cancel.kind, cancel.id),
            (OPEN, 1, CANCEL, 1)
        );
        right
            .write(&encode(Frame {
                kind: WINDOW,
                id: 1,
                stream_value: CREDIT,
                ..Default::default()
            }))
            .unwrap();
        let server = thread::spawn(move || {
            let next = read_frame(&mut right.input).unwrap();
            assert_eq!(next.id, 2);
            right
                .write(&encode(Frame {
                    kind: WINDOW,
                    id: 2,
                    stream_value: CREDIT,
                    ..Default::default()
                }))
                .unwrap();
            assert_eq!(read_frame(&mut right.input).unwrap().kind, CANCEL);
        });
        drop(mux.open(b"", WAIT).unwrap());
        server.join().unwrap();
    }

    #[test]
    fn fragmented_mux_frames_and_oversize_header() {
        let (mut tx, mut rx) = pair();
        let mut packet = encode(Frame {
            kind: DATA,
            id: 0x01020304,
            stream_value: 5,
            body: vec![0, 255],
            ..Default::default()
        });
        assert_eq!(
            packet,
            [b'X', b'M', 1, 10, 1, 2, 3, 4, 0, 0, 0, 5, 0, 0, 0, 2, 0, 255]
        );
        for b in &packet {
            tx.write(&[*b]).unwrap();
        }
        let frame = read_frame(&mut rx.input).unwrap();
        assert_eq!(frame.id, 0x01020304);
        assert_eq!(frame.body, [0, 255]);
        packet[12] = 255;
        tx.write(&packet[..HEADER]).unwrap();
        assert!(matches!(read_frame(&mut rx.input), Err(-10)));
    }

    #[test]
    fn dropping_transport_wakes_reader() {
        let (left, mut right) = pair();
        let mux = MuxSession::start(left, 2).unwrap();
        let server = thread::spawn(move || {
            let open = read_frame(&mut right.input).unwrap();
            right
                .write(&encode(Frame {
                    kind: WINDOW,
                    id: open.id,
                    stream_value: CREDIT,
                    ..Default::default()
                }))
                .unwrap();
            read_frame(&mut right.input).unwrap();
        });
        let mut d = mux.open(b"{}", WAIT).unwrap();
        d.write(b"request").unwrap();
        server.join().unwrap();
        assert_eq!(d.read(&mut [0], WAIT), Err(-4));
    }
}
