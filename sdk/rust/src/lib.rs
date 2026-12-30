//! Standalone XBUS v1 JSON module over a Unix domain socket.
//! Handlers are serial by default. A lost broker connection ends the worker.
mod client;
mod executor;
pub use client::Client;
pub use executor::Execution;
use executor::{Dispatcher, Writer};
use std::sync::Mutex;
mod stream;
mod wire;
use std::sync::Arc;
pub use stream::{DuplexStream, InputStream, MuxSession, OutputStream};
static STOP: AtomicBool = AtomicBool::new(false);
/// True once the supervised runner receives SIGTERM or SIGINT.
pub fn stopping() -> bool {
    STOP.load(Ordering::Relaxed)
}
use serde_json::{json, Value};
use std::env;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use wire::{invalid, Frame};

pub const INVALID_ARG: i32 = -1;
pub const NO_TARGET: i32 = -2;
pub const TIMEOUT: i32 = -3;
pub const CLOSED: i32 = -4;
pub const UNAVAILABLE: i32 = -5;
pub const TOO_LARGE: i32 = -6;
pub const INVALID_STATE: i32 = -9;
pub const PROTOCOL: i32 = -10;
pub const NOT_SUPPORTED: i32 = -11;
pub const PERM: i32 = -12;
pub const INTERNAL: i32 = -100;
const HEARTBEAT: u64 = 0x80;
const PERIOD: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub struct Request {
    /// Active process-local limits. None for inline execution.
    pub execution: Option<Execution>,
    /// Outbound calls share the broker and deadline of this request.
    pub client: Client,
    pub id: u64,
    pub source: String,
    pub op: String,
    /// Original JSON bytes, empty if the caller omitted the body.
    pub body: Vec<u8>,
    pub notify: bool,
    /// 0 means unspecified, u32::MAX means infinite.
    pub timeout_ms: u32,
    pub operation_id: String,
    pub operation_source: String,
}
#[derive(Debug, Default)]
pub struct Reply {
    pub code: i32,
    pub body: Vec<u8>,
}
impl Reply {
    pub fn ok(body: impl Into<Vec<u8>>) -> Self {
        Self {
            code: 0,
            body: body.into(),
        }
    }
    pub fn error(code: i32) -> Self {
        Self {
            code,
            body: Vec::new(),
        }
    }
}

fn valid_json(body: &[u8]) -> bool {
    body.is_empty() || serde_json::from_slice::<Value>(body).is_ok()
}
fn valid_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}
fn handshake(stream: &mut BufReader<impl Read + Write>, hello: Value) -> io::Result<u64> {
    let mut data = hello.to_string().into_bytes();
    data.push(b'\n');
    stream.get_mut().write_all(&data)?;
    let mut line = Vec::new();
    stream.take(8192).read_until(b'\n', &mut line)?;
    if line.last() != Some(&b'\n') {
        return Err(invalid("invalid handshake response"));
    }
    let ack: Value = serde_json::from_slice(&line)?;
    if ack["ok"] != true {
        return Err(invalid(&format!(
            "handshake rejected (code {})",
            ack["code"]
        )));
    }
    let features = ack["feat"].as_u64().unwrap_or(0);
    if ack["xbus"] != 1
        || features & 0x20 == 0
        || (hello["role"] == "module"
            && (ack["mid"].as_u64().unwrap_or(0) == 0 || features & 8 == 0))
    {
        return Err(invalid("incompatible XBUS broker"));
    }
    Ok(features)
}

enum Handler {
    Duplex(Arc<stream::DuplexHandler>),
    Output(Arc<stream::OutputHandler>),
    Serial(Mutex<Box<dyn FnMut(Request) -> Reply + Send>>),
    Parallel(Box<dyn Fn(Request) -> Reply + Send + Sync>),
}

/// Process settings resolved once by the SDK, before module registration.
pub struct Launch<'a> {
    pub socket_path: &'a str,
    pub supervised: bool,
}

pub struct Module {
    name: String,
    version: String,
    contract: Option<String>,
    verbs: Vec<String>,
    ops: Vec<String>,
    handlers: Vec<Handler>,
    streams_enabled: bool,
    /// Safety ceiling checked before registering with the host.
    pub max_concurrency: usize,
    /// None selects inline execution. Supervised mode uses the host configuration.
    pub execution: Option<Execution>,
}

impl Module {
    pub fn new(name: &str, version: &str) -> Self {
        Self {
            name: name.into(),
            version: version.into(),
            contract: None,
            verbs: vec![],
            ops: vec![],
            handlers: vec![],
            streams_enabled: false,
            max_concurrency: 1,
            execution: None,
        }
    }
    pub fn set_contract(&mut self, contract: Value) -> io::Result<()> {
        let encoded = contract.to_string();
        if !contract.is_object() || encoded.len() > 4096 {
            return Err(invalid("invalid module contract"));
        }
        self.contract = Some(encoded);
        Ok(())
    }

    /// Update one public contract section without discarding other capabilities.
    pub fn set_contract_section(&mut self, section: &str, value: Value) -> io::Result<()> {
        if !valid_name(section) {
            return Err(invalid("invalid contract section"));
        }
        let mut doc: Value = serde_json::from_str(self.contract.as_deref().unwrap_or("{}"))?;
        doc[section] = value;
        self.set_contract(doc)
    }

    /// Registration order determines 1-based method IDs.
    pub fn on(
        &mut self,
        op: &str,
        handler: impl FnMut(Request) -> Reply + Send + 'static,
    ) -> io::Result<()> {
        self.register(op, Handler::Serial(Mutex::new(Box::new(handler))))
    }

    /// Register a thread-safe handler. Only an explicit local pool runs it in parallel.
    pub fn on_parallel(
        &mut self,
        op: &str,
        handler: impl Fn(Request) -> Reply + Send + Sync + 'static,
    ) -> io::Result<()> {
        self.register(op, Handler::Parallel(Box::new(handler)))
    }

    fn register(&mut self, op: &str, handler: Handler) -> io::Result<()> {
        let verb = op.split('.').next().unwrap_or_default();
        if !matches!(
            verb,
            "open"
                | "close"
                | "read"
                | "write"
                | "delete"
                | "search"
                | "start"
                | "stop"
                | "update"
                | "list"
                | "execute"
                | "subscribe"
                | "unsubscribe"
        ) || op.len() > 64
            || !op.split('.').all(valid_name)
            || self.ops.len() >= 32
            || self.ops.iter().any(|s| s == op)
        {
            return Err(invalid("duplicate, invalid or excess operation"));
        }
        if !self.verbs.iter().any(|v| v == verb) {
            self.verbs.push(verb.into());
        }
        self.ops.push(op.into());
        self.handlers.push(handler);
        Ok(())
    }

    fn dispatch(&self, f: Frame, client: &Client) -> Reply {
        let index = if f.method != 0 {
            Some((f.method - 1) as usize)
        } else {
            self.ops.iter().position(|op| op == &f.op)
        };
        let Some(i) = index.filter(|i| *i < self.ops.len()) else {
            return Reply::error(NOT_SUPPORTED);
        };
        if !f.op.is_empty() && self.ops[i] != f.op {
            return Reply::error(NOT_SUPPORTED);
        }
        if !valid_json(&f.body) {
            return Reply::error(INVALID_ARG);
        }
        let request = Request {
            execution: self.execution,
            client: client.for_request(f.timeout_ms),
            id: f.id,
            source: f.source,
            op: self.ops[i].clone(),
            body: f.body,
            notify: f.kind == wire::NOTIFY,
            timeout_ms: f.timeout_ms,
            operation_id: f.operation_id,
            operation_source: f.operation_source,
        };
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| match &self.handlers[i] {
            Handler::Output(_) | Handler::Duplex(_) => Reply::error(NOT_SUPPORTED),
            Handler::Serial(h) => match h.lock() {
                Ok(mut handler) => handler(request),
                Err(_) => Reply::error(INTERNAL),
            },
            Handler::Parallel(h) => h(request),
        }))
        .unwrap_or_else(|_| Reply::error(INTERNAL))
    }

    fn handshake(&self, stream: &mut BufReader<UnixStream>) -> io::Result<u64> {
        if !valid_name(&self.name)
            || self.ops.is_empty()
            || self.version.len() > 63
            || self.version.contains('\0')
        {
            return Err(invalid(
                "invalid module name, version or empty handler table",
            ));
        }
        let streams = if self.streams_enabled { 0x100 } else { 0 };
        let mut hello = json!({"xbus":1,"ver":[1,1],"feat":0x20|HEARTBEAT|streams,
            "role":"module","name":self.name,"ops":self.ops,"verbs":self.verbs,"ready":false});
        if !self.version.is_empty() {
            hello["module_version"] = json!(self.version);
        }
        if let Some(contract) = &self.contract {
            hello["contract"] = json!(contract);
        }
        handshake(stream, hello)
    }

    /// Run on a dedicated thread until stop is set or the broker disconnects.
    pub fn serve(
        &mut self,
        path: &str,
        stop: &AtomicBool,
        on_ready: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        self.check_execution()?;
        let socket = UnixStream::connect(path)?;
        let handshake_timeout = Some(Duration::from_secs(3));
        socket.set_read_timeout(handshake_timeout)?;
        socket.set_write_timeout(handshake_timeout)?;
        let mut stream = BufReader::new(socket);
        let features = self.handshake(&mut stream)?;
        let mut name = format!("{}-rpc", &self.name[..self.name.len().min(60)]);
        if name == self.name {
            name.truncate(60);
        }
        let client = Client::new(path, &name);
        let writer = Writer::new(stream.get_ref().try_clone()?);
        let streams = stream::Streams::new(
            writer.clone(),
            self.streams_enabled && features & 0x100 != 0,
        );
        let dispatcher = Dispatcher {
            module: self,
            client: &client,
            writer: &writer,
            streams: &streams,
            stop,
        };
        dispatcher.serve(|submit| {
            writer.send(Frame::control(wire::READY))?;
            on_ready()?;
            let mut next = Instant::now() + PERIOD;
            while !stop.load(Ordering::Relaxed) {
                if features & HEARTBEAT != 0 && Instant::now() >= next {
                    writer.send(Frame::control(wire::PING))?;
                    next = Instant::now() + PERIOD;
                }
                // Only idle waits may be retried; never restart a partially consumed frame.
                stream
                    .get_ref()
                    .set_read_timeout(Some(Duration::from_millis(200)))?;
                match stream.fill_buf() {
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock
                                | io::ErrorKind::TimedOut
                                | io::ErrorKind::Interrupted
                        ) =>
                    {
                        continue
                    }
                    Err(e) => return Err(e),
                    Ok([]) => {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            "broker disconnected",
                        ))
                    }
                    Ok(_) => {}
                }
                stream.get_ref().set_read_timeout(Some(PERIOD))?;
                let f = Frame::read(&mut stream)?;
                match f.kind {
                    wire::PONG => continue,
                    9..=14 if streams.enabled => streams.receive(self, f)?,
                    wire::REQUEST | wire::NOTIFY if f.code == 0 => {
                        submit(f)?;
                    }
                    _ => return Err(invalid("unexpected module frame")),
                }
            }
            Ok(())
        })
    }

    /// Process entry point. Call once from main. The runner owns SIGINT, SIGTERM
    /// and, under Xiya supervision, stdout until exit.
    pub fn run(self) -> io::Result<()> {
        self.run_inner(None::<fn(&mut Self, Value, Launch<'_>) -> io::Result<()>>)
    }

    /// Apply the supervisor's JSON options before registration. Standalone
    /// launches receive an empty object. Return an error to reject startup.
    pub fn run_with_config(
        self,
        configure: impl FnOnce(&mut Self, Value) -> io::Result<()>,
    ) -> io::Result<()> {
        self.run_with_context(|module, options, _| configure(module, options))
    }

    /// Like run_with_config, with the socket path and supervision mode used by this run.
    pub fn run_with_context(
        self,
        configure: impl FnOnce(&mut Self, Value, Launch<'_>) -> io::Result<()>,
    ) -> io::Result<()> {
        self.run_inner(Some(configure))
    }

    fn run_inner(
        mut self,
        configure: Option<impl FnOnce(&mut Self, Value, Launch<'_>) -> io::Result<()>>,
    ) -> io::Result<()> {
        extern "C" fn stop(_: libc::c_int) {
            STOP.store(true, Ordering::Relaxed);
        }
        let args: Vec<String> = env::args().skip(1).collect();
        let (path, supervised) = match args.as_slice() {
            [] => (
                env::var("XIYA_SOCKET")
                    .ok()
                    .filter(|s| !s.is_empty())
                    .unwrap_or_else(|| "/tmp/xiya.sock".into()),
                false,
            ),
            [arg] if arg == "--help" => {
                eprintln!("Usage: {} [socket-path]", self.name);
                return Ok(());
            }
            [path] if !path.is_empty() && !path.starts_with('-') => (path.clone(), false),
            [flag, path, rest @ ..] if flag == "--supervised" && !path.is_empty() => {
                self.supervised(rest)?;
                (path.clone(), true)
            }
            _ => return Err(invalid("invalid arguments")),
        };
        if let Some(configure) = configure {
            let value = if supervised {
                use std::os::fd::AsFd;
                let mut socket = UnixStream::from(io::stdout().as_fd().try_clone_to_owned()?);
                socket.write_all(b"C")?;
                let mut data = Vec::new();
                socket.take(1048577).read_to_end(&mut data)?;
                if data.len() > 1048576 {
                    return Err(invalid("configuration too large"));
                }
                let value: Value = serde_json::from_slice(&data)?;
                if !value.is_object() {
                    return Err(invalid("expected configuration object"));
                }
                value
            } else {
                json!({})
            };
            configure(
                &mut self,
                value,
                Launch {
                    socket_path: &path,
                    supervised,
                },
            )?;
        }
        // SAFETY: the process-wide handler only stores an atomic flag and outlives run.
        for sig in [libc::SIGINT, libc::SIGTERM] {
            if unsafe { libc::signal(sig, stop as *const () as libc::sighandler_t) }
                == libc::SIG_ERR
            {
                return Err(io::Error::last_os_error());
            }
        }
        self.serve(&path, &STOP, || {
            if supervised {
                let mut stdout = io::stdout().lock();
                stdout.write_all(b"R")?;
                stdout.flush()?;
                // SAFETY: Xiya provides stdout as the ready pipe and stderr as the worker log.
                if unsafe { libc::dup2(libc::STDERR_FILENO, libc::STDOUT_FILENO) } < 0 {
                    return Err(io::Error::last_os_error());
                }
            }
            Ok(())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contract_sections_are_independent() {
        let mut m = Module::new("test", "1.0.0");
        m.set_contract_section("web", json!({"version":1})).unwrap();
        m.set_contract_section("proxy", json!({"sensor":{}}))
            .unwrap();
        assert!(m
            .set_contract_section("proxy", json!("a".repeat(4096)))
            .is_err());
        let doc: Value = serde_json::from_str(m.contract.as_ref().unwrap()).unwrap();
        assert_eq!(doc, json!({"web":{"version":1},"proxy":{"sensor":{}}}));
    }

    #[test]
    fn numeric_dispatch_and_error_wire() {
        let mut m = Module::new("test", "1.0.0");
        let client = Client::new("/unused", "test-rpc");
        m.on("read.temp", |req| {
            assert_eq!(req.op, "read.temp");
            assert_eq!(req.timeout_ms, 350);
            assert_eq!(req.source, "caller");
            assert_eq!(req.operation_id, "job");
            Reply {
                code: -12,
                body: br#"{"denied":true}"#.to_vec(),
            }
        })
        .unwrap();
        for op in ["read.temp", "state", "read.", "no_op"] {
            assert!(m.on(op, |_| Reply::default()).is_err());
        }
        let id = (1 << 60) + 1;
        let req = Frame {
            kind: wire::REQUEST,
            method: 1,
            id,
            timeout_ms: 350,
            source: "caller".into(),
            operation_id: "job".into(),
            body: b"{}".to_vec(),
            ..Frame::default()
        };
        let mut bytes = Vec::new();
        Frame::response(id, m.dispatch(req, &client))
            .send(&mut bytes, &mut 4)
            .unwrap();
        assert_eq!(bytes[15], 1);
        let reply = Frame::read(&mut &bytes[..]).unwrap();
        assert_eq!((reply.code, reply.id), (-12, id));
        assert_eq!(
            m.dispatch(
                Frame {
                    method: 2,
                    ..Frame::default()
                },
                &client
            )
            .code,
            NOT_SUPPORTED
        );
    }

    #[test]
    fn frame_bounds() {
        let mut bytes = Vec::new();
        Frame::control(wire::PING).send(&mut bytes, &mut 0).unwrap();
        for i in 0..bytes.len() {
            assert!(Frame::read(&mut &bytes[..i]).is_err());
        }
        for bad in [
            &[1, 3, 0, 3, 1][..],
            &[1, 3, 0, 0, 1, 3, 0, 0],
            &[1, 8, 0, 1, 0],
            &[0, 0, 0, 0],
        ] {
            let mut frame = bytes.clone();
            frame.extend_from_slice(bad);
            let size = frame.len() as u32;
            frame[8..12].copy_from_slice(&size.to_be_bytes());
            assert!(Frame::read(&mut &frame[..]).is_err());
        }
        assert_eq!(
            Frame::response(1, Reply::ok(vec![0; 65536])).code,
            TOO_LARGE
        );
        assert_eq!(Frame::response(1, Reply::ok("{")).code, INTERNAL);
    }
}
