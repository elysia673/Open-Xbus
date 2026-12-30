use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use xbus_module::{Module, Reply, Request, INTERNAL, TIMEOUT};

const PEER: &str = "go_echo";
const LIMIT: Duration = Duration::from_secs(1);

fn forward(op: &'static str, limit: Duration) -> impl Fn(Request) -> Reply {
    move |r| match r.client.call(PEER, op, &r.body, limit) {
        Ok(reply) => reply,
        Err(e) if e.kind() == io::ErrorKind::TimedOut => Reply::error(TIMEOUT),
        Err(_) => Reply::error(INTERNAL),
    }
}

fn main() -> io::Result<()> {
    let mut module = Module::new("rust_echo", "1.3.0");
    module.max_concurrency = 8;
    module.on_parallel("read", |r| Reply::ok(r.body))?;
    module.on_parallel("read.execution", |r| {
        let limits = r
            .execution
            .map_or([0, 0], |e| [e.concurrency, e.queue_capacity]);
        Reply::ok(serde_json::to_vec(&limits).unwrap())
    })?;
    module.on_parallel("read.caller", |r| {
        Reply::ok(serde_json::to_vec(&r.source).unwrap())
    })?;
    module.on_parallel("read.denied", |r| Reply {
        code: -12,
        body: r.body,
    })?;
    module.on_parallel("read.slow", |r| {
        std::thread::sleep(Duration::from_millis(120));
        Reply::ok(r.body)
    })?;
    module.on_parallel("read.peer", forward("read", LIMIT))?;
    module.on_parallel("read.cycle", forward("read.peer", LIMIT))?;
    module.on_parallel("read.peer.caller", forward("read.caller", LIMIT))?;
    module.on_parallel("read.peer.denied", forward("read.denied", LIMIT))?;
    module.on_parallel(
        "read.peer.slow",
        forward("read.slow", Duration::from_millis(30)),
    )?;

    let last = Arc::new(Mutex::new(Vec::new()));
    let writer = last.clone();
    module.on_parallel("write", move |r| {
        if r.notify {
            *writer.lock().unwrap() = r.body;
        }
        Reply::default()
    })?;
    module.on_parallel("read.last", move |_| {
        Reply::ok(last.lock().unwrap().clone())
    })?;
    module.on_parallel("write.peer", |r| {
        match r.client.notify(PEER, "write", &r.body, LIMIT) {
            Ok(()) => Reply::default(),
            Err(_) => Reply::error(INTERNAL),
        }
    })?;
    module.run_with_config(|m, config| {
        let text = match config["greeting"].get("text") {
            None => "",
            Some(value) => value.as_str().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidData, "invalid greeting.text")
            })?,
        };
        let body = serde_json::to_vec(text)?;
        m.on_parallel("read.greeting", move |_| Reply::ok(body.clone()))?;
        m.on_parallel("read.peer.stream", stream_peer)?;
        m.on_parallel("read.peer.mux", mux_peer)?;
        m.on_mux("open.mux", 8, |session, params, stream| {
            if session != b"{}" || params != b"{}" {
                return Err(xbus_module::INVALID_ARG);
            }
            echo(stream, true)
        })?;
        m.on_stream("open.echo", |_, stream| echo(stream, false))
    })
}

fn echo(stream: &mut xbus_module::DuplexStream, allow_idle: bool) -> Result<(), i32> {
    let mut buf = [0; 8192];
    loop {
        let n = match stream.read(&mut buf, LIMIT) {
            Err(TIMEOUT) if allow_idle && !stream.cancelled() => continue,
            result => result?,
        };
        if n == 0 {
            return Ok(());
        }
        stream.write(&buf[..n])?;
    }
}

// One JSON request with a binary prefix fits inside the initial stream window.
fn stream_peer(r: Request) -> Reply {
    let Ok(mut s) = r.client.open_stream(PEER, "open.echo", b"{}", LIMIT) else {
        return Reply::error(INTERNAL);
    };
    round_trip(&mut s, r.body)
}

fn mux_peer(r: Request) -> Reply {
    let Ok(mux) = r.client.open_mux(PEER, "open.mux", b"{}", LIMIT, 8) else {
        return Reply::error(INTERNAL);
    };
    let Ok(mut slow) = mux.open(b"{}", LIMIT) else {
        return Reply::error(INTERNAL);
    };
    if slow.write(&vec![0; 64 << 10]).is_err() {
        return Reply::error(INTERNAL);
    }
    let Ok(mut fast) = mux.open(b"{}", LIMIT) else {
        return Reply::error(INTERNAL);
    };
    if round_trip(&mut fast, r.body.clone()).code != 0 {
        return Reply::error(INTERNAL);
    }
    slow.cancel();
    let Ok(mut again) = mux.open(b"{}", LIMIT) else {
        return Reply::error(INTERNAL);
    };
    round_trip(&mut again, r.body)
}

fn round_trip(s: &mut xbus_module::DuplexStream, body: Vec<u8>) -> Reply {
    let packet = [&[0, 255][..], &body].concat();
    if s.write(&packet).and_then(|_| s.finish()).is_err() {
        return Reply::error(INTERNAL);
    }
    let mut echo = vec![0; packet.len() + 1];
    let mut pos = 0;
    while pos < echo.len() {
        match s.read(&mut echo[pos..], LIMIT) {
            Ok(0) if echo[..pos] == packet => return Reply::ok(body),
            Ok(0) | Err(_) => break,
            Ok(n) => pos += n,
        }
    }
    Reply::error(INTERNAL)
}
