//! Small blocking HTTP server for `GET /metrics`, on std::net only.
//!
//! A fixed pool of worker threads accepts connections from one listener.
//! Each connection gets one request and one response with
//! `Connection: close`. A client has `HEAD_DEADLINE` from accept to send the
//! request head (at most `MAX_HEAD` bytes), and the response must be written
//! within `WRITE_DEADLINE`. Before each read or write the socket timeout is
//! set to the time left, so a client that trickles bytes cannot extend it.
//! An idle or slow client therefore holds a worker for a bounded time, and
//! the other workers keep serving meanwhile.
//!
//! There is no limit on concurrent connections, so a flood of connections can
//! still keep all workers busy. Bind `metrics_listen` to a trusted interface
//! (e.g. 127.0.0.1 or a VPN address), never to a public one.

use std::io::ErrorKind;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use tierfs_core::Result;

use crate::Metrics;

const CONTENT_TYPE: &str = "application/openmetrics-text; version=1.0.0; charset=utf-8";
/// Worker threads, so one idle client cannot block the others.
const WORKERS: usize = 4;
/// Time from accept until the request head must be complete.
const HEAD_DEADLINE: Duration = Duration::from_secs(2);
/// Time to write a response.
const WRITE_DEADLINE: Duration = Duration::from_secs(5);
/// Bytes per write call, so the write deadline is checked between chunks.
const WRITE_CHUNK: usize = 64 * 1024;
/// Largest request head (request line and headers) we read.
const MAX_HEAD: usize = 8 * 1024;

/// Binds `addr` and serves `GET /metrics` on background threads. They run
/// until the process exits; the returned handle is that of a supervisor
/// thread that joins the workers.
pub fn serve(addr: impl ToSocketAddrs, metrics: Arc<Metrics>) -> Result<JoinHandle<()>> {
    let listener = TcpListener::bind(addr)?;
    serve_listener(listener, metrics)
}

/// Like [`serve`], on a listener the caller has bound already (e.g. on port 0,
/// to learn the port from `local_addr`).
pub fn serve_listener(listener: TcpListener, metrics: Arc<Metrics>) -> Result<JoinHandle<()>> {
    let mut workers = Vec::with_capacity(WORKERS);
    for i in 0..WORKERS {
        let listener = listener.try_clone()?;
        let metrics = metrics.clone();
        let handle = std::thread::Builder::new()
            .name(format!("tierfs-metrics-{i}"))
            .spawn(move || worker(listener, metrics))?;
        workers.push(handle);
    }
    let supervisor = std::thread::Builder::new()
        .name("tierfs-metrics".into())
        .spawn(move || {
            for w in workers {
                let _ = w.join();
            }
        })?;
    Ok(supervisor)
}

fn worker(listener: TcpListener, metrics: Arc<Metrics>) {
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                // Errors here concern one client (timeout, reset); the next
                // connection is unaffected.
                let _ = handle(stream, &metrics);
            }
            // E.g. out of file descriptors: back off instead of spinning.
            Err(_) => std::thread::sleep(Duration::from_millis(100)),
        }
    }
}

enum Head {
    Complete(Vec<u8>),
    TooLarge,
    TimedOut,
    Closed,
}

/// Time left until `deadline`, or `None` if it has passed.
fn remaining(deadline: Instant) -> Option<Duration> {
    deadline
        .checked_duration_since(Instant::now())
        .filter(|d| !d.is_zero())
}

fn is_timeout(e: &std::io::Error) -> bool {
    matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut)
}

/// Reads up to the end of the request head, giving up at `deadline`.
fn read_head(stream: &mut TcpStream, deadline: Instant) -> std::io::Result<Head> {
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    loop {
        let Some(left) = remaining(deadline) else {
            return Ok(Head::TimedOut);
        };
        stream.set_read_timeout(Some(left))?;
        let n = match stream.read(&mut chunk) {
            Ok(n) => n,
            Err(e) if is_timeout(&e) => return Ok(Head::TimedOut),
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        };
        if n == 0 {
            return Ok(Head::Closed);
        }
        buf.extend_from_slice(&chunk[..n]);
        if buf.len() > MAX_HEAD {
            return Ok(Head::TooLarge);
        }
        if buf.windows(4).any(|w| w == b"\r\n\r\n") || buf.windows(2).any(|w| w == b"\n\n") {
            return Ok(Head::Complete(buf));
        }
    }
}

fn handle(mut stream: TcpStream, metrics: &Metrics) -> std::io::Result<()> {
    let head = match read_head(&mut stream, Instant::now() + HEAD_DEADLINE)? {
        Head::Complete(h) => h,
        Head::Closed => return Ok(()),
        Head::TimedOut => {
            return respond_plain(&mut stream, "408 Request Timeout", "request timeout\n")
        }
        Head::TooLarge => return respond_plain(&mut stream, "400 Bad Request", "bad request\n"),
    };
    let head = String::from_utf8_lossy(&head);
    let mut parts = head.lines().next().unwrap_or("").split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let path = target.split('?').next().unwrap_or("");

    if path != "/metrics" {
        return respond_plain(&mut stream, "404 Not Found", "not found\n");
    }
    let with_body = match method {
        "GET" => true,
        "HEAD" => false,
        _ => {
            return respond_plain(
                &mut stream,
                "405 Method Not Allowed",
                "method not allowed\n",
            )
        }
    };
    match metrics.encode() {
        Ok(body) => respond(
            &mut stream,
            "200 OK",
            CONTENT_TYPE,
            body.as_bytes(),
            with_body,
        ),
        Err(e) => respond(
            &mut stream,
            "500 Internal Server Error",
            "text/plain",
            format!("{e}\n").as_bytes(),
            with_body,
        ),
    }
}

fn respond_plain(stream: &mut TcpStream, status: &str, body: &str) -> std::io::Result<()> {
    respond(stream, status, "text/plain", body.as_bytes(), true)
}

/// Writes the response, giving up after `WRITE_DEADLINE`.
fn respond(
    stream: &mut TcpStream,
    status: &str,
    content_type: &str,
    body: &[u8],
    with_body: bool,
) -> std::io::Result<()> {
    let deadline = Instant::now() + WRITE_DEADLINE;
    let mut out = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    if with_body {
        out.extend_from_slice(body);
    }
    let mut rest = &out[..];
    while !rest.is_empty() {
        let left = remaining(deadline).ok_or(ErrorKind::TimedOut)?;
        stream.set_write_timeout(Some(left))?;
        match stream.write(&rest[..rest.len().min(WRITE_CHUNK)]) {
            Ok(0) => return Err(ErrorKind::WriteZero.into()),
            Ok(n) => rest = &rest[n..],
            Err(e) if e.kind() == ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;
    use std::time::Instant;
    use tierfs_core::Layer;

    fn request(addr: SocketAddr, req: &str) -> String {
        let mut s = TcpStream::connect(addr).expect("connect");
        s.set_read_timeout(Some(Duration::from_secs(10)))
            .expect("timeout");
        s.write_all(req.as_bytes()).expect("write");
        let mut out = String::new();
        s.read_to_string(&mut out).expect("read");
        out
    }

    fn get(addr: SocketAddr, path: &str) -> String {
        request(addr, &format!("GET {path} HTTP/1.1\r\nHost: x\r\n\r\n"))
    }

    fn start(metrics: Arc<Metrics>) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let addr = listener.local_addr().expect("addr");
        serve_listener(listener, metrics).expect("serve");
        addr
    }

    #[test]
    fn serves_metrics_on_ephemeral_port() {
        let metrics = Arc::new(Metrics::new());
        metrics.read(Layer::L2, 1234);
        let addr = start(metrics.clone());

        let resp = get(addr, "/metrics");
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
        assert!(
            resp.contains("Content-Type: application/openmetrics-text"),
            "{resp}"
        );
        assert!(resp.contains("Connection: close"), "{resp}");
        assert!(
            resp.contains("tierfs_read_bytes_total{source=\"l2\",rule=\"untracked\"} 1234"),
            "{resp}"
        );
        assert!(resp.ends_with("# EOF\n"), "{resp}");

        // The server sees later updates.
        metrics.read(Layer::L2, 1);
        let resp = get(addr, "/metrics?x=1");
        assert!(
            resp.contains("tierfs_read_bytes_total{source=\"l2\",rule=\"untracked\"} 1235"),
            "{resp}"
        );
    }

    #[test]
    fn head_has_headers_but_no_body() {
        let addr = start(Arc::new(Metrics::new()));
        let resp = request(addr, "HEAD /metrics HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(resp.starts_with("HTTP/1.1 200 OK\r\n"), "{resp}");
        let (head, body) = resp.split_once("\r\n\r\n").expect("head");
        assert!(body.is_empty(), "{body}");
        let len: usize = head
            .lines()
            .find_map(|l| l.strip_prefix("Content-Length: "))
            .and_then(|v| v.parse().ok())
            .expect("content length");
        assert!(len > 100, "{head}");
    }

    #[test]
    fn errors() {
        let addr = start(Arc::new(Metrics::new()));
        assert!(get(addr, "/other").starts_with("HTTP/1.1 404"));
        let resp = request(addr, "POST /metrics HTTP/1.1\r\nContent-Length: 0\r\n\r\n");
        assert!(resp.starts_with("HTTP/1.1 405"), "{resp}");
        let big = format!(
            "GET /metrics HTTP/1.1\r\nX: {}\r\n\r\n",
            "a".repeat(MAX_HEAD + 10)
        );
        let mut s = TcpStream::connect(addr).expect("connect");
        // The server may close before reading everything; ignore write errors.
        let _ = s.write_all(big.as_bytes());
        let mut out = String::new();
        let _ = s.read_to_string(&mut out);
        assert!(out.is_empty() || out.starts_with("HTTP/1.1 400"), "{out}");
    }

    #[test]
    fn idle_client_does_not_block_others() {
        let addr = start(Arc::new(Metrics::new()));
        // More idle clients than one, but fewer than the pool.
        let _idle1 = TcpStream::connect(addr).expect("connect");
        let _idle2 = TcpStream::connect(addr).expect("connect");
        std::thread::sleep(Duration::from_millis(50));
        let started = Instant::now();
        let resp = get(addr, "/metrics");
        assert!(resp.starts_with("HTTP/1.1 200"), "{resp}");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "{:?}",
            started.elapsed()
        );
    }

    /// Reads the server's answer: the response text, or empty on EOF or
    /// reset. Returns it with the time it took.
    fn wait_answer(mut s: TcpStream) -> (String, Duration) {
        s.set_read_timeout(Some(HEAD_DEADLINE * 5))
            .expect("timeout");
        let started = Instant::now();
        let mut out = Vec::new();
        let _ = s.read_to_end(&mut out);
        (
            String::from_utf8_lossy(&out).into_owned(),
            started.elapsed(),
        )
    }

    fn assert_timed_out(answer: &str, elapsed: Duration) {
        assert!(
            answer.is_empty() || answer.starts_with("HTTP/1.1 408"),
            "{answer}"
        );
        assert!(
            elapsed >= HEAD_DEADLINE - Duration::from_millis(300),
            "{elapsed:?}"
        );
        assert!(
            elapsed < HEAD_DEADLINE + Duration::from_secs(1),
            "{elapsed:?}"
        );
    }

    #[test]
    fn idle_client_is_dropped_after_deadline() {
        let addr = start(Arc::new(Metrics::new()));
        let idle = TcpStream::connect(addr).expect("connect");
        let (answer, elapsed) = wait_answer(idle);
        assert_timed_out(&answer, elapsed);
    }

    #[test]
    fn trickling_client_is_dropped_after_deadline() {
        let addr = start(Arc::new(Metrics::new()));
        let s = TcpStream::connect(addr).expect("connect");
        let mut writer = s.try_clone().expect("clone");
        let trickler = std::thread::spawn(move || {
            // One byte every 100 ms, never finishing the head, for at most
            // 5 s; stops when the server has closed the connection.
            for _ in 0..50 {
                if writer.write_all(b"G").is_err() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        });
        let (answer, elapsed) = wait_answer(s);
        assert_timed_out(&answer, elapsed);
        trickler.join().expect("trickler");
    }

    #[test]
    fn serve_binds_address() {
        let metrics = Arc::new(Metrics::new());
        // Port 0 works through `serve` too; it just cannot report the port.
        serve("127.0.0.1:0", metrics).expect("serve");
    }
}
