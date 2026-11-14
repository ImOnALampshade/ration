//! Small blocking Unix-socket client for the daemon protocol, used by
//! `enter`, `hook`, `status` and the TUI.
//!
//! Connect and read timeouts default to [`CONNECT_TIMEOUT`] /
//! [`READ_TIMEOUT`] (≤ 200 ms, DESIGN.md §7) so hooks stay fast. Callers that
//! legitimately wait (e.g. `enter` while queued, the TUI's subscription) call
//! [`Client::set_read_timeout`]. Every received line is checked for the
//! protocol version; a mismatch is [`ClientError::ProtoMismatch`].
//!
//! All errors mean the same thing to callers: fail open.

use std::io::{BufRead, BufReader, ErrorKind, Write};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::{Duration, Instant};

use ration_proto::{ProtoError, Request, Response, MAX_LINE_BYTES};

/// Default connect timeout.
pub const CONNECT_TIMEOUT: Duration = Duration::from_millis(200);
/// Default per-read (and per-write) timeout.
pub const READ_TIMEOUT: Duration = Duration::from_millis(200);

/// Why talking to the daemon failed.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// No socket, or nothing listening on it.
    #[error("daemon not running ({0})")]
    NotRunning(#[source] std::io::Error),
    /// Connect, read or write exceeded its timeout.
    #[error("timed out talking to the daemon")]
    Timeout,
    /// Daemon speaks a different protocol version.
    #[error("protocol mismatch (client {ours}, daemon {theirs})")]
    ProtoMismatch { ours: u32, theirs: u32 },
    /// The daemon closed the connection.
    #[error("daemon closed the connection")]
    Closed,
    /// A line could not be encoded/decoded.
    #[error("bad message: {0}")]
    Protocol(#[source] ProtoError),
    /// Any other I/O error.
    #[error("{0}")]
    Io(#[source] std::io::Error),
}

impl From<ProtoError> for ClientError {
    fn from(e: ProtoError) -> Self {
        match e {
            ProtoError::VersionMismatch { ours, theirs } => ClientError::ProtoMismatch { ours, theirs },
            other => ClientError::Protocol(other),
        }
    }
}

fn io_err(e: std::io::Error) -> ClientError {
    match e.kind() {
        ErrorKind::WouldBlock | ErrorKind::TimedOut => ClientError::Timeout,
        ErrorKind::NotFound | ErrorKind::ConnectionRefused => ClientError::NotRunning(e),
        ErrorKind::BrokenPipe | ErrorKind::ConnectionReset | ErrorKind::UnexpectedEof => ClientError::Closed,
        _ => ClientError::Io(e),
    }
}

/// A connection to the daemon.
pub struct Client {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
    /// Partial line carried over a read timeout.
    pending: Vec<u8>,
}

impl Client {
    /// Connect with the default timeouts.
    pub fn connect(socket: &Path) -> Result<Client, ClientError> {
        Client::connect_with(socket, CONNECT_TIMEOUT, Some(READ_TIMEOUT))
    }

    /// Connect with an explicit connect timeout and read/write timeout
    /// (`None` = block forever).
    pub fn connect_with(
        socket: &Path,
        connect_timeout: Duration,
        io_timeout: Option<Duration>,
    ) -> Result<Client, ClientError> {
        let stream = connect_unix_timeout(socket, connect_timeout)?;
        stream.set_read_timeout(io_timeout).map_err(io_err)?;
        stream
            .set_write_timeout(Some(io_timeout.unwrap_or(connect_timeout)))
            .map_err(io_err)?;
        let writer = stream.try_clone().map_err(io_err)?;
        Ok(Client {
            reader: BufReader::new(stream),
            writer,
            pending: Vec::new(),
        })
    }

    /// Change the read timeout (`None` = block until a line arrives).
    pub fn set_read_timeout(&mut self, timeout: Option<Duration>) -> Result<(), ClientError> {
        self.reader.get_ref().set_read_timeout(timeout).map_err(io_err)
    }

    /// Send one request line.
    pub fn send(&mut self, req: &Request) -> Result<(), ClientError> {
        let line = ration_proto::encode_request(req)?;
        self.writer.write_all(line.as_bytes()).map_err(io_err)?;
        self.writer.flush().map_err(io_err)
    }

    /// Receive one response line (blocks up to the read timeout). A timeout
    /// keeps any partial line, so calling `recv` again is safe.
    pub fn recv(&mut self) -> Result<Response, ClientError> {
        loop {
            match self.reader.read_until(b'\n', &mut self.pending) {
                Ok(0) => return Err(ClientError::Closed),
                Ok(_) => {}
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(io_err(e)),
            }
            if self.pending.len() > MAX_LINE_BYTES {
                self.pending.clear();
                return Err(ClientError::Protocol(ProtoError::TooLong(MAX_LINE_BYTES + 1)));
            }
            if self.pending.last() != Some(&b'\n') {
                // EOF in the middle of a line.
                self.pending.clear();
                return Err(ClientError::Closed);
            }
            let line = std::mem::take(&mut self.pending);
            let text = String::from_utf8_lossy(&line);
            if text.trim().is_empty() {
                continue;
            }
            return Ok(ration_proto::decode_response(&text)?);
        }
    }

    /// Send a request and wait for one response.
    pub fn request(&mut self, req: &Request) -> Result<Response, ClientError> {
        self.send(req)?;
        self.recv()
    }

    /// The underlying stream (e.g. to poll its fd from the TUI).
    #[allow(dead_code)] // used by tests / kept as API
    pub fn stream(&self) -> &UnixStream {
        self.reader.get_ref()
    }
}

/// One-shot: connect with default timeouts, send `req`, return the first
/// response.
pub fn request(socket: &Path, req: &Request) -> Result<Response, ClientError> {
    Client::connect(socket)?.request(req)
}

/// Non-blocking connect with a deadline. Unix-domain connects either finish
/// immediately or fail with `EAGAIN` when the listen backlog is full; retry
/// those until the deadline.
fn connect_unix_timeout(path: &Path, timeout: Duration) -> Result<UnixStream, ClientError> {
    use rustix::io::Errno;
    use rustix::net::{AddressFamily, SocketAddrUnix, SocketFlags, SocketType};

    let deadline = Instant::now() + timeout;
    let addr = SocketAddrUnix::new(path).map_err(|e| ClientError::Io(e.into()))?;
    let fd = rustix::net::socket_with(
        AddressFamily::UNIX,
        SocketType::STREAM,
        SocketFlags::NONBLOCK | SocketFlags::CLOEXEC,
        None,
    )
    .map_err(|e| ClientError::Io(e.into()))?;
    loop {
        match rustix::net::connect(&fd, &addr) {
            Ok(()) => break,
            Err(Errno::INTR) => continue,
            Err(Errno::AGAIN) | Err(Errno::INPROGRESS) | Err(Errno::ALREADY) => {
                if Instant::now() >= deadline {
                    return Err(ClientError::Timeout);
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(Errno::ISCONN) => break,
            Err(e) => return Err(io_err(e.into())),
        }
    }
    rustix::io::ioctl_fionbio(&fd, false).map_err(|e| ClientError::Io(e.into()))?;
    Ok(UnixStream::from(fd))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Write};
    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;

    fn sock(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ration-client-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = dir.join(name);
        let _ = std::fs::remove_file(&p);
        p
    }

    /// Serve one connection: for each request line, write `reply(line)`.
    fn serve(path: &Path, reply: impl Fn(&str) -> Vec<String> + Send + 'static) -> std::thread::JoinHandle<()> {
        let l = UnixListener::bind(path).unwrap();
        std::thread::spawn(move || {
            let (s, _) = l.accept().unwrap();
            let mut w = s.try_clone().unwrap();
            let mut r = BufReader::new(s);
            let mut line = String::new();
            while r.read_line(&mut line).unwrap_or(0) > 0 {
                for out in reply(&line) {
                    w.write_all(out.as_bytes()).unwrap();
                }
                line.clear();
            }
        })
    }

    #[test]
    fn round_trip() {
        let p = sock("rt.sock");
        let h = serve(&p, |line| {
            assert_eq!(ration_proto::decode_request(line).unwrap(), Request::Status);
            vec![
                ration_proto::encode_response(&Response::Queued { position: 1 }).unwrap(),
                ration_proto::encode_response(&Response::Ok).unwrap(),
            ]
        });
        let mut c = Client::connect(&p).unwrap();
        assert_eq!(c.request(&Request::Status).unwrap(), Response::Queued { position: 1 });
        assert_eq!(c.recv().unwrap(), Response::Ok);
        drop(c);
        h.join().unwrap();
    }

    #[test]
    fn version_mismatch() {
        let p = sock("mm.sock");
        let h = serve(&p, |_| vec!["{\"proto\":999,\"type\":\"ok\"}\n".to_string()]);
        let err = request(&p, &Request::Status).unwrap_err();
        assert!(matches!(err, ClientError::ProtoMismatch { theirs: 999, .. }), "{err:?}");
        h.join().unwrap();
    }

    #[test]
    fn not_running() {
        let p = sock("missing.sock");
        assert!(matches!(Client::connect(&p), Err(ClientError::NotRunning(_))));
        // A stale socket file with no listener.
        drop(UnixListener::bind(&p).unwrap());
        assert!(matches!(Client::connect(&p), Err(ClientError::NotRunning(_))));
    }

    #[test]
    fn read_timeout_and_partial_line() {
        let p = sock("slow.sock");
        let l = UnixListener::bind(&p).unwrap();
        let h = std::thread::spawn(move || {
            let (mut s, _) = l.accept().unwrap();
            let line = ration_proto::encode_response(&Response::Ok).unwrap();
            let (a, b) = line.split_at(5);
            s.write_all(a.as_bytes()).unwrap();
            std::thread::sleep(Duration::from_millis(400));
            s.write_all(b.as_bytes()).unwrap();
            std::thread::sleep(Duration::from_millis(50));
        });
        let mut c = Client::connect(&p).unwrap();
        let t = Instant::now();
        assert!(matches!(c.recv(), Err(ClientError::Timeout)));
        assert!(t.elapsed() < Duration::from_millis(390));
        c.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        assert_eq!(c.recv().unwrap(), Response::Ok);
        h.join().unwrap();
        assert!(matches!(c.recv(), Err(ClientError::Closed)));
    }
}
