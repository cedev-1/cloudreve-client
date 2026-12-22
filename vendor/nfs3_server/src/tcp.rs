use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UnixListener, UnixStream};
use tokio::sync::mpsc;
use tracing::{debug, error, info};

// Cloudreve fork: how many connections are served at once; the kernel uses
// one per mount.
const MAX_CONNECTIONS: usize = 64;

// Cloudreve fork: see `handle_forever`.
// Same values on macOS and Linux.
const EMFILE: i32 = 24;
const ENFILE: i32 = 23;

use crate::context::RPCContext;
use crate::rpcwire::{SocketMessageHandler, write_fragment};
use crate::transaction_tracker::{Cleaner, TransactionTracker};
use crate::units::KIBIBYTE;
use crate::vfs::adapters::ReadOnlyAdapter;
use crate::vfs::{NfsFileSystem, NfsReadFileSystem};

/// Cloudreve fork: what the server accepts connections on. A Unix socket
/// in a private directory is reachable by its owner alone, unlike a
/// loopback port.
enum Listener {
    Tcp(TcpListener),
    Unix(UnixListener),
}

/// A NFS Tcp Connection Handler
pub struct NFSTcpListener<T: NfsFileSystem + 'static> {
    listener: Listener,
    port: u16,
    arcfs: Arc<T>,
    mount_signal: Option<mpsc::Sender<bool>>,
    export_name: Arc<String>,
    transaction_tracker: Arc<TransactionTracker>,
    file_handle_converter: crate::vfs::handle::FileHandleConverter,
    stop_notify: Arc<tokio::sync::Notify>,
    // Cloudreve fork: see `caller_policy`.
    caller_policy: Option<Arc<crate::caller_policy::CallerPolicy>>,
    // Cloudreve fork: flipped when the listener is dropped (its serving
    // task aborted), so every connection it accepted stops too instead of
    // answering the kernel forever from a detached task.
    closed: tokio::sync::watch::Sender<bool>,
}

/// One accepted connection.
enum Socket {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl<T: NfsFileSystem + 'static> Drop for NFSTcpListener<T> {
    fn drop(&mut self) {
        self.stop_notify.notify_waiters();
        self.closed.send_replace(true);
    }
}

#[must_use]
pub fn generate_host_ip(hostnum: u16) -> String {
    format!(
        "127.88.{}.{}",
        ((hostnum >> 8) & 0xFF) as u8,
        (hostnum & 0xFF) as u8
    )
}

/// processes an established socket
pub(crate) async fn process_socket<IO, T>(
    mut socket: IO,
    context: RPCContext<T>,
) -> Result<(), anyhow::Error>
where
    IO: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + 'static,
    T: NfsFileSystem + 'static,
{
    let (mut message_handler, mut socksend, mut msgrecvchan) =
        SocketMessageHandler::new(context.clone());

    tokio::spawn(async move {
        loop {
            if let Err(e) = message_handler.read().await {
                debug!("Message loop broken due to {e}");
                break;
            }
        }
    });
    let mut buf = vec![0u8; 128 * KIBIBYTE as usize].into_boxed_slice();
    loop {
        tokio::select! {
            result = socket.read(&mut buf) => {
                match result {
                    Ok(0) => {
                        return Ok(());
                    }
                    Ok(n) => {
                        // Cloudreve fork: an error means the message handler
                        // gave up on this connection (upstream ignored it).
                        socksend.write_all(&buf[..n]).await?;
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => {
                        debug!("Message handling closed : {e}");
                        return Err(e.into());
                    }
                }
            },
            reply = msgrecvchan.recv() => {
                match reply {
                    Some(Err(e)) => {
                        debug!("Message handling closed : {e}");
                        return Err(e);
                    }
                    Some(Ok(msg)) => {
                        if let Err(e) = write_fragment(&mut socket, msg).await {
                            error!("Write error {e}");
                        }
                    }
                    None => {
                        return Err(anyhow::anyhow!("Unexpected socket context termination"));
                    }
                }
            }
        }
    }
}

pub trait NFSTcp: Send + Sync {
    /// Gets the true listening port. Useful if the bound port number is 0
    fn get_listen_port(&self) -> u16;

    /// Gets the true listening IP. Useful on windows when the IP may be random
    fn get_listen_ip(&self) -> IpAddr;

    /// Sets a mount listener. A "true" signal will be sent on a mount
    /// and a "false" will be sent on an unmount
    fn set_mount_listener(&mut self, signal: mpsc::Sender<bool>);

    /// Loops forever and never returns handling all incoming connections.
    fn handle_forever(&self) -> impl Future<Output = io::Result<()>> + Send;
}

impl<RO> NFSTcpListener<ReadOnlyAdapter<RO>>
where
    RO: NfsReadFileSystem + 'static,
{
    /// Create a new `NFSTcpListener` with a read-only file system.
    ///
    /// It binds to a ipstr of the form [ip address]:port. For instance,
    /// "127.0.0.1:12000". `fs` is an instance of an implementation
    /// of [`NfsReadFileSystem`].
    pub async fn bind_ro(ipstr: &str, fs: RO) -> io::Result<Self> {
        Self::bind(ipstr, ReadOnlyAdapter::new(fs)).await
    }
}

impl<T: NfsFileSystem + 'static> NFSTcpListener<T> {
    /// Create a new `NFSTcpListener`.
    ///
    /// It binds to a ipstr of the form [ip address]:port. For instance,
    /// "127.0.0.1:12000". `fs` is an instance of an implementation
    /// of [`NfsFileSystem`].
    pub async fn bind(ipstr: &str, fs: T) -> io::Result<Self> {
        Self::bind_inner(ipstr, fs, None).await
    }

    /// Create a new `NFSTcpListener` with a specific generation number.
    ///
    /// The generation number is embedded in file handles and used to detect
    /// stale handles from previous server instances. When multiple NFS server
    /// instances share the same generation number, file handles remain valid
    /// across all instances (e.g. behind a load balancer).
    pub async fn bind_with_generation(
        ipstr: &str,
        fs: T,
        generation_number: u64,
    ) -> io::Result<Self> {
        Self::bind_inner(ipstr, fs, Some(generation_number)).await
    }

    async fn bind_inner(ipstr: &str, fs: T, generation_number: Option<u64>) -> io::Result<Self> {
        let (ip, port) = ipstr.split_once(':').ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "IP Address must be of form ip:port",
            )
        })?;
        let port = port.parse::<u16>().map_err(|_| {
            io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "Port not in range 0..=65535",
            )
        })?;

        let arcfs: Arc<T> = Arc::new(fs);

        if ip == "auto" {
            let mut num_tries_left = 32;

            for try_ip in 1u16.. {
                let ip = generate_host_ip(try_ip);

                let result = Self::bind_internal(&ip, port, arcfs.clone(), generation_number).await;

                match result {
                    Err(_) => {
                        if num_tries_left == 0 {
                            return result;
                        }
                        num_tries_left -= 1;
                    }
                    Ok(_) => {
                        return result;
                    }
                }
            }
            unreachable!(); // Does not detect automatically that loop above never terminates.
        } else {
            // Otherwise, try this.
            Self::bind_internal(ip, port, arcfs, generation_number).await
        }
    }

    async fn bind_internal(
        ip: &str,
        port: u16,
        arcfs: Arc<T>,
        generation_number: Option<u64>,
    ) -> io::Result<Self> {
        let ipstr = format!("{ip}:{port}");
        let listener = TcpListener::bind(&ipstr).await?;
        info!("Listening on {:?}", &ipstr);

        let port = match listener.local_addr().expect("failed to get local address") {
            SocketAddr::V4(s) => s.port(),
            SocketAddr::V6(s) => s.port(),
        };

        Ok(Self::with_listener(Listener::Tcp(listener), port, arcfs, generation_number))
    }

    /// Cloudreve fork: like [`Self::bind_with_generation`], on a Unix
    /// stream socket created at `path` (which must not exist yet). There
    /// is no port: `get_listen_port` answers 0.
    pub fn bind_unix(path: &std::path::Path, fs: T, generation_number: u64) -> io::Result<Self> {
        let listener = UnixListener::bind(path)?;
        info!("Listening on {}", path.display());
        Ok(Self::with_listener(Listener::Unix(listener), 0, Arc::new(fs), Some(generation_number)))
    }

    /// The next connection and a name for it, unique to the connection: the
    /// transaction tracker tells retransmissions apart by (name, xid).
    /// `None` for one whose peer is already gone.
    async fn accept(&self) -> io::Result<Option<(Socket, String)>> {
        match &self.listener {
            Listener::Tcp(listener) => {
                let (socket, _) = listener.accept().await?;
                // Cloudreve fork: upstream `expect`ed here; a peer already gone
                // (reset right after connecting) panicked the whole server.
                let Ok(peer) = socket.peer_addr() else {
                    debug!("dropping a connection whose peer is already gone");
                    return Ok(None);
                };
                Ok(Some((Socket::Tcp(socket), peer.to_string())))
            }
            Listener::Unix(listener) => {
                static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
                let (socket, _) = listener.accept().await?;
                let id = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Ok(Some((Socket::Unix(socket), format!("unix:{id}"))))
            }
        }
    }

    fn with_listener(
        listener: Listener,
        port: u16,
        arcfs: Arc<T>,
        generation_number: Option<u64>,
    ) -> Self {
        let file_handle_converter = generation_number.map_or_else(
            crate::vfs::handle::FileHandleConverter::new,
            crate::vfs::handle::FileHandleConverter::with_generation_number,
        );

        Self {
            listener,
            port,
            arcfs,
            mount_signal: None,
            export_name: Arc::from("/".to_string()),
            transaction_tracker: Self::new_transaction_tracker(),
            stop_notify: Arc::new(tokio::sync::Notify::new()),
            file_handle_converter,
            caller_policy: None,
            closed: tokio::sync::watch::channel(false).0,
        }
    }

    fn new_transaction_tracker() -> Arc<TransactionTracker> {
        const TRANSACTION_LIFETIME: Duration = Duration::from_secs(60);
        const MAX_ACTIVE_TRANSACTIONS: u16 = 256;
        const TRANSACTION_TRIM_THRESHOLD: usize = 2048;

        Arc::new(TransactionTracker::new(
            TRANSACTION_LIFETIME,
            MAX_ACTIVE_TRANSACTIONS,
            TRANSACTION_TRIM_THRESHOLD,
        ))
    }

    /// Cloudreve fork: restricts who this server answers — see
    /// [`crate::caller_policy::CallerPolicy`].
    pub fn set_caller_policy(&mut self, policy: crate::caller_policy::CallerPolicy) {
        self.caller_policy = Some(Arc::new(policy));
    }

    /// Sets an optional NFS export name.
    ///
    /// - `export_name`: The desired export name without slashes.
    ///
    /// Example: Name `foo` results in the export path `/foo`.
    /// Default path is `/` if not set.
    pub fn with_export_name<S: AsRef<str>>(&mut self, export_name: S) {
        self.export_name = Arc::new(format!(
            "/{}",
            export_name
                .as_ref()
                .trim_end_matches('/')
                .trim_start_matches('/')
        ));
    }
}

impl<T: NfsFileSystem + 'static> NFSTcp for NFSTcpListener<T> {
    /// Gets the true listening port. Useful if the bound port number is 0
    fn get_listen_port(&self) -> u16 {
        self.port
    }

    fn get_listen_ip(&self) -> IpAddr {
        match &self.listener {
            Listener::Tcp(listener) => listener
                .local_addr()
                .expect("failed to get local address")
                .ip(),
            Listener::Unix(_) => IpAddr::V4(std::net::Ipv4Addr::LOCALHOST),
        }
    }

    /// Sets a mount listener. A "true" signal will be sent on a mount
    /// and a "false" will be sent on an unmount
    fn set_mount_listener(&mut self, signal: mpsc::Sender<bool>) {
        self.mount_signal = Some(signal);
    }

    /// Loops forever and never returns handling all incoming connections.
    async fn handle_forever(&self) -> io::Result<()> {
        let cleaner_future = Cleaner::new(
            self.transaction_tracker.clone(),
            Duration::from_secs(10),
            Arc::clone(&self.stop_notify),
        )
        .run();
        tokio::spawn(cleaner_future);

        let places = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
        loop {
            // Cloudreve fork: upstream returned on the first accept error,
            // silently killing the server — EMFILE (a GUI app starts with
            // 256 descriptors) or a connection reset before accept returned
            // were enough. Every accept error is per-attempt: log, back off
            // (so EMFILE does not spin), keep serving.
            let (socket, client_addr) = match self.accept().await {
                Ok(Some(accepted)) => accepted,
                Ok(None) => continue,
                Err(err) => {
                    let backoff = if matches!(err.raw_os_error(), Some(code) if code == EMFILE || code == ENFILE) {
                        Duration::from_millis(500)
                    } else {
                        Duration::from_millis(50)
                    };
                    error!("accept failed, retrying in {backoff:?}: {err}");
                    tokio::time::sleep(backoff).await;
                    continue;
                }
            };
            let Ok(place) = Arc::clone(&places).try_acquire_owned() else {
                debug!("refusing a connection: {MAX_CONNECTIONS} are open already");
                continue;
            };
            let context = RPCContext {
                local_port: self.port,
                client_addr,
                auth: nfs3_types::rpc::auth_unix::default(),
                vfs: self.arcfs.clone(),
                mount_signal: self.mount_signal.clone(),
                export_name: self.export_name.clone(),
                transaction_tracker: self.transaction_tracker.clone(),
                file_handle_converter: self.file_handle_converter,
                caller_policy: self.caller_policy.clone(),
            };
            debug!("Accepting connection from {}", context.client_addr);
            debug!("Accepting socket {:?}", context);
            let mut closed = self.closed.subscribe();
            tokio::spawn(async move {
                let _place = place;
                let serve = async {
                    match socket {
                        Socket::Tcp(socket) => {
                            let _ = socket.set_nodelay(true);
                            process_socket(socket, context).await
                        }
                        Socket::Unix(socket) => process_socket(socket, context).await,
                    }
                };
                tokio::select! {
                    _ = serve => {}
                    _ = closed.wait_for(|c| *c) => {}
                }
            });
        }
    }
}
