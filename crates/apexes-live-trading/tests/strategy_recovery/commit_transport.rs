//! Test-only cleartext PostgreSQL wire relay for F04.05. Match the actual
//! selected transaction, not unrelated commits on pooled connections.
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Notify,
    task::JoinHandle,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fault {
    Before,
    After,
    CancelStaging,
    CancelBefore,
    CancelAfter,
}

impl Fault {
    pub(super) fn committed(self) -> bool {
        matches!(self, Self::After | Self::CancelAfter)
    }

    pub(super) fn cancellation(self) -> bool {
        matches!(
            self,
            Self::CancelStaging | Self::CancelBefore | Self::CancelAfter
        )
    }
}

#[derive(Default)]
struct Evidence {
    marker: &'static [u8],
    attempts: AtomicUsize,
    stage_interruptions: AtomicUsize,
    server_commits: AtomicUsize,
    hit: Notify,
    release: Notify,
    closed: Notify,
}

pub(super) struct Relay {
    pub(super) url: String,
    evidence: Arc<Evidence>,
    task: JoinHandle<()>,
}

impl Relay {
    pub(super) async fn start(url: &str, fault: Fault) -> Self {
        Self::start_matching(url, fault, b"INSERT INTO strategy_checkpoint_batch VALUES").await
    }

    pub(super) async fn start_startup_claim(url: &str, fault: Fault) -> Self {
        Self::start_matching(url, fault, b"INSERT INTO strategy_checkpoint_startup_claim").await
    }

    pub(super) async fn start_ems_migration(url: &str, fault: Fault) -> Self {
        assert_ne!(fault, Fault::CancelStaging);
        Self::start_matching(url, fault, b"CREATE TABLE IF NOT EXISTS parent_orders").await
    }

    async fn start_matching(url: &str, fault: Fault, marker: &'static [u8]) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        assert!(url.contains("localhost:5432"));
        let url = format!(
            "{}&sslmode=disable",
            url.replace("localhost:5432", &address.to_string())
        );
        let evidence = Arc::new(Evidence {
            marker,
            ..Evidence::default()
        });
        let shared = evidence.clone();
        let task = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (client, _) = accepted.unwrap();
                        let shared = shared.clone();
                        connections.spawn(async move {
                            // A dropped connection is the intentional injected fault.
                            let _ = relay(client, fault, shared).await;
                        });
                    }
                    Some(_) = connections.join_next(), if !connections.is_empty() => {}
                }
            }
        });
        Self {
            url,
            evidence,
            task,
        }
    }

    pub(super) async fn hit(&self) {
        self.evidence.hit.notified().await;
    }

    pub(super) async fn release(&self) {
        self.evidence.release.notify_one();
        self.evidence.closed.notified().await;
    }

    pub(super) fn verify(&self, fault: Fault) {
        assert_eq!(
            self.evidence.attempts.load(Ordering::SeqCst),
            usize::from(fault != Fault::CancelStaging)
        );
        assert_eq!(
            self.evidence.stage_interruptions.load(Ordering::SeqCst),
            usize::from(fault == Fault::CancelStaging)
        );
        assert_eq!(
            self.evidence.server_commits.load(Ordering::SeqCst),
            usize::from(fault.committed())
        );
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn packet<R: AsyncRead + Unpin>(reader: &mut R, tagged: bool) -> io::Result<Vec<u8>> {
    let mut header = vec![0; if tagged { 5 } else { 4 }];
    reader.read_exact(&mut header).await?;
    let start = usize::from(tagged);
    let length = u32::from_be_bytes(header[start..].try_into().unwrap()) as usize;
    if !(4..=64 * 1024 * 1024).contains(&length) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid PostgreSQL frame",
        ));
    }
    let original = header.len();
    header.resize(original + length - 4, 0);
    reader.read_exact(&mut header[original..]).await?;
    Ok(header)
}

async fn interrupt(evidence: &Evidence, fault: Fault) {
    evidence.hit.notify_one();
    if fault.cancellation() {
        evidence.release.notified().await;
    }
}

async fn forward_client<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    mut reader: R,
    mut writer: W,
    target: &AtomicBool,
    committing: &AtomicBool,
    fault: Fault,
    evidence: &Evidence,
) -> io::Result<()> {
    let startup = packet(&mut reader, false).await?;
    // Protocol 3.0 startup only. No TLS negotiation or cancellation request.
    if startup.get(4..8) != Some(&[0, 3, 0, 0]) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "expected cleartext startup",
        ));
    }
    writer.write_all(&startup).await?;
    loop {
        let frame = packet(&mut reader, true).await?;
        let payload = &frame[5..];
        if matches!(frame[0], b'P' | b'Q')
            && payload
                .windows(evidence.marker.len())
                .any(|w| w == evidence.marker)
        {
            target.store(true, Ordering::SeqCst);
        }
        if frame[0] == b'Q' && payload == b"COMMIT\0" && target.load(Ordering::SeqCst) {
            evidence.attempts.fetch_add(1, Ordering::SeqCst);
            if !fault.committed() {
                interrupt(evidence, fault).await;
                return Ok(());
            }
            committing.store(true, Ordering::SeqCst);
        }
        writer.write_all(&frame).await?;
    }
}

async fn forward_server<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    mut reader: R,
    mut writer: W,
    target: &AtomicBool,
    committing: &AtomicBool,
    fault: Fault,
    evidence: &Evidence,
) -> io::Result<()> {
    loop {
        let frame = packet(&mut reader, true).await?;
        // Interrupt the selected INSERT after the server executes
        // it but before SQLx can acknowledge the still-uncommitted INSERT.
        if fault == Fault::CancelStaging
            && target.load(Ordering::SeqCst)
            && frame[0] == b'C'
            && &frame[5..] == b"INSERT 0 1\0"
        {
            evidence.stage_interruptions.fetch_add(1, Ordering::SeqCst);
            interrupt(evidence, fault).await;
            return Ok(());
        }
        // CommandComplete means PostgreSQL executed COMMIT, but the client
        // receives neither it nor the following ReadyForQuery message.
        if committing.load(Ordering::SeqCst) && frame[0] == b'C' && &frame[5..] == b"COMMIT\0" {
            evidence.server_commits.fetch_add(1, Ordering::SeqCst);
            interrupt(evidence, fault).await;
            return Ok(());
        }
        writer.write_all(&frame).await?;
    }
}

async fn relay(client: TcpStream, fault: Fault, evidence: Arc<Evidence>) -> io::Result<()> {
    let server = TcpStream::connect("127.0.0.1:5432").await?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    let (client_reader, client_writer) = client.into_split();
    let (server_reader, server_writer) = server.into_split();
    let target = AtomicBool::new(false);
    let committing = AtomicBool::new(false);
    let result = tokio::select! {
        r = forward_client(client_reader, server_writer, &target, &committing, fault, &evidence) => r,
        r = forward_server(server_reader, client_writer, &target, &committing, fault, &evidence) => r,
    };
    if target.load(Ordering::SeqCst) {
        evidence.closed.notify_one();
    }
    result
}
