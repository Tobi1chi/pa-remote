//! One authenticated Hub path per Iroh connection. Discovery is private:
//! exchange short-lived EndpointAddr values through the existing Noise route.
use anyhow::{Context, Result, ensure};
use futures_lite::StreamExt;
use iroh::{
    Endpoint, EndpointAddr,
    endpoint::{Connection, presets},
};
use noq::StreamAffinity;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::{Duration, timeout},
};

const ALPN: &[u8] = b"openpa/hub/2";
const LIMIT: usize = 32768;
const DATA: u8 = 0;
const ADDRESS: u8 = 1;
const DIRECT: u8 = 2;
const RELAY: u8 = 3;
const LOCAL_ONLY: u8 = 4;

// Local pipe: kind, then big endian u32 byte count. No control bytes from
// the network are ever interpreted as address or transport state.
async fn read(input: &mut (impl AsyncRead + Unpin)) -> Result<Vec<u8>> {
    let size = input.read_u32().await? as usize;
    ensure!(size <= LIMIT, "oversized packet");
    let mut bytes = vec![0; size];
    input.read_exact(&mut bytes).await?;
    Ok(bytes)
}
async fn write(output: &mut (impl AsyncWrite + Unpin), kind: u8, bytes: &[u8]) -> Result<()> {
    ensure!(bytes.len() <= LIMIT, "oversized packet");
    let mut frame = Vec::with_capacity(bytes.len() + 5);
    frame.push(kind);
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(bytes);
    output.write_all(&frame).await?;
    output.flush().await?;
    Ok(())
}

async fn connect(
    input: &mut (impl AsyncRead + Unpin),
    output: &mut (impl AsyncWrite + Unpin),
    listen: bool,
    relay_only: bool,
) -> Result<(Endpoint, Connection)> {
    let mut builder = Endpoint::builder(presets::N0).clear_address_lookup();
    if listen {
        builder = builder.alpns(vec![ALPN.to_vec()]);
    }
    if relay_only {
        builder = builder.clear_ip_transports();
    }
    let ep = builder.bind().await?;
    if !listen {
        write(output, ADDRESS, ep.id().to_string().as_bytes()).await?;
    }
    ensure!(input.read_u8().await? == ADDRESS, "missing peer");
    let remote = read(input).await?;
    let conn = if listen {
        let peer = std::str::from_utf8(&remote)?.parse::<iroh::EndpointId>()?;
        if relay_only {
            ep.online().await;
        } else {
            let _ = timeout(Duration::from_secs(3), ep.online()).await;
        }
        let addr = ep.addr();
        ensure!(!addr.addrs.is_empty(), "no address");
        write(output, ADDRESS, &serde_json::to_vec(&addr)?).await?;
        loop {
            let incoming = ep.accept().await.context("endpoint closed")?;
            if let Ok(conn) = incoming.await {
                if conn.remote_id() == peer {
                    break conn;
                }
                conn.close(1u32.into(), b"unpaired");
            }
        }
    } else {
        let addr: EndpointAddr = serde_json::from_slice(&remote)?;
        ep.connect(addr, ALPN).await?
    };
    Ok((ep, conn))
}

pub async fn run(
    mut input: impl AsyncRead + Unpin,
    mut output: impl AsyncWrite + Unpin,
    listen: bool,
    relay_only: bool,
) -> Result<()> {
    let limit = Duration::from_secs(20);
    let (_endpoint, conn) =
        timeout(limit, connect(&mut input, &mut output, listen, relay_only)).await??;
    let (mut tx, mut rx) = if listen {
        timeout(limit, conn.accept_bi()).await??
    } else {
        conn.open_bi().await?
    };
    let mut paths = conn.paths_stream();
    let mut last = 0;
    let pinned = std::cell::Cell::new(None);
    let (outgoing, mut queue) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
    let receive = async {
        loop {
            let bytes = read(&mut rx).await?;
            outgoing.send(bytes).await.context("pipe closed")?;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let upload = async {
        loop {
            let kind = input.read_u8().await?;
            ensure!(kind == DATA || kind == LOCAL_ONLY, "bad packet kind");
            let data = read(&mut input).await?;
            if kind == LOCAL_ONLY {
                // Keep retransmissions off relays too. If this path disappears,
                // close the stream and let the Hub recover via its durable cursor.
                let id = conn
                    .paths()
                    .iter()
                    .find(|p| p.is_selected() && p.is_ip())
                    .context("direct required")?
                    .id();
                tx.set_affinity(StreamAffinity::Sticky(id))?;
                pinned.set(Some(id));
            }
            tx.write_all(&(data.len() as u32).to_be_bytes()).await?;
            tx.write_all(&data).await?;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let deliver = async {
        loop {
            if let Some(id) = pinned.get() {
                ensure!(
                    conn.paths()
                        .iter()
                        .any(|p| p.id() == id && p.is_selected() && p.is_ip()),
                    "protected path lost"
                );
            }
            let route = conn
                .paths()
                .iter()
                .find(|p| p.is_selected())
                .map(|p| if p.is_ip() { DIRECT } else { RELAY });
            if let Some(kind) = route
                && kind != last
            {
                write(&mut output, kind, &[]).await?;
                last = kind;
            }
            tokio::select! {
                update=paths.next()=>{update.context("paths closed")?;},
                bytes=queue.recv()=>{write(&mut output,DATA,&bytes.context("closed")?).await?;}
            }
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    tokio::select! {r=receive=>r,r=upload=>r,r=deliver=>r,_=conn.closed()=>Ok(())}
}

// Mobile supplies an owned AF_UNIX socket. No TCP listener, file paths or
// application credentials are exposed to another app.
#[cfg(unix)]
#[unsafe(no_mangle)]
pub extern "C" fn pa_iroh_start(fd: i32) {
    use std::os::{fd::FromRawFd, unix::net::UnixStream};
    let socket = unsafe { UnixStream::from_raw_fd(fd) };
    std::thread::spawn(move || {
        let Ok(runtime) = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
        else {
            return;
        };
        let _ = runtime.block_on(async move {
            socket.set_nonblocking(true)?;
            let stream = tokio::net::UnixStream::from_std(socket)?;
            let (r, w) = stream.into_split();
            run(r, w, false, false).await
        });
    });
}
#[cfg(target_os = "android")]
#[unsafe(no_mangle)]
pub extern "system" fn Java_dev_paopen_pa_1mobile_HubPeer_startNative(
    _env: *mut std::ffi::c_void,
    _instance: *mut std::ffi::c_void,
    fd: i32,
) {
    pa_iroh_start(fd);
}
