//! One authenticated Hub path per Iroh connection. Discovery is private:
//! exchange short-lived EndpointAddr values through the existing Noise route.
use anyhow::{Context, Result, ensure};
use futures_lite::StreamExt;
use iroh::{
    Endpoint, EndpointAddr,
    endpoint::{Connection, QuicTransportConfig, presets},
};
use noq::StreamAffinity;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    time::{Duration, timeout},
};

mod client;
mod files;
pub mod link;
pub mod session;
use link::Pipe;
pub const ALPN: &[u8] = b"openpa/hub/2";
const LIMIT: usize = 32768;
pub const DATA: u8 = 0;
pub const ADDRESS: u8 = 1;
pub const DIRECT: u8 = 2;
pub const RELAY: u8 = 3;
pub const LOCAL_ONLY: u8 = 4;
// Realtime Opus packets have their own sequence and timeline. Never put them
// on the reliable Hub replay queue or let an old packet wait behind a file.
pub const DATAGRAM: u8 = 5;
pub const VIDEO: u8 = 6;
pub const VIDEO_PATH: u8 = 7;
pub const VIDEO_LIMIT: usize = 2 * 1024 * 1024;
pub mod audio;
mod video;
pub const PCM: u8 = 8;

// Local pipe: kind, then big endian u32 byte count. No control bytes from
// the network are ever interpreted as address or transport state.
async fn read(input: &mut (impl AsyncRead + Unpin), limit: usize) -> Result<Vec<u8>> {
    let size = input.read_u32().await? as usize;
    ensure!(size <= limit, "oversized packet");
    let mut bytes = vec![0; size];
    input.read_exact(&mut bytes).await?;
    Ok(bytes)
}
async fn write(output: &mut (impl AsyncWrite + Unpin), kind: u8, bytes: &[u8]) -> Result<()> {
    ensure!(
        bytes.len() <= if kind == VIDEO { VIDEO_LIMIT } else { 12 << 20 },
        "oversized packet"
    );
    let mut frame = Vec::with_capacity(bytes.len() + 5);
    frame.push(kind);
    frame.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    frame.extend_from_slice(bytes);
    output.write_all(&frame).await?;
    output.flush().await?;
    Ok(())
}

async fn connect(
    port: &mut Pipe,
    listen: bool,
    relay_only: bool,
) -> Result<(Endpoint, Connection)> {
    // Detect a vanished endpoint before the call's reconnect grace expires.
    let config = QuicTransportConfig::builder()
        .keep_alive_interval(Duration::from_secs(4))
        .max_idle_timeout(Some(Duration::from_secs(10).try_into()?))
        .build();
    let mut builder = Endpoint::builder(presets::N0)
        .clear_address_lookup()
        .transport_config(config);
    if listen {
        builder = builder.alpns(vec![ALPN.to_vec(), moq_transport_iroh::ALPN.to_vec()]);
    }
    if relay_only {
        builder = builder.clear_ip_transports();
    }
    let ep = builder.bind().await?;
    if !listen {
        port.send(ADDRESS, ep.id().to_string().into_bytes()).await?;
    }
    let (tag, remote) = port.recv().await?;
    ensure!(tag == ADDRESS && remote.len() <= LIMIT, "missing peer");
    let conn = if listen {
        let peer = std::str::from_utf8(&remote)?.parse::<iroh::EndpointId>()?;
        if relay_only {
            ep.online().await;
        } else {
            let _ = timeout(Duration::from_secs(3), ep.online()).await;
        }
        let addr = ep.addr();
        ensure!(!addr.addrs.is_empty(), "no address");
        port.send(ADDRESS, serde_json::to_vec(&addr)?).await?;
        loop {
            let incoming = ep.accept().await.context("endpoint closed")?;
            if let Ok(conn) = incoming.await {
                if conn.remote_id() == peer && conn.alpn() == ALPN {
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

async fn quic(mut port: Pipe, listen: bool, relay_only: bool) -> Result<()> {
    let limit = Duration::from_secs(20);
    let (endpoint, conn) = timeout(limit, connect(&mut port, listen, relay_only)).await??;
    let (mut tx, mut rx) = if listen {
        timeout(limit, conn.accept_bi()).await??
    } else {
        conn.open_bi().await?
    };
    let mut uplink = None;
    let mut downlink = None;
    let mut paths = conn.paths_stream();
    let mut last = 0;
    let pinned = std::sync::Mutex::new(None);
    let Pipe { mut input, output } = port;
    let (outgoing, mut queue) = tokio::sync::mpsc::channel::<Vec<u8>>(8);
    let (video_tx, video_in) = tokio::sync::mpsc::channel(4);
    let (video_out, mut video_rx) = tokio::sync::mpsc::channel(4);
    let video = video::run(&endpoint, conn.remote_id(), listen, video_in, video_out);
    let receive = async {
        loop {
            let bytes = read(&mut rx, LIMIT).await?;
            outgoing.send(bytes).await.context("pipe closed")?;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let upload = async {
        loop {
            let (kind, data) = input.recv().await.context("path closed")?;
            if kind == VIDEO {
                if (listen && !data.is_empty()) || (!listen && data.is_empty()) {
                    let _ = video_tx.try_send(data);
                }
                continue;
            }
            if kind == PCM && !listen {
                if uplink.is_none() {
                    uplink = Some(audio::Uplink::new()?);
                }
                if let Some(packet) = uplink.as_mut().and_then(|codec| codec.packet(&data))
                    && conn.max_datagram_size().is_some_and(|n| packet.len() <= n)
                {
                    conn.send_datagram(packet.into())?;
                }
                continue;
            }
            if kind == DATAGRAM {
                if conn.max_datagram_size().is_some_and(|n| data.len() <= n) {
                    conn.send_datagram(data.into())?;
                }
                continue;
            }
            ensure!(kind == DATA || kind == LOCAL_ONLY, "bad packet kind");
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
                *pinned.lock().unwrap() = Some(id);
            }
            tx.write_all(&(data.len() as u32).to_be_bytes()).await?;
            tx.write_all(&data).await?;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let deliver = async {
        loop {
            if let Some(id) = *pinned.lock().unwrap() {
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
                output.send((kind, vec![])).await?;
                last = kind;
            }
            tokio::select! {
                Some((tag,frame))=video_rx.recv()=>{output.send((tag,frame)).await?;},
                update=paths.next()=>{update.context("paths closed")?;},
                packet=conn.read_datagram()=>{
                    let packet=packet?;
                    if listen {output.send((DATAGRAM,packet.to_vec())).await?;}
                    else {
                        if downlink.is_none(){downlink=Some(audio::Downlink::new()?);}
                        if let Some(data)=downlink.as_mut().and_then(|codec|codec.pcm(&packet)){
                            output.send((PCM,data)).await?;
                        }
                    }
                },
                bytes=queue.recv()=>{output.send((DATA,bytes.context("closed")?)).await?;}
            }
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let result = tokio::select! {
        r = receive => r,
        r = upload => r,
        r = deliver => r,
        _ = conn.closed() => Ok(()),
        r = video => r,
    };
    // Flush CONNECTION_CLOSE while the endpoint can still transmit.
    // Dropping the last endpoint alone leaves the remote waiting for idle timeout.
    conn.close(0u32.into(), b"retired");
    let _ = timeout(Duration::from_millis(500), endpoint.close()).await;
    result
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
            client::run(r, w).await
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
