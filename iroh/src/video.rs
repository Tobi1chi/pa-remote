//! One dedicated MoQ connection to the same authenticated endpoint. Its ALPN
//! and stream ownership differ from the reliable Hub connection.
use super::{DIRECT, RELAY, VIDEO, VIDEO_PATH};
use futures_lite::StreamExt;
type Output = mpsc::Sender<(u8, Vec<u8>)>;
use anyhow::{Context, Result, ensure};
use iroh::{Endpoint, EndpointId};
use moq_net::{Timescale, Timestamp, clock, frame::Frame, origin, track};
use moq_transport_iroh::{ALPN, Transport, versions};
use tokio::sync::mpsc;

const BROADCAST: &str = "pa/browser";
const TRACK: &str = "avc/annexb";

async fn publish(transport: Transport, frames: &mut mpsc::Receiver<Vec<u8>>) -> Result<()> {
    let (origin, clock_driver) = origin::Producer::new(origin::Config::default());
    let route = origin.route(BROADCAST, origin::RouteOptions::hidden())?;
    let track = route
        .broadcast()
        .create_track(
            TRACK,
            track::Info::default()
                .with_timescale(Timescale::MILLI)
                .with_max_age(std::time::Duration::from_millis(500)),
        )
        .context("video track unavailable")?;
    route.announce()?;
    let (_session, driver) = moq_net::Server::new()
        .with_versions(versions())
        .with_publisher(origin.consume())
        .accept(clock::Instant::now(), transport)
        .await?;
    let encode = async {
        let start = std::time::Instant::now();
        let mut stamp = 0;
        let mut group: Option<moq_net::group::Producer> = None;
        while let Some(bytes) = frames.recv().await {
            if bytes.len() < 2 {
                continue;
            }
            stamp = (stamp + 1).max(start.elapsed().as_millis() as u64);
            let key = bytes[0] == 1;
            let frame = Frame::new(Timestamp::from_millis(stamp)?, bytes);
            if key {
                if let Some(g) = group.take() {
                    g.finish()?;
                }
                group = Some(track.append_group(frame)?);
            } else if let Some(g) = &mut group {
                g.write_frame(frame)?;
            }
        }
        Ok(())
    };
    tokio::select! {e=clock::run(clock_driver)=>Err(e.into()), e=clock::run(driver)=>Err(e.into()),r=encode=>r}
}

async fn subscribe(transport: Transport, frames: &Output) -> Result<()> {
    let (origin, clock_driver) = origin::Producer::new(origin::Config::default());
    let (_session, driver) = moq_net::Client::new()
        .with_versions(versions())
        .with_subscriber(origin.clone())
        .connect(clock::Instant::now(), transport)
        .await?;
    let receive = async {
        let remote = origin
            .consume()
            .follow(BROADCAST, None)?
            .available()
            .await?
            .context("no video source")?;
        let mut sub = remote.track(TRACK)?.subscribe(None).await?;
        while let Some(mut group) = sub.recv_group().await? {
            loop {
                // A newer random-access group supersedes a late one. Losing
                // old pictures is expected for live video and does not end a call.
                let frame = match group.read_frame().await {
                    Ok(Some(f)) => f,
                    Ok(None)
                    | Err(moq_net::Error::Stream(
                        moq_net::StreamError::Old | moq_net::StreamError::Evicted,
                    )) => break,
                    Err(e) => return Err(e.into()),
                };
                ensure!(frame.payload.len() <= super::VIDEO_LIMIT, "oversized frame");
                frames
                    .send((VIDEO, frame.payload.to_vec()))
                    .await
                    .context("video closed")?;
            }
        }
        Ok(())
    };
    tokio::select! {e=clock::run(clock_driver)=>Err(e.into()), e=clock::run(driver)=>Err(e.into()),r=receive=>r}
}

pub async fn run(
    ep: &Endpoint,
    peer: EndpointId,
    listen: bool,
    mut uploads: mpsc::Receiver<Vec<u8>>,
    downloads: Output,
) -> Result<()> {
    loop {
        let _result = if listen {
            let incoming = ep.accept().await.context("endpoint closed")?;
            let Ok(conn) = incoming.await else { continue };
            if conn.remote_id() != peer || conn.alpn() != ALPN {
                conn.close(1u32.into(), b"unpaired");
                continue;
            }
            let observe = async {
                let mut paths = conn.paths_stream();
                let mut last = 0;
                loop {
                    if let Some(p) = conn.paths().iter().find(|p| p.is_selected()) {
                        let path = if p.is_ip() { DIRECT } else { RELAY };
                        if path != last {
                            downloads
                                .send((VIDEO_PATH, vec![path]))
                                .await
                                .context("monitor closed")?;
                            last = path;
                        }
                    }
                    paths.next().await.context("video path closed")?;
                }
                #[allow(unreachable_code)]
                Ok::<(), anyhow::Error>(())
            };
            let send = async { publish(Transport::new(conn.clone())?, &mut uploads).await };
            tokio::select! {r=observe=>r,r=send=>r}
        } else {
            uploads.recv().await.context("controller closed")?;
            async {
                let conn = ep.connect(peer, ALPN).await?;
                subscribe(Transport::new(conn)?, &downloads).await
            }
            .await
        };
        // A clean track EOF must clear the native subscriber just like an error.
        downloads
            .send((VIDEO, Vec::new()))
            .await
            .context("video closed")?;
    }
}
