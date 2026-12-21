use super::*;
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full, Limited};
use hyper::{
    Request, Response,
    body::{Bytes, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::{
    fs,
    io::Write,
    os::unix::fs::{OpenOptionsExt, PermissionsExt},
    path::Path as FilePath,
};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{handshake::derive_accept_key, protocol::Role},
};

pub fn persist(path: &FilePath, data: &[u8]) -> Result<()> {
    let tmp = path.with_extension(format!("{}.tmp", id()));
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    f.write_all(data)?;
    f.sync_all()?;
    fs::rename(tmp, path)?;
    Ok(())
}
fn ips() -> Vec<String> {
    let mut ips: Vec<_> = netdev::get_interfaces()
        .into_iter()
        .filter(|i| {
            i.is_up()
                && !i.is_loopback()
                && !["utun", "tun", "tailscale", "docker", "br-", "veth"]
                    .iter()
                    .any(|p| i.name.starts_with(p))
        })
        .flat_map(|i| i.ipv4)
        .map(|i| i.addr())
        .filter(|ip| ip.is_private())
        .map(|ip| ip.to_string())
        .collect();
    ips.sort_by_key(|ip| {
        if ip.starts_with("192.168.") {
            0
        } else if ip.starts_with("10.") {
            1
        } else {
            2
        }
    });
    if ips.is_empty() {
        ips.push("127.0.0.1".into())
    }
    ips
}
pub fn identity(dir: &FilePath) -> Result<(Keys, V, TlsAcceptor)> {
    fs::create_dir_all(dir)?;
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    let path = dir.join("host.key");
    if !path.exists() {
        let kp = noise().generate_keypair()?;
        persist(
            &path,
            &serde_json::to_vec(
                &json!({"privateKey":URL_SAFE_NO_PAD.encode(kp.private),"publicKey":URL_SAFE_NO_PAD.encode(kp.public)}),
            )?,
        )?
    }
    let v: V = serde_json::from_slice(&fs::read(&path)?)?;
    let public = text(&v, "publicKey").to_string();
    let secret = URL_SAFE_NO_PAD.decode(text(&v, "privateKey"))?;
    let key = URL_SAFE_NO_PAD.decode(&public)?;
    ensure!(
        secret.len() == 32 && key.len() == 32,
        "invalid host identity"
    );
    let crt = dir.join("lan-tls.crt");
    let pem = dir.join("lan-tls.key");
    if !crt.exists() && !pem.exists() {
        let mut names = ips();
        names.extend([
            "localhost".into(),
            "pa-remote.local".into(),
            "127.0.0.1".into(),
            "::1".into(),
        ]);
        let generated = rcgen::generate_simple_self_signed(names)?;
        persist(&pem, generated.signing_key.serialize_pem().as_bytes())?;
        persist(&crt, generated.cert.pem().as_bytes())?;
    }
    let cert = CertificateDer::from_pem_file(crt)?;
    let info = json!({"publicKey":public,"fingerprint":&hash(&key)[..16],"certFingerprint":hash(&cert),"roomId":hash(&[key.as_slice(),b"pa-remote-room-v1"].concat())});
    let cfg = rustls::ServerConfig::builder_with_provider(iroh_relay::tls::default_provider())
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![cert], PrivateKeyDer::from_pem_file(pem)?)?;
    Ok((
        Keys {
            public,
            secret,
            device: String::new(),
        },
        info,
        TlsAcceptor::from(Arc::new(cfg)),
    ))
}
#[derive(Clone)]
pub struct Net {
    pub cfg: Arc<Config>,
    pub keys: Keys,
    pub info: V,
    pub events: Events,
    pub http: reqwest::Client,
}
impl Net {
    pub async fn listen(&mut self, tls: TlsAcceptor) -> Result<()> {
        let addr = &self.cfg.lan;
        let bind = if addr.starts_with(':') {
            format!("0.0.0.0{addr}")
        } else {
            addr.clone()
        };
        let listener = tokio::net::TcpListener::bind(bind).await?;
        let port = listener.local_addr()?.port();
        let scheme = if self.cfg.plain { "http" } else { "https" };
        self.info["lanPort"] = json!(port);
        self.info["lanScheme"] = json!(scheme);
        self.info["lanUrls"] = json!(
            ips()
                .iter()
                .map(|ip| format!("{scheme}://{ip}:{port}"))
                .collect::<Vec<_>>()
        );
        self.info["relayUrl"] = json!(self.cfg.relay);
        let net = self.clone();
        tokio::spawn(async move {
            while let Ok((s, _)) = listener.accept().await {
                let net = net.clone();
                let tls = tls.clone();
                let _ = s.set_nodelay(true);
                tokio::spawn(async move {
                    if net.cfg.plain {
                        net.serve(s).await
                    } else if let Ok(Ok(t)) = timeout(Duration::from_secs(10), tls.accept(s)).await
                    {
                        net.serve(t).await
                    }
                });
            }
        });
        Ok(())
    }
    async fn serve(self, s: impl AsyncRead + AsyncWrite + Send + Unpin + 'static) {
        let svc = service_fn(move |r| self.clone().route(r));
        let _ = hyper::server::conn::http1::Builder::new()
            .timer(hyper_util::rt::TokioTimer::new())
            .header_read_timeout(Duration::from_secs(10))
            .serve_connection(TokioIo::new(s), svc)
            .with_upgrades()
            .await;
    }
    async fn route(self, mut req: Request<Incoming>) -> Result<Response<Full<Bytes>>> {
        let path = req.uri().path();
        if path == "/pa-remote/health" {
            return Ok(Response::builder().header("content-type","application/json").body(Full::new(Bytes::from(json!({"ok":true,"publicKey":self.info["publicKey"],"fingerprint":self.info["fingerprint"],"roomId":self.info["roomId"]}).to_string())))?);
        }
        let ws = req
            .headers()
            .get("upgrade")
            .is_some_and(|s| s.as_bytes().eq_ignore_ascii_case(b"websocket"));
        if ws && (path == "/pa-remote/noise" || path.starts_with("/pa-app/")) {
            let key = derive_accept_key(
                req.headers()
                    .get("sec-websocket-key")
                    .context("no key")?
                    .as_bytes(),
            );
            let tunnel = path == "/pa-remote/noise";
            let direct = if tunnel {
                None
            } else {
                Some(
                    proxy::websocket(
                        &self.cfg.dsh,
                        &req.uri().to_string(),
                        req.headers().clone(),
                        "",
                    )
                    .await?,
                )
            };
            let up = hyper::upgrade::on(&mut req);
            tokio::spawn(async move {
                if let Ok(stream) = up.await {
                    let ws =
                        WebSocketStream::from_raw_socket(TokioIo::new(stream), Role::Server, None)
                            .await;
                    if let Some(remote) = direct {
                        let (a, b) = ws.split();
                        let (c, d) = remote.split();
                        tokio::select! {_=b.forward(c)=>(),_=d.forward(a)=>()}
                    } else {
                        let (a, b) = Pipe::pair();
                        start(a, "lan", self.keys, true, self.events);
                        let _ = socket(ws, b, false).await;
                    }
                }
            });
            return Ok(Response::builder()
                .status(101)
                .header("connection", "Upgrade")
                .header("upgrade", "websocket")
                .header("sec-websocket-accept", key)
                .body(Full::new(Bytes::new()))?);
        }
        if !path.starts_with("/pa-app/") {
            return Ok(Response::builder()
                .status(404)
                .body(Full::new(Bytes::new()))?);
        }
        let (parts, body) = req.into_parts();
        let data = Limited::new(body, 50 << 20)
            .collect()
            .await
            .map_err(|_| anyhow::anyhow!("body too large"))?
            .to_bytes();
        let response = proxy::request(
            &self,
            &parts.uri.to_string(),
            parts.method,
            parts.headers,
            data,
            "",
            "",
        )
        .await?;
        let mut out = Response::builder().status(response.status());
        *out.headers_mut().unwrap() = response.headers().clone();
        out = out.header("connection", "close");
        Ok(out.body(Full::new(response.bytes().await?))?)
    }
    pub async fn room(self, active: Arc<AtomicBool>) {
        let mut delay = 1;
        loop {
            let _ = self.connected(&active).await;
            if active.swap(false, Ordering::Relaxed) {
                delay = 1
            }
            tokio::time::sleep(Duration::from_secs(delay)).await;
            delay = (delay * 2).min(30);
        }
    }
    async fn connected(&self, active: &AtomicBool) -> Result<()> {
        let url = format!(
            "{}/room/{}?role=host",
            self.cfg.relay,
            text(&self.info, "roomId")
        );
        let mut ws = timeout(
            Duration::from_secs(15),
            dial(
                &url,
                &std::env::var("PA_REMOTE_RELAY_TOKEN").unwrap_or_default(),
                "",
            ),
        )
        .await??;
        active.store(true, Ordering::Relaxed);
        let mut peers = HashMap::<String, mpsc::Sender<(u8, Vec<u8>)>>::new();
        let (tx, mut rx) = mpsc::channel(256);
        let mut ping = tokio::time::interval(Duration::from_secs(30));
        let mut last = Instant::now();
        loop {
            let msg = tokio::select! {
                _ = ping.tick() => {
                    ensure!(last.elapsed() < Duration::from_secs(90),"relay timeout");
                    ws.send(Message::Ping(Default::default())).await?;
                    continue;
                }
                Some(msg) = rx.recv() => {ws.send(msg).await?;continue}
                msg = ws.next() => msg.context("relay closed")??,
            };
            last = Instant::now();
            if msg.is_close() {
                return Ok(());
            }
            let Message::Text(t) = msg else { continue };
            let e: V = serde_json::from_str(&t)?;
            let peer = text(&e, "peer").to_owned();
            match kind(&e) {
                "ping" => ws.send(Message::text(r#"{"t":"pong"}"#)).await?,
                "peer.closed" => {
                    peers.remove(&peer);
                }
                "blob" if !peer.is_empty() => {
                    let Ok(data) = STANDARD.decode(text(&e, "blob")) else {
                        continue;
                    };
                    peers.retain(|_, v| !v.is_closed());
                    let input = peers.entry(peer.clone()).or_insert_with(|| {
                        let (a, mut b) = Pipe::pair();
                        start(a, "relay", self.keys.clone(), true, self.events.clone());
                        let output = tx.clone();
                        tokio::spawn(async move {
                            while let Some((_, buf)) = b.input.recv().await {
                                let msg = Message::text(
                                    json!({"t":"blob","peer":peer,"blob":STANDARD.encode(buf)})
                                        .to_string(),
                                );
                                if output.send(msg).await.is_err() {
                                    break;
                                }
                            }
                        });
                        b.output
                    });
                    let _ = input.send((DATA, data)).await;
                }
                _ => {}
            }
        }
    }
}
pub fn ipc(path: &FilePath, tx: mpsc::Sender<Rpc>) -> Result<()> {
    use std::os::unix::fs::FileTypeExt;
    if let Ok(meta) = fs::symlink_metadata(path) {
        ensure!(meta.file_type().is_socket(), "invalid IPC path");
        fs::remove_file(path)?
    }
    let listener = tokio::net::UnixListener::bind(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
    let token = Arc::new(std::env::var("PA_REMOTE_IPC_TOKEN")?);
    ensure!(!token.is_empty(), "missing IPC token");
    tokio::spawn(async move {
        while let Ok((s, _)) = listener.accept().await {
            let token = token.clone();
            let tx = tx.clone();
            tokio::spawn(async move {
                let (r, mut w) = s.into_split();
                let mut line = String::new();
                timeout(
                    Duration::from_secs(5),
                    BufReader::new(r).read_line(&mut line),
                )
                .await??;
                let e: V = serde_json::from_str(&line)?;
                let (send, recv) = oneshot::channel();
                let result = if text(&e, "token") == *token {
                    tx.send(Rpc {
                        text: text(&e, "method").into(),
                        params: e["params"].clone(),
                        send,
                    })
                    .await
                    .map_err(|_| anyhow::anyhow!("stopped"))?;
                    recv.await?
                } else {
                    Err(anyhow::anyhow!("unauthorized"))
                };
                let reply = match result {
                    Ok(v) => json!({"id":e["id"],"ok":true,"result":v}),
                    Err(err) => json!({"id":e["id"],"ok":false,"error":err.to_string()}),
                };
                w.write_all(format!("{reply}\n").as_bytes()).await?;
                Ok::<(), anyhow::Error>(())
            });
        }
    });
    Ok(())
}
