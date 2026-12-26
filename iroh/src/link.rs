//! All physical paths carry independently authenticated Noise records.
//! The shared session only sees plaintext from an authenticated path.
use super::*;
use anyhow::bail;
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use futures_util::SinkExt;
use serde_json::{Value as V, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_tungstenite::{
    WebSocketStream,
    tungstenite::{Message, client::IntoClientRequest, handshake::client::Request},
};
type Packet = (u8, Vec<u8>);
pub struct Pipe {
    pub input: mpsc::Receiver<Packet>,
    pub output: mpsc::Sender<Packet>,
}
impl Pipe {
    pub fn pair() -> (Self, Self) {
        let (a, b) = mpsc::channel(1024);
        let (c, d) = mpsc::channel(128);
        (
            Self {
                input: d,
                output: a,
            },
            Self {
                input: b,
                output: c,
            },
        )
    }
    pub async fn recv(&mut self) -> Result<Packet> {
        self.input.recv().await.context("path closed")
    }
    pub async fn send(&self, tag: u8, data: Vec<u8>) -> Result<()> {
        self.output.send((tag, data)).await?;
        Ok(())
    }
}
pub fn id() -> String {
    let mut b = [0; 16];
    getrandom::fill(&mut b).expect("OS entropy");
    URL_SAFE_NO_PAD.encode(b)
}
pub fn text<'a>(e: &'a V, k: &str) -> &'a str {
    e[k].as_str().unwrap_or("")
}
pub fn kind(e: &V) -> &str {
    text(e, "t")
}
pub fn hash(b: &[u8]) -> String {
    Sha256::digest(b)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}
pub fn noise() -> snow::Builder<'static> {
    snow::Builder::new("Noise_IK_25519_ChaChaPoly_SHA256".parse().unwrap())
}
#[derive(Clone)]
pub struct Keys {
    pub secret: Vec<u8>,
    pub public: String,
    pub device: String,
}
pub struct Path {
    pub id: String,
    pub route: &'static str,
    pub device: String,
    pub key: String,
    pub tx: mpsc::Sender<Packet>,
    cancel: tokio::sync::watch::Sender<bool>,
}
impl Path {
    pub fn write(&self, data: &[u8], local: bool) -> Result<()> {
        self.tx
            .try_send((if local { LOCAL_ONLY } else { DATA }, data.to_vec()))
            .map_err(|_| {
                self.cancel.send_replace(true);
                anyhow::anyhow!("path busy")
            })?;
        Ok(())
    }
    pub fn media(&self, tag: u8, data: Vec<u8>) {
        if self.route.starts_with("iroh-") && self.tx.capacity() > 112 {
            let _ = self.tx.try_send((tag, data));
        }
    }
}
pub enum Event {
    Up(Path),
    Packet(String, u8, Vec<u8>),
    Lost(String),
}
pub type Events = mpsc::Sender<Event>;
pub struct Attempt {
    pub id: String,
    pub raw: mpsc::Sender<Packet>,
}
pub fn start(
    mut io: Pipe,
    route: &'static str,
    keys: Keys,
    listen: bool,
    events: Events,
) -> Attempt {
    let name = id();
    let result = Attempt {
        id: name.clone(),
        raw: io.output.clone(),
    };
    tokio::spawn(async move {
        let run = async {
            let (mut route, mut hs) = (
                route,
                noise()
                    .prologue(b"pa-remote-v1")?
                    .local_private_key(&keys.secret)?,
            );
            let pinned = URL_SAFE_NO_PAD.decode(&keys.public)?;
            if !listen {
                hs = hs.remote_public_key(&pinned)?
            }
            let mut handshake = if listen {
                hs.build_responder()?
            } else {
                hs.build_initiator()?
            };
            let mut buf = vec![0; 65535];
            let perform = async {
                if route == "iroh" {
                    loop {
                        let (tag, data) = io.recv().await?;
                        match tag {
                            ADDRESS => events.send(Event::Packet(name.clone(), tag, data)).await?,
                            DIRECT | RELAY => {
                                route = path_name(tag);
                                break;
                            }
                            _ => bail!("unexpected handshake record"),
                        }
                    }
                }
                if !listen {
                    let n = handshake.write_message(
                        &serde_json::to_vec(
                            &json!({"deviceId":keys.device,"client":"pa-mobile","chunks":true}),
                        )?,
                        &mut buf,
                    )?;
                    io.send(DATA, buf[..n].to_vec()).await?;
                }
                let (tag, data) = io.recv().await?;
                ensure!(tag == DATA, "expected handshake");
                let n = handshake.read_message(&data, &mut buf)?;
                let meta: V = serde_json::from_slice(&buf[..n])?;
                if listen {
                    let n = handshake.write_message(
                        &serde_json::to_vec(
                            &json!({"ok":true,"v":1,"chunks":true,"hostFp":&hash(&pinned)[..16]}),
                        )?,
                        &mut buf,
                    )?;
                    io.send(DATA, buf[..n].to_vec()).await?;
                } else {
                    ensure!(meta["ok"] == true, "unauthorized")
                }
                Ok::<_, anyhow::Error>(meta)
            };
            let meta = timeout(Duration::from_secs(25), perform).await??;
            let device = if listen {
                text(&meta, "deviceId").to_string()
            } else {
                keys.device
            };
            let key =
                URL_SAFE_NO_PAD.encode(handshake.get_remote_static().context("missing peer key")?);
            let mut state = handshake.into_transport_mode()?;
            let (tx, mut rx) = mpsc::channel::<Packet>(1024);
            let (cancel, mut stop) = tokio::sync::watch::channel(false);
            let mut partial = Vec::new();
            let chunks = meta["chunks"] == true;
            events
                .send(Event::Up(Path {
                    id: name.clone(),
                    route,
                    device,
                    key,
                    tx,
                    cancel,
                }))
                .await?;
            loop {
                tokio::select! {
                    Ok(())=stop.changed()=>break,
                    out=rx.recv()=>{
                        let Some((tag,data))=out else{break};
                        if tag!=DATA && tag!=LOCAL_ONLY {
                            io.send(tag,data).await?;
                        } else if data.len()<=65519 {
                            let n=state.write_message(&data,&mut buf)?;
                            io.send(tag,buf[..n].to_vec()).await?;
                        } else {
                            // v1 traffic can race hub.ready. Split large records
                            // only with a peer which advertised support in Noise IK.
                            ensure!(chunks && data.len()<=12<<20,"oversized legacy record");
                            for (idx,bytes) in data.chunks(16000).enumerate(){
                                let mut part=vec![1,u8::from((idx+1)*16000>=data.len())];
                                part.extend(bytes);
                                let n=state.write_message(&part,&mut buf)?;
                                io.send(tag,buf[..n].to_vec()).await?;
                            }
                        }
                    }
                    input=io.input.recv()=>{
                        let Some((tag,mut data))=input else{break};
                        if tag==DATA{
                            let n=state.read_message(&data,&mut buf)?;
                            data=if chunks && n>=2 && buf[0]==1 {
                                ensure!(partial.len()+n-2<=12<<20,"oversized legacy message");
                                partial.extend_from_slice(&buf[2..n]);
                                if buf[1]==0 {continue}
                                std::mem::take(&mut partial)
                            }else{buf[..n].to_vec()};
                        }
                        events.send(Event::Packet(name.clone(),tag,data)).await?;
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        };
        let _ = run.await;
        let _ = events.send(Event::Lost(name)).await;
    });
    result
}
pub fn path_name(tag: u8) -> &'static str {
    if tag == DIRECT {
        "iroh-direct"
    } else {
        "iroh-relay"
    }
}
pub fn upgrade(keys: Keys, listen: bool, relay_only: bool, events: Events) -> Attempt {
    let (a, b) = Pipe::pair();
    tokio::spawn(crate::quic(b, listen, relay_only));
    start(a, "iroh", keys, listen, events)
}
pub async fn socket<T: AsyncRead + AsyncWrite + Unpin>(
    mut ws: WebSocketStream<T>,
    mut io: Pipe,
    relay: bool,
) -> Result<()> {
    loop {
        tokio::select! {
        out=io.input.recv()=>{
        let Some((_,b))=out else{let _=ws.close(None).await;return Ok(())};
        let msg=if relay{Message::text(json!({"t":"blob","blob":STANDARD.encode(b)}).to_string())}else{Message::binary(b)};
        ws.send(msg).await?
        }
        msg=ws.next()=>match msg.transpose()?{
        Some(Message::Binary(b)) if !relay=>io.send(DATA,b.to_vec()).await?,
        Some(Message::Text(t)) if relay=>{
        let env:V=serde_json::from_str(&t)?;
        match kind(&env){"ping"=>ws.send(Message::text(r#"{"t":"pong"}"#)).await?,"blob"=>io.send(DATA,STANDARD.decode(text(&env,"blob"))?).await?,_=>{}}
        }
        Some(Message::Close(_))|None=>return Ok(()),
        _=>{}
        }
        }
    }
}
pub fn ws_url(url: &str) -> String {
    url.replacen("http", "ws", 1)
}
pub fn ws_request(url: &str, token: &str) -> Result<Request> {
    let mut req = ws_url(url).into_client_request()?;
    if !token.is_empty() {
        req.headers_mut()
            .insert("authorization", format!("Bearer {token}").parse()?);
    }
    Ok(req)
}
pub async fn dial(
    url: &str,
    token: &str,
    pin: &str,
) -> Result<WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>> {
    let req = ws_request(url, token)?;
    let tls = if pin.is_empty() {
        None
    } else {
        let cfg = rustls::ClientConfig::builder_with_provider(iroh_relay::tls::default_provider())
            .with_safe_default_protocol_versions()?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Pinned(pin.to_lowercase())))
            .with_no_client_auth();
        Some(tokio_tungstenite::Connector::Rustls(Arc::new(cfg)))
    };
    Ok(
        tokio_tungstenite::connect_async_tls_with_config(req, None, true, tls)
            .await?
            .0,
    )
}
use rustls::{
    DigitallySignedStruct, Error, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, ServerName, UnixTime},
};
#[derive(Debug)]
struct Pinned(String);
impl ServerCertVerifier for Pinned {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if hash(cert.as_ref()) != self.0 {
            return Err(Error::General("paired certificate changed".into()));
        }
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls12_signature(
            m,
            c,
            d,
            &iroh_relay::tls::default_provider().signature_verification_algorithms,
        )
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        rustls::crypto::verify_tls13_signature(
            m,
            c,
            d,
            &iroh_relay::tls::default_provider().signature_verification_algorithms,
        )
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        iroh_relay::tls::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
