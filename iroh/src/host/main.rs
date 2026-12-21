//! Single Rust sidecar. Login state is confined to an actor. Each path,
//! proxy stream and media capture has a bounded queue and a scoped lifetime.
mod browser;
mod business;
mod network;
mod proxy;
mod voice;
use anyhow::{Context, Result, bail, ensure};
use network::Net;
use pa_iroh::{
    ADDRESS, DATA, DATAGRAM, DIRECT, RELAY, VIDEO, VIDEO_PATH, link::*, session::DeviceSession,
};
use serde_json::{Value as V, json};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Duration, Instant, timeout},
};
use tokio_tungstenite::tungstenite::Message;

struct Config {
    dir: PathBuf,
    ipc: String,
    lan: String,
    plain: bool,
    relay: String,
    dsh: String,
    voice: String,
    display: String,
    width: usize,
    height: usize,
    fps: usize,
    cdp: usize,
    pattern: bool,
    relay_only: bool,
    allow: String,
}
impl Config {
    fn parse() -> Result<Self> {
        let mut args = std::env::args().skip(1);
        let mut opts = HashMap::new();
        while let Some(k) = args.next() {
            let name = k.trim_start_matches('-');
            let (k, v) = if let Some((k, v)) = name.split_once('=') {
                (k, v.to_string())
            } else if matches!(name, "plain-lan" | "browser-test-pattern") {
                (name, "true".into())
            } else {
                (name, args.next().context("missing argument")?)
            };
            opts.insert(k.to_owned(), v);
        }
        let get = |k: &str, d: &str| {
            opts.get(k)
                .map_or(d, |s| s.as_str())
                .trim_end_matches('/')
                .to_owned()
        };
        Ok(Self {
            dir: opts
                .get("state-dir")
                .context("missing state directory")?
                .into(),
            ipc: get("ipc-socket", ""),
            lan: get("lan-listen", ":8790"),
            plain: get("plain-lan", "") == "true",
            relay: get("relay-url", ""),
            dsh: get("dsh-upstream", "http://127.0.0.1:8765"),
            voice: get("voice-upstream", "ws://127.0.0.1:8787/ws"),
            display: get("browser-display", ":97"),
            width: get("browser-width", "1440").parse()?,
            height: get("browser-height", "900").parse()?,
            fps: get("browser-fps", "20").parse()?,
            cdp: get("browser-cdp", "47831").parse()?,
            pattern: get("browser-test-pattern", "") == "true",
            relay_only: std::env::var("PA_IROH_RELAY_ONLY").as_deref() == Ok("1"),
            allow: std::env::var("PA_REMOTE_HUB").unwrap_or_default(),
        })
    }
}
struct Rpc {
    text: String,
    params: V,
    send: oneshot::Sender<Result<V>>,
}
#[derive(Clone)]
struct Output {
    owner: String,
    id: String,
    tx: mpsc::Sender<(String, String, Payload)>,
}
enum Payload {
    Envelope(V),
    Media(u8, Vec<u8>),
}
impl Output {
    async fn envelope(&self, v: V) -> Result<()> {
        self.tx
            .send((self.owner.clone(), self.id.clone(), Payload::Envelope(v)))
            .await
            .map_err(|_| anyhow::anyhow!("owner closed"))
    }
    fn media(&self, tag: u8, bytes: Vec<u8>) {
        let _ = self.tx.try_send((
            self.owner.clone(),
            self.id.clone(),
            Payload::Media(tag, bytes),
        ));
    }
}
struct Job {
    key: String,
    handle: tokio::task::JoinHandle<()>,
    tx: mpsc::Sender<Message>,
    meta: V,
}
impl Drop for Job {
    fn drop(&mut self) {
        self.handle.abort()
    }
}
struct Peer {
    device: String,
    key: String,
    wire: DeviceSession,
    previous: Option<Path>,
    candidate: Option<(String, Attempt)>,
    expiry: Option<Instant>,
    jobs: HashMap<String, Job>,
    video_path: String,
    revoked: bool,
    voice_route: tokio::sync::watch::Sender<String>,
    lease: tokio::sync::watch::Sender<String>,
}
impl Peer {
    fn new(p: Path) -> Self {
        let mut wire = DeviceSession::default();
        let key = p.key.clone();
        let device = p.device.clone();
        wire.path = Some(p);
        Self {
            device,
            key,
            wire,
            previous: None,
            candidate: None,
            expiry: None,
            jobs: HashMap::new(),
            video_path: String::new(),
            revoked: false,
            voice_route: tokio::sync::watch::channel(String::new()).0,
            lease: tokio::sync::watch::channel(String::new()).0,
        }
    }
    fn route_changed(&self) {
        let route = self
            .wire
            .path
            .as_ref()
            .filter(|_| self.active())
            .map(|p| p.id.clone())
            .unwrap_or_default();
        self.voice_route.send_replace(route);
    }
    fn send(&mut self, v: V) -> Result<()> {
        self.wire.send(v, false)
    }
    fn active(&self) -> bool {
        self.wire.route().starts_with("iroh-")
    }
    fn media(&self) -> V {
        let mut result = json!({});
        for job in self.jobs.values() {
            match text(&job.meta, "kind") {
                "voice" => {
                    result["voice"] = json!(format!("Datagram · Opus {}", self.wire.route()))
                }
                "browser" => result["browser"] = json!(format!("MoQ · H.264 {}", self.video_path)),
                _ => {}
            }
        }
        result
    }
    fn close_screen(&mut self, reason: &str) -> Option<String> {
        let key = self
            .jobs
            .iter()
            .find(|(_, j)| j.meta["kind"] == "browser")?
            .0
            .clone();
        let screen = self.jobs.remove(&key)?;
        self.lease.send_replace(String::new());
        let _ = self
            .send(json!({"t":"media.close","sessionId":screen.meta["sessionId"],"reason":reason}));
        screen.meta["leaseToken"].as_str().map(String::from)
    }
}
struct Probe {
    owner: String,
    at: Instant,
    send: oneshot::Sender<Result<V>>,
}
struct Server {
    net: Net,
    peers: HashMap<String, Peer>,
    pins: HashMap<String, String>,
    leases: HashMap<String, V>,
    relay: Arc<AtomicBool>,
    out: mpsc::Sender<(String, String, Payload)>,
    probes: HashMap<String, Probe>,
}
impl Server {
    fn status(&self) -> V {
        let mut s = self.net.info.clone();
        let mut online = vec![];
        let mut routes = vec![];
        let mut voice = 0;
        for peer in self.peers.values() {
            if peer.revoked {
                continue;
            }
            if peer.wire.path.is_some() {
                online.push(&peer.device)
            }
            let mut v = peer.wire.status();
            v["device"] = json!(peer.device);
            v["media"] = peer.media();
            if !v["media"]["voice"].is_null() {
                voice += 1
            }
            routes.push(v)
        }
        s["hub"] = json!(routes);
        s["activeSessions"] = json!(online.len());
        s["onlineDevices"] = json!(online);
        s["activeVoice"] = json!(voice);
        s["relayConnected"] = json!(self.relay.load(Ordering::Relaxed));
        s["activeLeases"] = json!(self.leases.values().collect::<Vec<_>>());
        s
    }
    fn pin(&mut self, dev: &str, key: Option<&str>) -> Result<()> {
        let mut pins = self.pins.clone();
        if let Some(k) = key {
            pins.insert(dev.into(), k.into());
        } else {
            pins.remove(dev);
        }
        network::persist(
            &self.net.cfg.dir.join("paired_keys.json"),
            &serde_json::to_vec(&pins)?,
        )?;
        self.pins = pins;
        Ok(())
    }
    fn bound(&self, p: &Peer) -> bool {
        self.pins.get(&p.device) == Some(&p.key)
    }
    fn drop_peer(&mut self, id: &str) {
        if let Some(mut p) = self.peers.remove(id)
            && let Some(token) = p.close_screen("closed")
        {
            self.leases.remove(&token);
        }
    }
    fn ipc(&mut self, req: Rpc) {
        let Rpc {
            text: method,
            params: v,
            send,
        } = req;
        if method == "hub.probe" {
            if let Some((name, p)) = self.peers.iter_mut().find(|(_, p)| p.active()) {
                let id = id();
                if p.send(json!({"t":"media.probe","id":id})).is_ok() {
                    self.probes.insert(
                        id,
                        Probe {
                            owner: name.clone(),
                            at: Instant::now(),
                            send,
                        },
                    );
                    return;
                }
            }
            let _ = send.send(Err(anyhow::anyhow!("no active Iroh device")));
            return;
        }
        let _ = send.send(self.call(&method, v));
    }
    fn call(&mut self, method: &str, mut v: V) -> Result<V> {
        let dev = text(&v, "deviceId").to_owned();
        let task = text(&v, "taskId").to_owned();
        let token = text(&v, "leaseToken").to_owned();
        let sid = text(&v, "noiseSessionId").to_owned();
        match method {
            "status" => Ok(self.status()),
            "device.revoke" => {
                ensure!(!dev.is_empty(), "device required");
                self.pin(&dev, None)?;
                let mut kicked = 0;
                self.peers.retain(|_, p| {
                    if p.device != dev {
                        return true;
                    }
                    kicked += 1;
                    p.jobs.clear();
                    p.lease.send_replace(String::new());
                    p.candidate = None;
                    p.previous = None;
                    p.revoked = true;
                    p.expiry = Some(Instant::now() + Duration::from_secs(2));
                    let _ = p.send(json!({"t":"device.revoked","code":4401}));
                    p.wire.epoch > 0 && p.wire.path.is_some()
                });
                self.leases.retain(|_, l| l["deviceId"] != dev);
                Ok(json!({"kicked":kicked}))
            }
            "browser.lease.status" => Ok(
                json!({"leases":self.leases.values().collect::<Vec<_>>(),"sessionAlive":self.peers.get(&sid).is_some_and(|p|p.device==dev&&p.active()&&self.bound(p))}),
            ),
            "browser.lease.grant" => {
                ensure!(
                    !token.is_empty()
                        && !task.is_empty()
                        && !dev.is_empty()
                        && !text(&v, "windowId").is_empty(),
                    "incomplete lease"
                );
                ensure!(
                    !self
                        .leases
                        .values()
                        .any(|l| l["taskId"] == task && l["deviceId"] != dev),
                    "busy"
                );
                if !sid.is_empty() {
                    let Some(p) = self.peers.get_mut(&sid).filter(|p| {
                        p.device == dev
                            && p.active()
                            && !p.video_path.is_empty()
                            && self.pins.get(&dev) == Some(&p.key)
                    }) else {
                        return Ok(json!({"granted":false}));
                    };
                    let Some(job) = p.jobs.values_mut().find(|j| {
                        j.meta["kind"] == "browser"
                            && j.meta["taskId"] == task
                            && j.meta["windowId"] == v["windowId"]
                    }) else {
                        return Ok(json!({"granted":false}));
                    };
                    job.meta["leaseToken"] = json!(token);
                    p.lease.send_replace(token.clone());
                }
                self.leases.retain(|_, l| l["taskId"] != task);
                v["grantedAt"] = json!(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)?
                        .as_millis()
                );
                self.leases.insert(token, v.clone());
                Ok(json!({"granted":true,"lease":v}))
            }
            "browser.lease.revoke" => {
                let before = self.leases.len();
                self.leases.retain(|k, l| {
                    if token.is_empty() {
                        l["taskId"] != task
                    } else {
                        *k != token
                    }
                });
                for p in self.peers.values() {
                    let stale = !self.leases.contains_key(&*p.lease.borrow());
                    if stale {
                        p.lease.send_replace(String::new());
                    }
                }
                Ok(json!({"revoked":self.leases.len()!=before}))
            }
            _ => bail!("unknown request"),
        }
    }
    fn event(&mut self, event: Event) -> Result<()> {
        let (path, tag, data) = match event {
            Event::Up(p) => {
                self.peers.insert(p.id.clone(), Peer::new(p));
                return Ok(());
            }
            Event::Lost(id) => (id, 255, vec![]),
            Event::Packet(id, t, b) => (id, t, b),
        };
        if let Some((_, p)) = self
            .peers
            .iter_mut()
            .find(|(_, p)| p.candidate.as_ref().is_some_and(|(_, a)| a.id == path))
            && (tag == ADDRESS || tag == 255)
        {
            let label = p.candidate.as_ref().unwrap().0.clone();
            if tag == ADDRESS {
                return p.send(
                    json!({"t":"hub.iroh.addr","id":label,"data":std::str::from_utf8(&data)?}),
                );
            }
            p.candidate = None;
            let _ = p.send(json!({"t":"hub.iroh.closed","id":label}));
        }
        let Some(owner) = self
            .peers
            .iter()
            .find(|(_, p)| {
                p.wire.matches(&path) || p.previous.as_ref().is_some_and(|v| v.id == path)
            })
            .map(|(id, _)| id.clone())
        else {
            return Ok(());
        };
        if self.peers[&owner].revoked {
            let p = self.peers.get_mut(&owner).unwrap();
            if tag == DATA && data.first() == Some(&2) {
                let _ = p.wire.receive(&data);
            }
            if tag == 255 || p.wire.drained() {
                self.drop_peer(&owner);
            }
            return Ok(());
        }
        if tag == 255 {
            let p = self.peers.get_mut(&owner).unwrap();
            if !p.wire.matches(&path) {
                p.previous = None;
                return Ok(());
            }
            if p.wire.epoch == 0 {
                self.drop_peer(&owner);
                return Ok(());
            }
            p.expiry = Some(Instant::now() + Duration::from_secs(60));
            p.wire.path = None;
            p.route_changed();
            p.video_path.clear();
            if let Some(token) = p.close_screen("transport-lost") {
                self.leases.remove(&token);
            }
            return Ok(());
        }
        let p = self.peers.get_mut(&owner).unwrap();
        if tag == DATA && data.first() == Some(&b'{') {
            let e: V = serde_json::from_slice(&data)?;
            if kind(&e) == "hub.attach" && p.wire.epoch == 0 {
                let mut fresh = self.peers.remove(&owner).unwrap();
                let next = fresh.wire.path.take().unwrap();
                if self.bound(&fresh)
                    && !text(&e, "id").is_empty()
                    && let Some((_, target)) = self.peers.iter_mut().find(|(_, p)| {
                        !p.revoked
                            && p.wire.id == e["id"]
                            && p.device == fresh.device
                            && p.key == fresh.key
                    })
                    && (!next.route.starts_with("iroh-")
                        || target
                            .candidate
                            .as_ref()
                            .is_some_and(|(_, a)| a.id == next.id))
                    && e["epoch"] == target.wire.epoch
                {
                    target.previous = target.wire.path.take();
                    target.wire.attach(next, &e, true)?;
                    target.route_changed();
                    target.expiry = None;
                    target.candidate = None;
                } else {
                    next.write(br#"{"t":"hub.reset"}"#, false)?
                }
                return Ok(());
            }
            if kind(&e) == "hub.recover" {
                if !p.wire.matches(&path)
                    && p.wire.id == e["id"]
                    && e["epoch"].as_u64().and_then(|n| n.checked_add(1)) == Some(p.wire.epoch)
                {
                    let prev = p.previous.take().unwrap();
                    p.wire.epoch -= 1;
                    p.wire.attach(prev, &e, true)?;
                    p.route_changed();
                    p.expiry = None;
                }
                return Ok(());
            }
            if !p.wire.matches(&path) || p.wire.epoch > 1 {
                return Ok(());
            }
            return self.business(&owner, e);
        }
        if !p.wire.matches(&path) {
            return Ok(());
        }
        match tag {
            DIRECT | RELAY => p.wire.path.as_mut().unwrap().route = path_name(tag),
            VIDEO_PATH if !data.is_empty() => p.video_path = path_name(data[0]).into(),
            VIDEO => {
                p.video_path.clear();
                if let Some(t) = p.close_screen("video-closed") {
                    self.leases.remove(&t);
                }
            }
            DATAGRAM => {
                if let Some(j) = p.jobs.values().find(|j| j.meta["kind"] == "voice") {
                    p.wire.count(p.wire.route(), "voice", "rx", data.len());
                    let _ = j.tx.try_send(Message::binary(data));
                }
            }
            DATA => {
                p.previous = None;
                if let Some(e) = p.wire.receive(&data)? {
                    return self.business(&owner, e);
                }
            }
            _ => {}
        }
        Ok(())
    }
    fn expire(&mut self) {
        let now = Instant::now();
        self.probes
            .retain(|_, p| p.at.elapsed() < Duration::from_secs(4));
        self.peers.retain(|_, p| p.expiry.is_none_or(|t| t > now));
    }
}
#[tokio::main(worker_threads = 4)]
async fn main() -> Result<()> {
    let _ = iroh_relay::tls::default_provider()
        .as_ref()
        .clone()
        .install_default();
    let cfg = Arc::new(Config::parse()?);
    let (keys, info, tls) = network::identity(&cfg.dir)?;
    let (packets, mut events) = mpsc::channel(512);
    let (out, mut back) = mpsc::channel(256);
    let (tx, mut ipc) = mpsc::channel(32);
    let http = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(60))
        .build()?;
    let mut net = Net {
        cfg: cfg.clone(),
        keys,
        info,
        events: packets,
        http,
    };
    net.listen(tls).await?;
    let relay = Arc::new(AtomicBool::new(false));
    if !cfg.relay.is_empty() {
        tokio::spawn(net.clone().room(relay.clone()));
    }
    if !cfg.ipc.is_empty() {
        network::ipc(cfg.ipc.as_ref(), tx)?
    }
    let file = cfg.dir.join("paired_keys.json");
    let pins = if file.exists() {
        serde_json::from_slice(&std::fs::read(file)?)?
    } else {
        HashMap::new()
    };
    let mut server = Server {
        peers: HashMap::new(),
        net,
        pins,
        leases: HashMap::new(),
        out,
        relay,
        probes: HashMap::new(),
    };
    println!("{}", json!({"ready":true,"status":server.status()}));
    let (exit, mut closed) = oneshot::channel();
    std::thread::spawn(move || {
        let _ = std::io::copy(&mut std::io::stdin(), &mut std::io::sink());
        let _ = exit.send(());
    });
    let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
        _=&mut closed=>break,_=signal.recv()=>break,
        Some(e)=events.recv()=>if server.event(e).is_err(){eprintln!("path event rejected")},
        Some(req)=ipc.recv()=>server.ipc(req),
        Some((owner,k,payload))=back.recv()=>if server.reply(&owner,&k,payload).is_err(){eprintln!("delivery failed")},
        _=tick.tick()=>server.expire(),
        }
    }
    if !cfg.ipc.is_empty() {
        let _ = std::fs::remove_file(&cfg.ipc);
    }
    Ok(())
}
