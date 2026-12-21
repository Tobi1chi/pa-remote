//! One paired device. Native code owns lifecycle, inbox and platform resources.
//! The private fd carries local JSON events and PCM/AVC, never network framing.
use super::*;
use crate::{files::Block, link::*, session::DeviceSession};
use anyhow::bail;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use serde_json::{Value as V, json};
use tokio::{sync::mpsc, time::Instant};
struct Client {
    cfg: V,
    keys: Keys,
    events: Events,
    session: DeviceSession,
    next: Option<Path>,
    bootstrap: Option<Attempt>,
    candidate: Option<Attempt>,
    relay: bool,
    deadline: Option<Instant>,
    retry: Option<Instant>,
    backoff: u64,
    media: V,
    video: bool,
    file: Option<Block>,
}
fn bootstrap(cfg: &V, keys: Keys, relay: bool, events: Events) -> Attempt {
    let remote = &cfg["remote"];
    let (url, token, pin, route) = if relay {
        (
            format!(
                "{}/room/{}?role=peer",
                text(remote, "relay").trim_end_matches('/'),
                text(remote, "room")
            ),
            text(remote, "rtok"),
            "",
            "relay",
        )
    } else {
        (
            format!(
                "{}/pa-remote/noise",
                text(remote, "lan").trim_end_matches('/')
            ),
            "",
            text(remote, "fp"),
            "lan",
        )
    };
    let (token, pin) = (token.to_owned(), pin.to_owned());
    let (a, b) = Pipe::pair();
    tokio::spawn(async move {
        let ws = timeout(
            Duration::from_secs(if relay { 10 } else { 4 }),
            dial(&url, &token, &pin),
        )
        .await??;
        socket(ws, b, relay).await
    });
    start(a, route, keys, false, events)
}
impl Client {
    fn status(&self) -> V {
        let mut s = self.session.status();
        s["media"] = self.media.clone();
        s["reason"] = json!(match self.session.route() {
            "iroh-direct" => "Iroh 直连就绪",
            "iroh-relay" => "Iroh 中继就绪",
            "offline" => "正在恢复连接",
            _ if self.session.epoch > 1 => "原路径断开，已恢复",
            _ => "初始连接",
        });
        s
    }
    fn dial(&mut self) {
        self.bootstrap = Some(bootstrap(
            &self.cfg,
            self.keys.clone(),
            self.relay,
            self.events.clone(),
        ));
        self.deadline = Some(Instant::now() + Duration::from_secs(if self.relay { 14 } else { 6 }));
    }
    fn upgrade(&mut self) {
        self.retry = None;
        self.candidate = Some(upgrade(
            self.keys.clone(),
            false,
            false,
            self.events.clone(),
        ));
    }
    fn active(&self) -> bool {
        self.session.route().starts_with("iroh-")
    }
    fn send(&mut self, e: V) -> Result<()> {
        self.session.send(e, true)
    }
    async fn local(
        &mut self,
        tag: u8,
        data: Vec<u8>,
        w: &mut (impl AsyncWrite + Unpin),
    ) -> Result<()> {
        match tag {
            PCM => {
                if self.active() {
                    self.session.path.as_ref().unwrap().media(PCM, data)
                }
            }
            10 => {
                let cmd: V = serde_json::from_slice(&data)?;
                if self.session.path.is_none()
                    || self.session.epoch == 0
                    || text(&cmd, "id").starts_with("file-local-")
                        && self.session.route().ends_with("relay")
                {
                    write(
                        w,
                        DATA,
                        &serde_json::to_vec(
                            &json!({"id":cmd["id"],"t":"http.res","reason":"direct-required"}),
                        )?,
                    )
                    .await?;
                } else {
                    match Block::prepare(&cmd, text(&self.cfg, "token")) {
                        Ok((block, env)) => {
                            self.file = Some(block);
                            self.send(env)?
                        }
                        Err(_) => {
                            write(
                                w,
                                DATA,
                                &serde_json::to_vec(
                                    &json!({"id":cmd["id"],"t":"http.res","status":507}),
                                )?,
                            )
                            .await?
                        }
                    }
                }
            }
            DATA => {
                let e: V = serde_json::from_slice(&data)?;
                if kind(&e) == "hub.end" {
                    let _ = self.send(e);
                    bail!("closed")
                }
                if kind(&e) == "media.input" && !self.active() {
                    return Ok(());
                }
                self.send(e)?;
            }
            _ => bail!("unknown command"),
        }
        Ok(())
    }
    async fn event(&mut self, event: Event, w: &mut (impl AsyncWrite + Unpin)) -> Result<()> {
        match event {
            Event::Up(p) => {
                if self.candidate.as_ref().is_some_and(|a| a.id == p.id)
                    || self.bootstrap.as_ref().is_some_and(|a| a.id == p.id)
                {
                    if self.session.epoch == 0 {
                        self.bootstrap = None;
                        self.deadline = None;
                        self.session.path = Some(p);
                        write(w, 3, &[]).await?;
                    } else {
                        p.write(
                            &serde_json::to_vec(&self.session.control("hub.attach"))?,
                            false,
                        )?;
                        self.next = Some(p)
                    }
                }
            }
            Event::Lost(id) => {
                if self.candidate.as_ref().is_some_and(|a| a.id == id) {
                    self.next = None;
                    self.candidate = None;
                    if self.session.path.is_some() {
                        self.session.raw(self.session.control("hub.recover"))?;
                        self.retry = Some(Instant::now() + Duration::from_secs(self.backoff));
                        self.backoff = (self.backoff * 2).min(60);
                    }
                } else if self.bootstrap.as_ref().is_some_and(|a| a.id == id) {
                    if !self.relay
                        && !text(&self.cfg["remote"], "relay").is_empty()
                        && self.session.epoch > 0
                    {
                        self.relay = true;
                        self.next = None;
                        self.dial();
                    } else {
                        bail!("bootstrap lost")
                    }
                } else if self.session.matches(&id) {
                    ensure!(self.session.epoch > 0, "session lost");
                    self.session.path = None;
                    self.next = None;
                    self.file = None;
                    self.video = false;
                    self.media = json!({});
                    self.candidate = None;
                    self.retry = None;
                    write(w, 4, &[]).await?;
                    self.dial()
                }
            }
            Event::Packet(id, tag, data) => {
                if tag == ADDRESS && self.candidate.as_ref().is_some_and(|a| a.id == id) {
                    return self.send(json!({"t":"hub.iroh","id":format!("hub-{id}"),"data":std::str::from_utf8(&data)?}));
                }
                let switching = self.next.as_ref().is_some_and(|p| p.id == id);
                if !switching && !self.session.matches(&id) {
                    return Ok(());
                }
                if tag == DIRECT || tag == RELAY {
                    if switching {
                        self.next.as_mut().unwrap().route = path_name(tag)
                    } else {
                        self.session.path.as_mut().unwrap().route = path_name(tag);
                        write(w, 2, &serde_json::to_vec(&self.status())?).await?;
                    }
                    return Ok(());
                }
                if tag != DATA {
                    if !switching && matches!(tag, PCM | VIDEO) {
                        if tag == VIDEO && data.is_empty() {
                            self.video = false
                        }
                        write(w, tag, &data).await?;
                    }
                    return Ok(());
                }
                if switching || data.first() == Some(&b'{') {
                    let e: V = serde_json::from_slice(&data)?;
                    if kind(&e) == "hub.ready" {
                        let p = if switching {
                            self.next.take()
                        } else {
                            self.session.path.take()
                        }
                        .context("missing route")?;
                        if self.session.epoch > 0 {
                            self.file = None;
                            write(w, 4, &[]).await?;
                        }
                        self.session.attach(p, &e, false)?;
                        self.bootstrap = None;
                        self.candidate = None;
                        self.deadline = None;
                        if self.active() {
                            self.backoff = 3
                        } else {
                            self.upgrade()
                        }
                        write(w, 2, &serde_json::to_vec(&self.status())?).await?;
                        return Ok(());
                    }
                    ensure!(!switching && kind(&e) != "hub.reset", "session reset")
                }
                let Some(mut e) = self.session.receive(&data)? else {
                    return Ok(());
                };
                match kind(&e) {
                    "hub.iroh.addr" | "hub.iroh.closed" => {
                        if let Some(a) = &self.candidate
                            && text(&e, "id") == format!("hub-{}", a.id)
                            && kind(&e) == "hub.iroh.addr"
                        {
                            a.raw
                                .send((ADDRESS, text(&e, "data").as_bytes().to_vec()))
                                .await?;
                        }
                        return Ok(());
                    }
                    "hub.status" => {
                        self.media = if e["headers"].is_object() {
                            e["headers"].clone()
                        } else {
                            json!({})
                        };
                        write(w, 9, &serde_json::to_vec(&self.status())?).await?;
                        return Ok(());
                    }
                    "media.probe" => return self.send(json!({"t":"media.pong","id":e["id"]})),
                    "media.opened" if e["kind"] == "browser" && !self.video => {
                        if let Some(p) = self.session.path.as_ref().filter(|_| self.active()) {
                            p.tx.try_send((VIDEO, vec![]))?;
                            self.video = true
                        }
                    }
                    "http.res" if self.file.as_ref().is_some_and(|f| f.matches(&e)) => {
                        e =
                            self.file.take().unwrap().commit(&e).unwrap_or_else(
                                |_| json!({"t":"http.res","id":e["id"],"status":507}),
                            );
                    }
                    _ => {}
                }
                write(w, DATA, &serde_json::to_vec(&e)?).await?
            }
        }
        Ok(())
    }
}
pub async fn run(mut r: impl AsyncRead + Unpin, mut w: impl AsyncWrite + Unpin) -> Result<()> {
    ensure!(r.read_u8().await? == 1, "missing binding");
    let cfg: V = serde_json::from_slice(&read(&mut r, 128 << 10).await?)?;
    let keys = Keys {
        device: text(&cfg["device"], "id").to_owned(),
        secret: URL_SAFE_NO_PAD.decode(text(&cfg, "privateKey").trim_end_matches('='))?,
        public: text(&cfg["remote"], "pk").trim_end_matches('=').into(),
    };
    let (events, mut queue) = mpsc::channel(256);
    let mut c = Client {
        keys,
        relay: cfg["useRelay"] == true,
        cfg,
        events,
        session: DeviceSession::default(),
        bootstrap: None,
        candidate: None,
        next: None,
        deadline: None,
        retry: None,
        backoff: 3,
        media: json!({}),
        video: false,
        file: None,
    };
    c.dial();
    let (tx, mut commands) = mpsc::channel(16);
    let reader = async {
        loop {
            let tag = r.read_u8().await?;
            let bytes = read(&mut r, 12 << 20).await?;
            tx.send((tag, bytes)).await?;
        }
        #[allow(unreachable_code)]
        Ok::<(), anyhow::Error>(())
    };
    let closed = {
        let owner = async {
            let mut tick = tokio::time::interval(Duration::from_millis(500));
            loop {
                tokio::select! {
                    Some((tag,data)) = commands.recv() => c.local(tag,data,&mut w).await?,
                    Some(e) = queue.recv() => c.event(e,&mut w).await?,
                    _ = tick.tick() => {
                        ensure!(!c.deadline.is_some_and(|d|d<=Instant::now()), "dial timeout");
                        if c.retry.is_some_and(|d|d<=Instant::now()) {c.upgrade()}
                    }
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        tokio::select! { v=reader=>v, v=owner=>return v }
    };
    // Local descriptor shutdown is explicit. A network loss, in contrast,
    // keeps the logical login and goes through the resume path above.
    if c.session.epoch > 0 && c.session.path.is_some() {
        let _ = c.send(json!({"t":"hub.end"}));
        let _ = timeout(Duration::from_millis(500), async {
            while let Some(e) = queue.recv().await {
                match e {
                    Event::Lost(id) if c.session.matches(&id) => break,
                    Event::Packet(id, DATA, data) if c.session.matches(&id) => {
                        let _ = c.session.receive(&data);
                        if c.session.drained() {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        })
        .await;
    }
    closed
}
