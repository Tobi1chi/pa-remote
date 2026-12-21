//! Shared, ordered Hub v2. One owner per login, not per physical socket.
use crate::link::{Path, kind, text};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value as V, json};
use std::collections::{HashMap, VecDeque};
const MAX: usize = 8 << 20;
const WINDOW: usize = 12 << 20;
const BLOCK: usize = 16000 - 18;

struct Entry {
    seq: u64,
    bytes: Vec<u8>,
    stream: &'static str,
    restricted: Option<String>,
    transient: bool,
}
#[derive(Default)]
pub struct DeviceSession {
    pub id: String,
    pub epoch: u64,
    pub path: Option<Path>,
    tx: u64,
    rx: u64,
    pending: usize,
    queue: VecDeque<Entry>,
    partial: Vec<u8>,
    counts: HashMap<String, u64>,
}
pub fn stream(e: &V) -> &'static str {
    let id = text(e, "id");
    let path = text(e, "path");
    if kind(e).starts_with("hub.") || kind(e).starts_with("media.") {
        "control"
    } else if id.starts_with("file-") || path.contains("/files") {
        "bulk"
    } else if id.starts_with("edge-") || path.contains("/edge/") {
        "events"
    } else {
        "interactive"
    }
}
fn encode(mut e: V) -> Result<Vec<u8>> {
    let body = e.as_object_mut().context("bad envelope")?.remove("bodyB64");
    let mut out = serde_json::to_vec(&e)?;
    if let Some(V::String(b)) = body {
        out.push(10);
        STANDARD.decode_vec(b, &mut out)?;
    }
    Ok(out)
}
fn decode(buf: &[u8]) -> Result<V> {
    let mut parts = buf.splitn(2, |v| *v == 10);
    let mut e: V = serde_json::from_slice(parts.next().unwrap())?;
    ensure!(e.is_object(), "bad envelope");
    if let Some(body) = parts.next() {
        e["bodyB64"] = json!(STANDARD.encode(body))
    }
    Ok(e)
}
impl DeviceSession {
    pub fn route(&self) -> &'static str {
        self.path.as_ref().map_or("offline", |p| p.route)
    }
    pub fn drained(&self) -> bool {
        self.queue.is_empty()
    }
    pub fn status(&self) -> V {
        json!({"path":self.route(),"epoch":self.epoch,"rx":self.rx,"tx":self.tx,"pendingBytes":self.pending,"bytes":self.counts,"hub":self.epoch>0})
    }
    pub fn count(&mut self, route: &str, stream: &str, dir: &str, n: usize) {
        *self
            .counts
            .entry(format!("{route}.{stream}.{dir}"))
            .or_default() += n as u64
    }
    pub fn control(&self, t: &str) -> V {
        json!({"t":t,"id":self.id,"epoch":self.epoch,"ack":self.rx})
    }
    pub fn matches(&self, id: &str) -> bool {
        self.path.as_ref().is_some_and(|p| p.id == id)
    }
    pub fn raw(&mut self, e: V) -> Result<()> {
        let data = serde_json::to_vec(&e)?;
        self.count(self.route(), stream(&e), "tx", data.len());
        self.path.as_mut().context("offline")?.write(&data, false)
    }
    pub fn send(&mut self, e: V, client: bool) -> Result<()> {
        if self.epoch == 0 {
            return self.raw(e);
        }
        let name = stream(&e);
        let id = text(&e, "id");
        let restricted =
            (id.starts_with("file-local-") || id.starts_with("ext-local-")).then(|| id.to_owned());
        let transient = kind(&e).starts_with("hub.iroh")
            || kind(&e) == "media.input"
            || client && (id.starts_with("file-") || id.starts_with("ext-"));
        let bytes = encode(e)?;
        ensure!(
            bytes.len() <= MAX && self.pending + bytes.len() <= WINDOW,
            "hub window full"
        );
        self.tx += 1;
        self.pending += bytes.len();
        self.queue.push_back(Entry {
            seq: self.tx,
            bytes,
            stream: name,
            restricted,
            transient,
        });
        if self.path.is_some() {
            let _ = self.emit(self.queue.len() - 1, false);
        }
        Ok(())
    }
    fn emit(&mut self, i: usize, replay: bool) -> Result<()> {
        let entry = &self.queue[i];
        let path = self.path.as_mut().context("offline")?;
        let mut restricted = entry.restricted.is_some();
        let alt;
        let bytes = if replay && entry.transient {
            restricted = false;
            br#"{"t":"hub.skip"}"#.as_slice()
        } else if let Some(id) = &entry.restricted
            && path.route.ends_with("relay")
        {
            restricted = false;
            alt = serde_json::to_vec(&json!({"t":"http.res","id":id,"reason":"direct-required"}))?;
            &alt
        } else {
            &entry.bytes
        };
        let len = bytes.len();
        for (j, chunk) in bytes.chunks(BLOCK).enumerate() {
            let mut frame = Vec::with_capacity(chunk.len() + 18);
            frame.extend([2, u8::from((j + 1) * BLOCK >= len)]);
            frame.extend(entry.seq.to_be_bytes());
            frame.extend(self.rx.to_be_bytes());
            frame.extend(chunk);
            path.write(&frame, restricted)?;
        }
        self.count(self.route(), entry.stream, "tx", len);
        Ok(())
    }
    fn confirm(&mut self, ack: u64) -> Result<()> {
        ensure!(ack <= self.tx, "bad ack");
        while self.queue.front().is_some_and(|e| e.seq <= ack) {
            self.pending -= self.queue.pop_front().unwrap().bytes.len()
        }
        Ok(())
    }
    pub fn attach(&mut self, next: Path, req: &V, host: bool) -> Result<()> {
        let id = text(req, "id");
        let epoch = req["epoch"].as_u64().context("missing epoch")?;
        ensure!(
            !id.is_empty()
                && (self.id.is_empty() || self.id == id)
                && epoch == self.epoch + u64::from(!host),
            "stale path"
        );
        let ack = req["ack"].as_u64().unwrap_or_default();
        ensure!(ack <= self.tx, "bad resume");
        if host {
            let mut ready = self.control("hub.ready");
            ready["epoch"] = json!(self.epoch + 1);
            next.write(&serde_json::to_vec(&ready)?, false)?
        }
        self.confirm(ack)?;
        self.id = id.into();
        self.epoch += 1;
        self.partial.clear();
        self.path = Some(next);
        if !host {
            self.ack()?
        }
        for i in 0..self.queue.len() {
            self.emit(i, true)?
        }
        Ok(())
    }
    fn ack(&mut self) -> Result<()> {
        let mut frame = [0u8; 18];
        frame[0] = 2;
        frame[10..].copy_from_slice(&self.rx.to_be_bytes());
        self.path.as_mut().context("offline")?.write(&frame, false)
    }
    pub fn receive(&mut self, b: &[u8]) -> Result<Option<V>> {
        if self.epoch == 0 {
            return Ok(Some(serde_json::from_slice(b)?));
        }
        ensure!(
            (18..=16000).contains(&b.len()) && b[0] == 2 && b[1] <= 1,
            "bad frame"
        );
        let seq = u64::from_be_bytes(b[2..10].try_into()?);
        self.confirm(u64::from_be_bytes(b[10..18].try_into()?))?;
        if seq == 0 {
            return Ok(None);
        }
        ensure!(
            seq <= self.rx + 1 && self.partial.len() + b.len() - 18 <= MAX,
            "bad sequence or size"
        );
        if seq <= self.rx {
            self.ack()?;
            return Ok(None);
        }
        self.partial.extend(&b[18..]);
        if b[1] == 0 {
            return Ok(None);
        }
        let data = std::mem::take(&mut self.partial);
        let e = decode(&data)?;
        self.rx = seq;
        // Deliver once even when the ACK cannot be queued. Path::write
        // retires that path; the next attach carries the same cumulative ACK.
        let _ = self.ack();
        self.count(self.route(), stream(&e), "rx", data.len());
        Ok((kind(&e) != "hub.skip").then_some(e))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::link::{Event, Keys, Pipe, noise, start};
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use tokio::sync::mpsc;

    async fn connected() -> Result<(DeviceSession, DeviceSession, mpsc::Receiver<Event>)> {
        let host = noise().generate_keypair()?;
        let phone = noise().generate_keypair()?;
        let public = URL_SAFE_NO_PAD.encode(host.public);
        let (a, b) = Pipe::pair();
        let (tx, mut events) = mpsc::channel(128);
        start(
            a,
            "lan",
            Keys {
                secret: host.private,
                public: public.clone(),
                device: String::new(),
            },
            true,
            tx.clone(),
        );
        start(
            b,
            "lan",
            Keys {
                secret: phone.private,
                public,
                device: "fixture".into(),
            },
            false,
            tx,
        );
        let mut paths = vec![];
        for _ in 0..2 {
            let Some(Event::Up(path)) = events.recv().await else {
                anyhow::bail!("no handshake")
            };
            assert_eq!(path.device, "fixture");
            paths.push(DeviceSession {
                path: Some(path),
                ..Default::default()
            });
        }
        Ok((paths.pop().unwrap(), paths.pop().unwrap(), events))
    }
    async fn receive(s: &mut DeviceSession, events: &mut mpsc::Receiver<Event>) -> Result<V> {
        while let Some(Event::Packet(id, _, bytes)) = events.recv().await {
            if s.matches(&id)
                && let Some(e) = s.receive(&bytes)?
            {
                return Ok(e);
            }
        }
        anyhow::bail!("path closed")
    }
    #[tokio::test]
    async fn large_startup_record_and_framed_file_roundtrip() -> Result<()> {
        tokio::time::timeout(std::time::Duration::from_secs(5),async{
            let(mut a,mut b,mut events)=connected().await?;
            let e=json!({"t":"http.req","id":"file-test","bodyB64":STANDARD.encode(vec![7;256*1024])});
            a.raw(e.clone())?;
            assert_eq!(receive(&mut b,&mut events).await?,e);
            a.epoch=1;b.epoch=1;
            a.send(e.clone(),true)?;
            assert_eq!(receive(&mut b,&mut events).await?,e);
            b.send(json!({"t":"ping"}),false)?;
            assert_eq!(receive(&mut a,&mut events).await?["t"],"ping");
            assert!(a.drained());
            Ok(())
        }).await?
    }
}
