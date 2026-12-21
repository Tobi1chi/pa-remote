use super::*;
impl Server {
    pub(super) fn business(&mut self, owner: &str, e: V) -> Result<()> {
        let p = &self.peers[owner];
        let pair = kind(&e) == "http.req" && e["path"] == "/pa-app/pair" && e["method"] == "POST";
        if !pair && !self.bound(p) {
            let p = self.peers.get_mut(owner).unwrap();
            let _ = p.send(json!({"t":"device.revoked","code":4401}));
            self.drop_peer(owner);
            return Ok(());
        }
        let p = self.peers.get_mut(owner).unwrap();
        let cfg = &self.net.cfg;
        let sid = text(&e, "sessionId").to_string();
        let out = Output {
            owner: owner.into(),
            id: id(),
            tx: self.out.clone(),
        };
        match kind(&e) {
            "hub.open" => {
                if p.wire.epoch != 0
                    || (!matches!(cfg.allow.as_str(), "" | "1")
                        && !cfg.allow.split(',').any(|v| v.trim() == p.device))
                {
                    return Ok(());
                }
                p.wire.id = id();
                let mut req = p.wire.control("hub.attach");
                req["ack"] = json!(0);
                let path = p.wire.path.take().context("missing route")?;
                p.wire.attach(path, &req, true)?;
            }
            "hub.iroh" if p.wire.epoch > 0 && !p.active() => {
                let label = text(&e, "id");
                let data = text(&e, "data");
                ensure!(label.starts_with("hub-") && data.len() == 64, "bad offer");
                let a = upgrade(
                    self.net.keys.clone(),
                    true,
                    cfg.relay_only,
                    self.net.events.clone(),
                );
                a.raw.try_send((ADDRESS, data.as_bytes().to_vec()))?;
                p.candidate = Some((label.into(), a));
            }
            "hub.end" => self.drop_peer(owner),
            "hub.status" => p.send(json!({"t":"hub.status","headers":p.media()}))?,
            "ping" => p.send(json!({"t":"pong","ts":e["ts"]}))?,
            "media.probe" => p.send(json!({"t":"media.pong","id":e["id"]}))?,
            "media.pong" => {
                let id = text(&e, "id");
                if self.probes.get(id).is_some_and(|v| v.owner == owner) {
                    let probe = self.probes.remove(id).unwrap();
                    let _ = probe.send.send(Ok(
                        json!({"path":p.wire.route(),"rttMs":probe.at.elapsed().as_millis()}),
                    ));
                }
            }
            "http.req" => {
                ensure!(p.jobs.len() < 128, "too many requests");
                let name = out.id.clone();
                let key = name.clone();
                let (tx, _) = mpsc::channel(1);
                let meta = json!({"pair":pair});
                let handle = tokio::spawn(proxy::http(self.net.clone(), p.device.clone(), e, out));
                p.jobs.insert(
                    name,
                    Job {
                        key,
                        handle,
                        tx,
                        meta,
                    },
                );
            }
            "ws.open" => {
                let name = format!("ws:{}", text(&e, "sid"));
                let key = out.id.clone();
                let (tx, rx) = mpsc::channel(128);
                let handle =
                    tokio::spawn(proxy::ws(self.net.clone(), p.device.clone(), e, rx, out));
                p.jobs.insert(
                    name,
                    Job {
                        key,
                        handle,
                        tx,
                        meta: V::Null,
                    },
                );
            }
            "ws.text" | "ws.bin" | "ws.close" => {
                let name = format!("ws:{}", text(&e, "sid"));
                if let Some(job) = p.jobs.get(&name) {
                    job.tx.try_send(proxy::message(&e)?)?
                }
            }
            "media.open" => {
                let media = text(&e, "kind");
                let valid = match media {
                    "voice" => !text(&e, "voiceTicket").trim().is_empty(),
                    "browser" => !text(&e, "taskId").is_empty() && !text(&e, "windowId").is_empty(),
                    _ => false,
                };
                if !valid
                    || !p.active()
                    || sid.is_empty()
                    || sid.len() > 96
                    || p.jobs
                        .values()
                        .any(|j| j.meta["kind"] == media || j.meta["sessionId"] == sid)
                {
                    return p
                        .send(json!({"t":"media.close","sessionId":sid,"reason":"unavailable"}));
                }
                let mut reply = json!({"t":"media.opened","kind":media,"sessionId":sid});
                if media == "browser" {
                    reply["data"] = json!(
                        json!({"width":cfg.width,"height":cfg.height,"fps":cfg.fps}).to_string()
                    );
                }
                p.send(reply)?;
                let key = out.id.clone();
                let (tx, rx) = mpsc::channel(64);
                let cfg = cfg.clone();
                let mut meta = e.clone();
                let handle = if media == "voice" {
                    let ticket = meta["voiceTicket"].take();
                    let resume = meta["resumeToken"].take();
                    tokio::spawn(voice::run(
                        cfg,
                        sid.clone(),
                        ticket,
                        resume,
                        rx,
                        out,
                        p.voice_route.subscribe(),
                    ))
                } else {
                    tokio::spawn(browser::run(cfg, sid.clone(), rx, out, p.lease.subscribe()))
                };
                p.jobs.insert(
                    format!("media:{sid}"),
                    Job {
                        key,
                        handle,
                        tx,
                        meta,
                    },
                );
            }
            "media.close" | "media.control" | "media.input" => {
                let name = format!("media:{sid}");
                let Some(job) = p.jobs.get(&name) else {
                    return Ok(());
                };
                if kind(&e) == "media.close" {
                    if job.meta["kind"] == "browser" {
                        if let Some(t) = p.close_screen("closed") {
                            self.leases.remove(&t);
                        }
                    } else {
                        let _ = job.tx.try_send(Message::Close(None));
                    }
                } else if kind(&e) == "media.input" {
                    let token = text(&e, "leaseToken");
                    if !p.active()
                        || p.video_path.is_empty()
                        || job.meta["leaseToken"] != token
                        || !self.leases.contains_key(token)
                    {
                        return p.send(
                            json!({"t":"media.denied","sessionId":sid,"reason":"read-only"}),
                        );
                    }
                    let msg = json!({"window":job.meta["windowId"],"event":serde_json::from_str::<V>(text(&e,"data"))?,"token":token});
                    job.tx.try_send(Message::text(msg.to_string()))?;
                } else if job.meta["kind"] == "voice" {
                    job.tx
                        .try_send(Message::text(text(&e, "data").to_owned()))?;
                }
            }
            _ => {}
        }
        Ok(())
    }
    pub(super) fn reply(&mut self, owner: &str, key: &str, payload: Payload) -> Result<()> {
        let Some(p) = self.peers.get(owner) else {
            return Ok(());
        };
        let Some((name, j)) = p.jobs.iter().find(|(_, j)| j.key == key) else {
            return Ok(());
        };
        let name = name.clone();
        if let Payload::Envelope(ref e) = payload
            && j.meta["pair"] == true
            && e["status"] == 200
        {
            let (dev, key) = (p.device.clone(), p.key.clone());
            ensure!(!dev.is_empty(), "empty device");
            self.pin(&dev, Some(&key))?;
            let stale: Vec<String> = self
                .peers
                .iter()
                .filter(|(_, p)| p.device == dev && p.key != key)
                .map(|(id, _)| id.clone())
                .collect();
            for id in stale {
                self.drop_peer(&id)
            }
        }
        let p = self.peers.get_mut(owner).unwrap();
        match payload {
            Payload::Envelope(e) => {
                if matches!(kind(&e), "media.close" | "ws.close" | "http.res")
                    && let Some(task) = p.jobs.remove(&name)
                    && let Some(token) = task.meta["leaseToken"].as_str()
                {
                    self.leases.remove(token);
                }
                p.send(e)?
            }
            Payload::Media(tag, data) => {
                if let Some(path) = p.wire.path.as_ref().filter(|_| p.active()) {
                    let (route, stream) = if tag == VIDEO {
                        (p.video_path.clone(), "browser")
                    } else {
                        (path.route.to_string(), "voice")
                    };
                    let n = data.len();
                    path.media(tag, data);
                    if !route.is_empty() {
                        p.wire.count(&route, stream, "tx", n);
                    }
                }
            }
        }
        Ok(())
    }
}
