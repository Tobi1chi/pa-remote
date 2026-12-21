//! The two directions share the mobile Opus codecs. Playback follows the
//! negotiated sample clock, independently of how fast TTS arrives.
use super::*;
use futures_util::{SinkExt, StreamExt};
use pa_iroh::audio::{Downlink, Uplink};
use std::collections::{HashSet, VecDeque};

#[derive(Default)]
struct Speech {
    id: String,
    pcm: VecDeque<i16>,
    seq: Option<u32>,
    played: usize,
    started: bool,
    end: bool,
}
struct Playback {
    epoch: u32,
    rate: usize,
    items: VecDeque<Speech>,
    done: HashSet<String>,
    codec: Uplink,
    gain: f32,
    target: f32,
    fade: usize,
    last: f32,
}
impl Playback {
    fn new(epoch: u32, rate: usize) -> Result<Self> {
        ensure!(matches!(rate, 16000 | 24000 | 48000), "invalid rate");
        Ok(Self {
            epoch,
            rate,
            items: VecDeque::new(),
            done: HashSet::new(),
            codec: Uplink::with_rate(rate as u32)?,
            gain: 1.,
            target: 1.,
            fade: 0,
            last: 0.,
        })
    }
    fn item(&mut self, epoch: u32, id: &str) -> Option<&mut Speech> {
        if self.epoch != epoch || id.is_empty() || self.done.contains(id) {
            return None;
        }
        if let Some(i) = self.items.iter().position(|o| o.id == id) {
            return self.items.get_mut(i);
        }
        self.items.push_back(Speech {
            id: id.into(),
            ..Default::default()
        });
        self.items.back_mut()
    }
    fn push(&mut self, b: &[u8]) -> Result<()> {
        ensure!(b.len() > 10 && b[0] == 2, "bad voice frame");
        let epoch = u32::from_le_bytes(b[1..5].try_into()?);
        let seq = u32::from_le_bytes(b[5..9].try_into()?);
        let (id, pcm) = b[10..]
            .split_at_checked(b[9] as usize)
            .context("missing output")?;
        if let Some(o) = self.item(epoch, std::str::from_utf8(id)?)
            && o.seq.is_none_or(|s| s < seq)
        {
            o.seq = Some(seq);
            o.pcm.extend(
                pcm.as_chunks::<2>()
                    .0
                    .iter()
                    .map(|p| i16::from_le_bytes(*p)),
            );
        }
        Ok(())
    }
    fn report(&self, o: &Speech) -> Message {
        Message::text(json!({"type":"playback","outputId":o.id,"epoch":self.epoch,"playedMs":o.played as f64*1000./self.rate as f64,"ended":o.end&&o.pcm.is_empty()}).to_string())
    }
    fn render(&mut self, prefix: &[u8]) -> Result<(Vec<u8>, Vec<Message>)> {
        let mut pcm = prefix.to_vec();
        let mut reports = vec![];
        for _ in 0..self.rate / 50 {
            self.gain +=
                (self.target - self.gain).clamp(-40. / self.rate as f32, 40. / self.rate as f32);
            if self.fade > 0 {
                self.last *= (self.fade - 1) as f32 / self.fade as f32;
                self.fade -= 1
            } else {
                self.last = 0.;
                while let Some(o) = self.items.front_mut() {
                    if o.end && o.pcm.is_empty() {
                        let o = self.items.pop_front().unwrap();
                        reports.push(self.report(&o));
                        self.done.insert(o.id);
                        continue;
                    }
                    o.started |= o.end || o.pcm.len() >= self.rate * 60 / 1000;
                    if o.started
                        && let Some(v) = o.pcm.pop_front()
                    {
                        self.last = v as f32 * self.gain;
                        o.played += 1;
                        o.started = !o.pcm.is_empty();
                        if o.played.is_multiple_of(self.rate / 10) && !(o.end && o.pcm.is_empty()) {
                            reports.push(self.report(self.items.front().unwrap()))
                        }
                    }
                    break;
                }
            }
            pcm.extend((self.last as i16).to_le_bytes());
        }
        Ok((self.codec.packet(&pcm).context("Opus encode")?, reports))
    }
}
pub async fn run(
    cfg: Arc<Config>,
    sid: String,
    ticket: V,
    resume: V,
    mut input: mpsc::Receiver<Message>,
    out: Output,
    mut route: tokio::sync::watch::Receiver<String>,
) {
    let event = |v: V| json!({"t":"media.event","sessionId":sid,"data":v.to_string()});
    let mut live = false;
    let mut reported = false;
    let run = async {
        let mut ws = dial(&cfg.voice, "", "").await?;
        let mut hello = json!({"type":"hello","client":"pa-remote-iroh","v":1,"inputRate":16000,"outputRate":48000,"token":ticket});
        if resume.is_string() {
            hello["resumeToken"] = resume
        }
        ws.send(Message::text(hello.to_string())).await?;
        let mut prefix = vec![sid.len() as u8];
        prefix.extend(sid.as_bytes());
        let mut mic = Downlink::with_rate(16000)?;
        let mut queue: Option<Playback> = None;
        let mut tick = tokio::time::interval(Duration::from_millis(20));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            let msg = tokio::select! {
                biased;
                changed = route.changed() => {
                    changed?;
                    // The sender's new QUIC path starts at sequence zero.
                    mic = Downlink::with_rate(16000)?;
                    continue
                }
                _ = tick.tick() => {
                    if !route.borrow().is_empty() && let Some(q) = queue.as_mut() {
                        let (packet,reports) = q.render(&prefix)?;
                        out.media(DATAGRAM,packet);
                        for report in reports { ws.send(report).await? }
                    }
                    continue
                }
                cmd = input.recv() => {
                    match cmd.context("call closed")? {
                        Message::Binary(b) => {
                            if b.starts_with(&prefix) && let Some(samples) = mic.pcm(&b) {
                                for chunk in samples[prefix.len()..].chunks(640) {
                                    let mut frame=vec![1];
                                    frame.extend(chunk);
                                    ws.send(Message::binary(frame)).await?;
                                }
                            }
                        }
                        Message::Text(t) if serde_json::from_str::<V>(&t)?["type"] != "hangup" =>
                            ws.send(Message::Text(t)).await?,
                        _ => {
                            let end=Message::text(r#"{"type":"hangup"}"#);
                            let _=timeout(Duration::from_millis(250),ws.send(end)).await;
                            return Ok::<(),anyhow::Error>(())
                        }
                    }
                    continue
                }
                msg = ws.next() => msg.context("voice closed")??,
            };
            let t = match msg {
                Message::Binary(b) => {
                    if let Some(q) = queue.as_mut() {
                        q.push(&b)?
                    }
                    continue;
                }
                Message::Close(_) => bail!("voice closed"),
                Message::Text(t) => t,
                _ => continue,
            };
            let v: V = serde_json::from_str(&t)?;
            let epoch = v["epoch"].as_u64().unwrap_or_default() as u32;
            let id = text(&v, "outputId");
            match text(&v, "type") {
                "hello.ok" => {
                    let rate = v["outputRate"].as_u64().context("rate")? as usize;
                    queue = Some(Playback::new(epoch, rate)?);
                }
                "notice" => reported |= v["level"] == "error" || (!live && v["level"] == "warn"),
                "state" if v["connection"] == "live" => {
                    ensure!(queue.is_some(), "no handshake");
                    live = true;
                    reported = false
                }
                "flush" | "duck" | "output.start" | "output.end" => {
                    let q = queue.as_mut().context("no handshake")?;
                    match text(&v, "type") {
                        "flush" if epoch >= q.epoch => {
                            if let Some(o) = q.items.front() {
                                ws.send(q.report(o)).await?
                            }
                            if q.epoch != epoch {
                                q.done.clear()
                            }
                            q.epoch = epoch;
                            q.items.clear();
                            q.fade = q.rate / 200;
                        }
                        "duck" => q.target = if v["on"] == true { 0.2 } else { 1. },
                        "output.start" | "output.end" => {
                            if let Some(o) = q.item(epoch, id) {
                                o.end |= v["type"] == "output.end"
                            }
                        }
                        _ => {}
                    }
                    continue;
                }
                _ => {}
            }
            out.envelope(json!({"t":"media.event","sessionId":sid,"data":t.as_str()}))
                .await?;
            if v["type"] == "state" && v["connection"] == "ended" {
                return Ok(());
            }
        }
    };
    if run.await.is_err() {
        if !reported {
            let _=out.envelope(event(json!({"type":"notice","level":"error","text":if live{"语音服务连接中断，请重新拨打"}else{"语音服务未能接通，请稍后再试"}}))).await;
        }
        let _ = out
            .envelope(event(
                json!({"type":"state","connection":"ended","floor":"quiet"}),
            ))
            .await;
    }
    let _ = out
        .envelope(json!({"t":"media.close","sessionId":sid,"reason":"ended"}))
        .await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn playback_waits_for_buffer_and_reports_the_last_sample() -> Result<()> {
        let mut q = Playback::new(4, 24000)?;
        let speech = q.item(4, "out").unwrap();
        speech.pcm.extend([1500; 480]);
        let prefix = [1, b'x'];
        q.render(&prefix)?;
        assert_eq!(q.items[0].played, 0);
        q.items[0].pcm.extend([1500; 960]);
        q.render(&prefix)?;
        assert_eq!(q.items[0].played, 480);
        q.items[0].end = true;
        q.render(&prefix)?;
        q.render(&prefix)?;
        let (_, reports) = q.render(&prefix)?;
        let last: V = serde_json::from_str(reports.last().unwrap().to_text()?)?;
        assert_eq!(last["playedMs"], 60.0);
        assert_eq!(last["ended"], true);
        assert!(q.item(4, "out").is_none());
        assert!(q.item(3, "late").is_none());
        Ok(())
    }

    #[test]
    fn opus_microphone_resumes_at_sequence_zero_on_new_path() -> Result<()> {
        let mut pcm = vec![1, b'm'];
        for i in 0..960 {
            let sample = (12000. * (std::f32::consts::TAU * 500. * i as f32 / 48000.).sin()) as i16;
            pcm.extend(sample.to_le_bytes());
        }
        let mut mic = Downlink::with_rate(16000)?;
        let mut sender = Uplink::new()?;
        let first = sender.packet(&pcm).unwrap();
        assert!(mic.pcm(&first).is_some());
        assert!(mic.pcm(&first).is_none());
        let resumed = Downlink::with_rate(16000)?.pcm(&first).unwrap();
        assert_eq!(resumed.len(), 642);
        assert!(
            resumed[2..]
                .as_chunks::<2>()
                .0
                .iter()
                .any(|s| i16::from_le_bytes(*s).unsigned_abs() > 1000)
        );
        Ok(())
    }
}
