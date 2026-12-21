use super::*;
use futures_util::SinkExt;
use std::process::Stdio;
use tokio::{io::AsyncReadExt, process::Command};

async fn input(cdp: usize, msg: Message) -> Result<()> {
    let data: V = serde_json::from_str(msg.to_text()?)?;
    let e = &data["event"];
    let targets: Vec<V> = reqwest::Client::builder()
        .no_proxy()
        .build()?
        .get(format!("http://127.0.0.1:{cdp}/json/list"))
        .send()
        .await?
        .json()
        .await?;
    let target = targets
        .iter()
        .find(|t| t["id"] == data["window"])
        .context("no browser target")?;
    let url = text(target, "webSocketDebuggerUrl");
    ensure!(
        url.starts_with(&format!("ws://127.0.0.1:{cdp}/"))
            || url.starts_with(&format!("ws://localhost:{cdp}/")),
        "not local"
    );
    let mut ws = dial(url, "", "").await?;
    let (method, events) = match text(e, "kind") {
        "tap" => (
            "Input.dispatchMouseEvent",
            ["mousePressed", "mouseReleased"]
                .map(|t| json!({"type":t,"x":e["x"],"y":e["y"],"button":"left","clickCount":1}))
                .to_vec(),
        ),
        "move" => (
            "Input.dispatchMouseEvent",
            vec![json!({"type":"mouseMoved","x":e["x"],"y":e["y"]})],
        ),
        "scroll" => (
            "Input.dispatchMouseEvent",
            vec![
                json!({"type":"mouseWheel","x":e["x"],"y":e["y"],"deltaX":e["dx"],"deltaY":e["dy"]}),
            ],
        ),
        "text" | "otp" => ("Input.insertText", vec![json!({"text":e["text"]})]),
        "key" => (
            "Input.dispatchKeyEvent",
            ["keyDown", "keyUp"]
                .map(|t| json!({"type":t,"key":e["key"]}))
                .to_vec(),
        ),
        _ => bail!("invalid input"),
    };
    for (i, params) in events.into_iter().enumerate() {
        ws.send(Message::text(
            json!({"id":i+1,"method":method,"params":params}).to_string(),
        ))
        .await?
    }
    Ok(())
}
async fn capture(cfg: &Config, sid: &str, out: &Output) -> Result<()> {
    let mut cmd = Command::new("ffmpeg");
    cmd.kill_on_drop(true)
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .stdout(Stdio::piped());
    let size = format!("{}x{}", cfg.width, cfg.height);
    if cfg.pattern {
        cmd.args([
            "-re",
            "-f",
            "lavfi",
            "-i",
            &format!("testsrc=size={size}:rate={}", cfg.fps),
        ]);
    } else {
        cmd.args([
            "-f",
            "x11grab",
            "-framerate",
            &cfg.fps.to_string(),
            "-video_size",
            &size,
            "-i",
            &cfg.display,
        ]);
    }
    let mut child = cmd
        .args([
            "-c:v",
            "libx264",
            "-preset",
            "ultrafast",
            "-tune",
            "zerolatency",
            "-profile:v",
            "baseline",
            "-pix_fmt",
            "yuv420p",
            "-b:v",
            "1200k",
            "-bf",
            "0",
            "-x264-params",
            "aud=1:repeat-headers=1:scenecut=0",
            "-g",
            &(cfg.fps * 2).to_string(),
            "-f",
            "h264",
            "pipe:1",
        ])
        .spawn()?;
    let mut reader = child.stdout.take().context("ffmpeg stdout")?;
    let mut buf = Vec::new();
    let mut start = 5;
    loop {
        if reader.read_buf(&mut buf).await? == 0 {
            bail!("capture closed")
        }
        while buf.len() > start {
            let Some(i) = buf[start..].windows(5).position(|v| v == [0, 0, 0, 1, 9]) else {
                start = 5.max(buf.len().saturating_sub(4));
                break;
            };
            let n = start + i;
            let mut frame = vec![
                u8::from(buf[..n].windows(4).any(|w| w == [0, 0, 1, 0x65])),
                sid.len() as u8,
            ];
            frame.extend(sid.as_bytes());
            frame.extend(buf.drain(..n));
            out.media(VIDEO, frame);
            start = 5;
        }
        ensure!(buf.len() < 2 << 20, "oversized video");
    }
}
pub async fn run(
    cfg: Arc<Config>,
    sid: String,
    mut commands: mpsc::Receiver<Message>,
    out: Output,
    mut lease: tokio::sync::watch::Receiver<String>,
) {
    let controls = async {
        while let Some(cmd) = commands.recv().await {
            let Ok(cmd) = cmd.to_text().map(str::to_owned) else {
                continue;
            };
            let Ok(data) = serde_json::from_str::<V>(&cmd) else {
                continue;
            };
            if text(&data, "token") != *lease.borrow_and_update() {
                continue;
            }
            // Discard both queued gestures and an in-flight CDP lookup on hand-back.
            let result = tokio::select! {
                biased;
                _=lease.changed()=>continue,
                result=timeout(Duration::from_secs(4),input(cfg.cdp,Message::text(cmd)))=>result
            };
            if !matches!(result, Ok(Ok(()))) {
                let _ = out
                    .envelope(json!({"t":"media.denied","sessionId":sid,"reason":"input-failed"}))
                    .await;
            }
        }
    };
    tokio::select! {_=capture(&cfg,&sid,&out)=>{},_=controls=>{}}
    let _ = out
        .envelope(json!({"t":"media.close","sessionId":sid,"reason":"capture-unavailable"}))
        .await;
}
