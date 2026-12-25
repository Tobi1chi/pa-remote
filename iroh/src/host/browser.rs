use super::*;
use futures_util::{SinkExt, StreamExt};
use std::process::Stdio;
use tokio::{io::AsyncReadExt, process::Command};

/// The phone sees the whole display, CDP counts CSS pixels from the page's top left corner.
/// `None` is a spot outside the page, such as the address bar.
fn page_point(view: &V, x: f64, y: f64) -> Option<(f64, f64)> {
    let n = |i: usize| view[i].as_f64();
    let (left, top, outer, zoom) = (n(0)?, n(1)?, n(2)?, n(5)?);
    let (width, height) = (n(3)? * zoom, n(4)? * zoom);
    let (x, y) = (x - left, y - (top + outer - height));
    (x >= 0.0 && y >= 0.0 && x < width && y < height).then_some((x / zoom, y / zoom))
}
/// Chrome acts on these keys only when the key code comes along.
fn key_events(key: &str) -> Result<Vec<V>> {
    let code = match key {
        "Enter" => 13,
        "Backspace" => 8,
        "Tab" => 9,
        _ => bail!("unsupported key"),
    };
    let event = |kind: &str| json!({"type":kind,"key":key,"code":key,"windowsVirtualKeyCode":code});
    let mut down = event("keyDown");
    if key == "Enter" {
        down["text"] = json!("\r");
    }
    Ok(vec![down, event("keyUp")])
}
async fn input(cdp: usize, msg: Message) -> Result<()> {
    let data: V = serde_json::from_str(msg.to_text()?)?;
    let mut e = data["event"].clone();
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
    if matches!(text(&e, "kind"), "tap" | "move" | "scroll") {
        ws.send(Message::text(
            json!({"id":0,"method":"Runtime.evaluate","params":{"returnByValue":true,"expression":
                "[screenX,screenY,outerHeight,innerWidth,innerHeight,devicePixelRatio]"}})
            .to_string(),
        ))
        .await?;
        // A page that is stuck, for example behind a dialog, gives no answer and takes no pointer.
        let Ok(Some(reply)) = timeout(Duration::from_millis(1500), ws.next()).await else {
            return Ok(());
        };
        let reply: V = serde_json::from_str(reply?.to_text()?)?;
        let (x, y) = (e["x"].as_f64().context("x")?, e["y"].as_f64().context("y")?);
        let Some((x, y)) = page_point(&reply["result"]["result"]["value"], x, y) else {
            return Ok(());
        };
        e["x"] = json!(x);
        e["y"] = json!(y);
    }
    let (method, events) = match text(&e, "kind") {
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
        "key" => ("Input.dispatchKeyEvent", key_events(text(&e, "key"))?),
        _ => bail!("invalid input"),
    };
    let sent = events.len();
    for (i, params) in events.into_iter().enumerate() {
        ws.send(Message::text(
            json!({"id":i+1,"method":method,"params":params}).to_string(),
        ))
        .await?
    }
    // Chrome drops a scroll that is still running when its connection closes. A click that
    // opens a dialog is answered only once the dialog is gone, so do not insist.
    let _ = timeout(Duration::from_millis(500), async {
        for _ in 0..sent {
            ws.next().await;
        }
    })
    .await;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pointer_is_counted_from_the_page() {
        // 1440x900 display, 88 px of tabs and address bar above the page.
        let view = json!([0, 0, 899, 1439, 811, 1]);
        assert_eq!(page_point(&view, 264.0, 302.0), Some((264.0, 214.0)));
        assert_eq!(page_point(&view, 264.0, 40.0), None);
        // A zoomed page reports fewer CSS pixels for the same area.
        let zoomed = json!([0, 0, 899, 719.5, 405.5, 2]);
        assert_eq!(page_point(&zoomed, 264.0, 302.0), Some((132.0, 107.0)));
        assert_eq!(page_point(&V::Null, 1.0, 1.0), None);
    }

    #[test]
    fn keys_carry_their_codes() {
        let enter = key_events("Enter").unwrap();
        assert_eq!((&enter[0]["windowsVirtualKeyCode"], &enter[0]["text"]), (&json!(13), &json!("\r")));
        assert_eq!(key_events("Backspace").unwrap()[0]["windowsVirtualKeyCode"], 8);
        assert!(key_events("F12").is_err());
    }
}
