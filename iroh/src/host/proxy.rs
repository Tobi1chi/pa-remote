//! Preserve the gateway's route boundary and attach authenticated headers here.
use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{SinkExt, StreamExt};
use hyper::{HeaderMap, Method, body::Bytes};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, tungstenite::client::IntoClientRequest};

fn url(base: &str, path: &str) -> Result<String> {
    let decoded =
        percent_encoding::percent_decode_str(path.split('?').next().unwrap()).decode_utf8()?;
    ensure!(
        ["/pa-app/", "/pa-ui/", "/pa-remote/"]
            .iter()
            .any(|prefix| decoded.starts_with(prefix))
            && !decoded.contains("..")
            && !decoded.contains('\\'),
        "forbidden path"
    );
    Ok(format!("{base}{path}"))
}
fn headers(e: &V) -> HeaderMap {
    let mut map = HeaderMap::new();
    if let Some(h) = e["headers"].as_object() {
        for (k, v) in h {
            if let (Ok(k), Some(v)) = (hyper::header::HeaderName::try_from(k), v.as_str())
                && let Ok(v) = v.parse()
            {
                map.insert(k, v);
            }
        }
    }
    map
}
pub async fn request(
    net: &Net,
    path: &str,
    method: Method,
    mut headers: HeaderMap,
    body: Bytes,
    device: &str,
    session: &str,
) -> Result<reqwest::Response> {
    for key in [
        "host",
        "connection",
        "transfer-encoding",
        "upgrade",
        "content-length",
        "x-pa-remote-device",
        "x-pa-remote-session",
    ] {
        headers.remove(key);
    }
    if !device.is_empty() {
        headers.insert("x-pa-remote-device", device.parse()?);
        headers.insert("x-pa-remote-session", session.parse()?);
    }
    Ok(net
        .http
        .request(method, url(&net.cfg.dsh, path)?)
        .headers(headers)
        .body(body)
        .send()
        .await?)
}
pub async fn websocket(
    base: &str,
    path: &str,
    h: HeaderMap,
    device: &str,
) -> Result<WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>> {
    let mut req = ws_url(&url(base, path)?).into_client_request()?;
    for k in ["authorization", "sec-websocket-protocol"] {
        if let Some(v) = h.get(k) {
            req.headers_mut().insert(k, v.clone());
        }
    }
    if !device.is_empty() {
        req.headers_mut()
            .insert("x-pa-remote-device", device.parse()?);
    }
    Ok(timeout(
        Duration::from_secs(10),
        tokio_tungstenite::connect_async(req),
    )
    .await??
    .0)
}
pub async fn http(net: Net, device: String, e: V, out: Output) {
    let path = text(&e, "path");
    let response = async {
        let method = e["method"].as_str().unwrap_or("GET").parse()?;
        let body = STANDARD.decode(text(&e, "bodyB64"))?;
        if path == "/pa-app/pair" {
            let request: V = serde_json::from_slice(&body)?;
            ensure!(
                !device.is_empty() && request["device"]["id"] == device,
                "pairing device mismatch"
            );
        }
        let mut r = request(
            &net,
            path,
            method,
            headers(&e),
            Bytes::from(body),
            &device,
            &out.owner,
        )
        .await?;
        let mut h = json!({});
        for (k, v) in r.headers() {
            if let Ok(value) = v.to_str() {
                h[k.as_str()] = json!(value)
            }
        }
        let mut body = Vec::new();
        while let Some(bytes) = r.chunk().await? {
            ensure!(body.len() + bytes.len() < 8 << 20, "response too large");
            body.extend_from_slice(&bytes)
        }
        Ok::<_, anyhow::Error>(
            json!({"t":"http.res","status":r.status().as_u16(),"headers":h,"bodyB64":STANDARD.encode(body)}),
        )
    };
    let mut reply = response
        .await
        .unwrap_or_else(|_| json!({"t":"http.res","status":502}));
    reply["id"] = e["id"].clone();
    let _ = out.envelope(reply).await;
}
pub async fn ws(net: Net, device: String, e: V, mut input: mpsc::Receiver<Message>, out: Output) {
    let sid = &e["sid"];
    let run = async {
        let mut ws = websocket(&net.cfg.dsh, text(&e, "path"), headers(&e), &device).await?;
        out.envelope(json!({"t":"ws.opened","sid":sid})).await?;
        loop {
            tokio::select! {
            input=input.recv()=>ws.send(input.context("channel closed")?).await?,
            msg=ws.next()=>match msg.context("upstream closed")??{
            Message::Text(t)=>out.envelope(json!({"t":"ws.text","sid":sid,"data":t.as_str()})).await?,
            Message::Binary(b)=>out.envelope(json!({"t":"ws.bin","sid":sid,"dataB64":STANDARD.encode(b)})).await?,
            Message::Close(f)=>break Ok::<_,anyhow::Error>(f.map(|v|(u16::from(v.code),v.reason.to_string())).unwrap_or((1000,String::new()))),
            _=>{}
            }
            }
        }
    };
    let (code, reason) = run.await.unwrap_or((1011, "upstream-error".into()));
    let _ = out
        .envelope(json!({"t":"ws.close","sid":sid,"code":code,"reason":reason}))
        .await;
}
pub fn message(e: &V) -> Result<Message> {
    use tokio_tungstenite::tungstenite::protocol::CloseFrame;
    Ok(match kind(e) {
        "ws.text" => Message::text(text(e, "data").to_string()),
        "ws.bin" => Message::binary(STANDARD.decode(text(e, "dataB64"))?),
        _ => Message::Close(Some(CloseFrame {
            code: (e["code"].as_u64().unwrap_or(1000) as u16).into(),
            reason: text(e, "reason").to_string().into(),
        })),
    })
}
