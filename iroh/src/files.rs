//! Native stores own jobs and permissions. Rust owns the on-wire transaction,
//! resume offsets, bounded disk reads and verified download commits.
use crate::link::text;
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value as V, json};
use std::{
    fs::{File, OpenOptions},
    io::{Read, Seek, SeekFrom, Write},
    path::PathBuf,
};

const CHUNK: u64 = 256 * 1024;
pub struct Block {
    id: String,
    path: PathBuf,
    start: u64,
    size: u64,
    method: &'static str,
}
impl Block {
    pub fn prepare(cmd: &V, token: &str) -> Result<(Self, V)> {
        let p = &cmd["part"];
        let id = text(p, "id");
        ensure!(
            !id.is_empty() && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
            "invalid part"
        );
        let path = PathBuf::from(text(cmd, "file"));
        ensure!(
            path.file_name().and_then(|s| s.to_str()) == Some(id),
            "staging mismatch"
        );
        let size = p["size"].as_u64().context("size")?;
        let start = p["offset"].as_u64().context("offset")?;
        ensure!(start <= size, "invalid offset");
        let mut env =
            json!({"id":cmd["id"],"t":"http.req","path":format!("/pa-app/files/hub/{id}")});
        let mut h = json!({"Authorization":format!("Bearer {token}")});
        let download = text(cmd, "download");
        let method = if cmd["cancel"] == true {
            "DELETE"
        } else if !download.is_empty() {
            env["path"] = json!(format!("/pa-app/files/{download}"));
            if size > 0 {
                h["Range"] = json!(format!("bytes={start}-{}", size.min(start + CHUNK) - 1));
            }
            "GET"
        } else if cmd["offered"] != true {
            h["X-File-Size"] = json!(size.to_string());
            h["X-File-Name"] = json!(
                percent_encoding::utf8_percent_encode(
                    text(p, "name"),
                    percent_encoding::NON_ALPHANUMERIC
                )
                .to_string()
            );
            h["X-File-Destination"] = cmd["destination"].clone();
            h["Content-Type"] = p["mime"].clone();
            "POST"
        } else {
            let mut data = vec![0; (size - start).min(CHUNK) as usize];
            let mut file = File::open(&path)?;
            file.seek(SeekFrom::Start(start))?;
            file.read_exact(&mut data)?;
            h["X-File-Offset"] = json!(start.to_string());
            env["bodyB64"] = json!(STANDARD.encode(data));
            "PUT"
        };
        env["headers"] = h;
        env["method"] = json!(method);
        Ok((
            Self {
                id: text(cmd, "id").into(),
                path,
                start,
                size,
                method,
            },
            env,
        ))
    }
    pub fn commit(self, e: &V) -> Result<V> {
        let status = e["status"].as_u64().unwrap_or_default();
        let data = STANDARD.decode(text(e, "bodyB64"))?;
        let mut reply = json!({"t":"http.res","id":self.id,"status":status,"method":self.method,"reason":e["reason"]});
        if self.method == "DELETE" {
            reply["committed"] = json!(
                status == 200
                    && serde_json::from_slice::<V>(&data).unwrap_or_default()["state"]
                        == "committed"
            );
        } else if matches!(status, 200 | 206) {
            if self.method == "GET" {
                let end = self.start + data.len() as u64;
                ensure!(
                    end <= self.size && data.len() <= CHUNK as usize,
                    "bad download"
                );
                if self.size > 0 {
                    ensure!(
                        end > self.start
                            && status == 206
                            && e["headers"]["content-range"]
                                == format!("bytes {}-{}/{}", self.start, end - 1, self.size),
                        "bad range"
                    )
                }
                let mut file = OpenOptions::new().write(true).open(self.path)?;
                ensure!(file.metadata()?.len() >= self.start, "short download");
                file.seek(SeekFrom::Start(self.start))?;
                file.write_all(&data)?;
                file.set_len(end)?;
                file.sync_data()?;
                reply["offset"] = json!(end);
                reply["committed"] = json!(end == self.size);
            } else {
                let body: V = serde_json::from_slice(&data)?;
                let end = body["offset"].as_u64().context("offset")?;
                let done = body["state"] == "committed";
                ensure!(
                    end <= self.size
                        && (!done || end == self.size)
                        && !text(&body, "id").is_empty(),
                    "bad upload receipt"
                );
                reply["offset"] = json!(end);
                reply["ref"] = body["id"].clone();
                reply["committed"] = json!(done);
            }
        }
        Ok(reply)
    }
    pub fn matches(&self, e: &V) -> bool {
        e["id"] == self.id
    }
}
