//! 20 ms mono. Mobile runs at 48 kHz, host uses the negotiated PCM rates.
//! Keep codec state per call, ignore duplicates and conceal short gaps.
use anyhow::Result;
use kodecs_opus::{Application, Decoder, Encoder, Mapping};
const SAMPLES: usize = 960;

fn split(data: &[u8]) -> Option<(&[u8], &[u8])> {
    let n = usize::from(*data.first()?);
    if !(1..=96).contains(&n) {
        return None;
    }
    data.split_at_checked(1 + n)
}

pub struct Uplink {
    enc: Encoder,
    samples: usize,
    id: Vec<u8>,
    seq: u32,
}
impl Uplink {
    pub fn new() -> Result<Self> {
        Self::with_rate(48000)
    }
    pub fn with_rate(rate: u32) -> Result<Self> {
        let mut enc = Encoder::new(rate, 1, Application::Voip)?;
        enc.set_bitrate(24000)?;
        Ok(Self {
            enc,
            samples: rate as usize / 50,
            id: vec![],
            seq: 0,
        })
    }
    pub fn packet(&mut self, bytes: &[u8]) -> Option<Vec<u8>> {
        let (id, pcm) = split(bytes)?;
        if pcm.len() != self.samples * 2 {
            return None;
        }
        if self.id != id {
            self.enc.reset().ok()?;
            self.id = id.to_owned();
            self.seq = 0;
        }
        let mut wave = [0f32; SAMPLES];
        for (sample, pair) in wave.iter_mut().zip(pcm.as_chunks::<2>().0) {
            *sample = f32::from(i16::from_le_bytes([pair[0], pair[1]])) / 32768.0;
        }
        let mut data = vec![0; id.len() + 4 + 960];
        data[..id.len()].copy_from_slice(id);
        data[id.len()..id.len() + 4].copy_from_slice(&self.seq.to_be_bytes());
        let n = self
            .enc
            .encode_float(&wave[..self.samples], &mut data[id.len() + 4..])
            .ok()?;
        self.seq = self.seq.wrapping_add(1);
        data.truncate(id.len() + 4 + n);
        Some(data)
    }
}
pub struct Downlink {
    dec: Decoder,
    samples: usize,
    id: Vec<u8>,
    last: Option<u32>,
}
impl Downlink {
    pub fn new() -> Result<Self> {
        Self::with_rate(48000)
    }
    pub fn with_rate(rate: u32) -> Result<Self> {
        Ok(Self {
            samples: rate as usize / 50,
            dec: Decoder::new(rate, &Mapping::family0(1)?)?,
            id: vec![],
            last: None,
        })
    }
    pub fn pcm(&mut self, data: &[u8]) -> Option<Vec<u8>> {
        let (id, payload) = split(data)?;
        let (index, packet) = payload.split_at_checked(4)?;
        if packet.is_empty() {
            return None;
        }
        let seq = u32::from_be_bytes(index.try_into().ok()?);
        if self.id != id {
            self.dec.reset().ok()?;
            self.id = id.to_owned();
            self.last = None;
        }
        let mut pcm = [0f32; SAMPLES];
        let mut out = id.to_owned();
        let gap = match self.last {
            Some(n) if n >= seq => return None,
            Some(n) => (seq - n - 1).min(2),
            None => 0,
        };
        for i in 0..=gap {
            let n = self
                .dec
                .decode_float(
                    if i == gap { packet } else { &[] },
                    &mut pcm[..self.samples],
                )
                .ok()?;
            for v in &pcm[..n] {
                out.extend_from_slice(&((*v * 32768.0) as i16).to_le_bytes())
            }
        }
        self.last = Some(seq);
        Some(out)
    }
}
