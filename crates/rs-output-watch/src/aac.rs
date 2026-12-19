//! AAC-LC to mono samples. A frame that does not decode becomes silence of the
//! same length: the position in the sound must never slip.

use symphonia_codec_aac::AacDecoder;
use symphonia_core::audio::layouts;
use symphonia_core::codecs::audio::well_known::CODEC_ID_AAC;
use symphonia_core::codecs::audio::{AudioCodecParameters, AudioDecoder, AudioDecoderOptions};
use symphonia_core::packet::PacketRef;
use symphonia_core::units::{Duration, Timestamp};

/// Samples per channel in one AAC frame.
pub const FRAME: usize = 1024;

const RATES: [u32; 13] = [
    96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025, 8_000,
    7_350,
];

/// Sample rate and channels of an AAC stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Format {
    pub rate: u32,
    pub channels: u8,
}

impl Format {
    /// From an AudioSpecificConfig (the RTMP sequence header after its 2 bytes).
    pub fn from_asc(asc: &[u8]) -> Option<Self> {
        // Object type 5 bits, rate 4, channels 4.
        let bits = u16::from_be_bytes(*asc.first_chunk()?);
        Self::new(bits >> 7 & 0xF, bits >> 3 & 0xF)
    }

    fn new(rate_index: u16, channels: u16) -> Option<Self> {
        let rate = *RATES.get(usize::from(rate_index))?;
        let channels = u8::try_from(channels).ok()?;
        matches!(channels, 1 | 2).then_some(Self { rate, channels })
    }
}

/// Splits ADTS data (one HLS segment, an ID3 tag in front allowed) into raw
/// AAC frames. Stops at the first byte that is no frame.
pub fn adts_frames(data: &[u8]) -> impl Iterator<Item = (Format, &[u8])> {
    let mut rest = skip_id3(data);
    std::iter::from_fn(move || {
        // Sync 12 bits, version 1, layer 2, no CRC 1; profile 2, rate 4,
        // private 1, channels 3, flags 4, length 13, ...
        let h: &[u8; 7] = rest.first_chunk()?;
        let sync = u16::from_be_bytes([h[0], h[1]]);
        if sync & 0xFFF6 != 0xFFF0 {
            return None;
        }
        let bits = u32::from_be_bytes([h[2], h[3], h[4], h[5]]);
        let len = (bits >> 5 & 0x1FFF) as usize;
        let head = if sync & 1 == 1 { 7 } else { 9 };
        let frame = rest.get(head..len)?;
        let format = Format::new((bits >> 26 & 0xF) as u16, (bits >> 22 & 0x7) as u16)?;
        rest = &rest[len..];
        Some((format, frame))
    })
}

fn skip_id3(data: &[u8]) -> &[u8] {
    let Some(h) = data.get(..10).filter(|h| h.starts_with(b"ID3")) else {
        return data;
    };
    let size = h[6..10]
        .iter()
        .fold(0, |n, b| n * 128 + usize::from(b & 0x7F));
    data.get(10 + size..).unwrap_or_default()
}

/// Decodes the frames of one stream, in order.
pub struct Decoder {
    format: Format,
    inner: AacDecoder,
    interleaved: Vec<f32>,
}

impl Decoder {
    pub fn new(format: Format) -> Option<Self> {
        let mut p = AudioCodecParameters::new();
        p.for_codec(CODEC_ID_AAC)
            .with_sample_rate(format.rate)
            .with_channels(if format.channels == 1 {
                layouts::CHANNEL_LAYOUT_MONO
            } else {
                layouts::CHANNEL_LAYOUT_STEREO
            });
        let inner = AacDecoder::try_new(&p, &AudioDecoderOptions::default()).ok()?;
        Some(Self {
            format,
            inner,
            interleaved: Vec::new(),
        })
    }

    pub fn format(&self) -> Format {
        self.format
    }

    /// Appends the [`FRAME`] mono samples of `frame` to `out`.
    pub fn decode(&mut self, frame: &[u8], out: &mut Vec<f32>) {
        let end = out.len() + FRAME;
        let packet = PacketRef::new(0, Timestamp::new(0), Duration::new(FRAME as u64), frame);
        self.interleaved.clear();
        if let Ok(b) = self.inner.decode_ref(&packet) {
            b.copy_to_vec_interleaved(&mut self.interleaved);
        }
        let ch = usize::from(self.format.channels);
        out.extend(
            self.interleaved
                .chunks_exact(ch)
                .map(|s| s.iter().sum::<f32>() / ch as f32),
        );
        out.resize(end, 0.0);
    }
}

#[cfg(test)]
#[path = "aac_tests.rs"]
mod tests;
