use super::*;

const HZ: u32 = 48_000;

/// `secs` of a tone that is switched on and off every 0.25 s.
fn beeps(hz: f32, rate: u32, secs: f32, gain: f32) -> Vec<f32> {
    (0..(secs * rate as f32) as usize)
        .map(|i| {
            let t = i as f32 / rate as f32;
            let on = (t * 4.0) as u32 % 2 == 1;
            let s = (std::f32::consts::TAU * hz * t).sin();
            if on { gain * s } else { 0.0 }
        })
        .collect()
}

fn prints(samples: &[f32], rate: u32) -> Vec<Print> {
    let mut out = Vec::new();
    Printer::new(rate).push(samples, &mut out);
    out
}

/// The loudest onset: its time slot and its band.
fn loudest(p: &[Print]) -> (usize, usize) {
    let at = |i: usize| (i / BANDS, i % BANDS);
    let all = p.as_flattened();
    at((0..all.len())
        .max_by(|a, b| all[*a].total_cmp(&all[*b]))
        .unwrap())
}

#[test]
fn fifty_prints_a_second_at_every_rate() {
    for rate in [44_100, 48_000] {
        // The last one needs four slots of samples.
        assert_eq!(prints(&vec![0.0; rate as usize], rate).len(), RATE - 3);
    }
}

#[test]
fn an_onset_shows_in_its_band_at_its_time() {
    // 16 bands from 100 to 4000 Hz: 1000 Hz is at 16 * ln(10) / ln(40) = 9.99.
    for (hz, band) in [(400.0, 6), (1050.0, 10), (3000.0, 14)] {
        let (slot, b) = loudest(&prints(&beeps(hz, HZ, 0.5, 0.5), HZ));
        assert_eq!(b, band, "{hz} Hz");
        // It starts at 0.25 s = slot 12.5.
        assert!((11..=13).contains(&slot), "{slot}");
    }
}

#[test]
fn the_gain_and_the_sample_rate_do_not_matter() {
    // A tone that swells twice a second, starting `late` seconds in.
    let swell = |rate: u32, gain: f32, late: f32| {
        let s: Vec<f32> = (0..2 * rate)
            .map(|i| {
                let t = i as f32 / rate as f32 + late;
                let up = 0.5 - 0.5 * (std::f32::consts::TAU * 2.0 * t).cos();
                gain * up * (std::f32::consts::TAU * 700.0 * t).sin()
            })
            .collect();
        prints(&s, rate)
    };
    let a = swell(HZ, 0.5, 0.0);
    let like = |b: &[Print]| {
        let dot = crate::history::dot;
        let n = a.len().min(b.len());
        dot(&a[..n], &b[..n]) / (dot(&a[..n], &a[..n]) * dot(&b[..n], &b[..n])).sqrt()
    };
    assert!(like(&swell(HZ, 0.25, 0.0)) > 0.95);
    assert!(like(&swell(44_100, 0.5, 0.0)) > 0.95);
    let other = like(&swell(HZ, 0.5, 0.25));
    assert!(other < 0.3, "its dips are at other times: {other}");
}

/// The slots of the output lie anywhere between those of the program. Live on
/// 19.12.2026: an advert that came a second time matched its first round better
/// than itself, 10 ms beside the slots.
#[test]
fn between_the_slots_it_is_the_same_sound() {
    let mut x = 1u32;
    let noise: Vec<f32> = (0..10 * HZ)
        .map(|_| {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            x as f32 / u32::MAX as f32 - 0.5
        })
        .collect();
    let a = prints(&noise, HZ);
    // Up to half a slot: beyond, the next slot is nearer.
    for late in [240, 480] {
        let b = prints(&noise[late..], HZ);
        let n = b.len();
        let dot = crate::history::dot;
        let like = dot(&a[..n], &b) / (dot(&a[..n], &a[..n]) * dot(&b, &b)).sqrt();
        assert!(like > 0.8, "{late} samples late: {like}");
    }
}

#[test]
fn codec_noise_in_a_silence_is_no_onset() {
    // -72 dB, switched on and off.
    let p = prints(&beeps(1000.0, HZ, 1.0, 0.00025), HZ);
    let max = p.as_flattened().iter().fold(0.0f32, |m, x| m.max(x.abs()));
    assert!(max < 0.1, "{max}");
}

#[test]
fn the_size_of_the_pieces_does_not_matter() {
    let s = beeps(700.0, HZ, 1.0, 0.5);
    let (mut p, mut out) = (Printer::new(HZ), Vec::new());
    for piece in s.chunks(1024) {
        p.push(piece, &mut out);
    }
    assert_eq!(out, prints(&s, HZ));
}

#[test]
fn the_first_print_is_no_onset() {
    assert_eq!(prints(&vec![0.5; 4000], HZ)[0], [0.0; BANDS]);
}
