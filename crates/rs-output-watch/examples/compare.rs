//! `compare <program.aac> <output.aac>`: both ADTS. Prints where the output
//! skips or repeats the program.
use rs_output_watch::aac::{Decoder, adts_frames};
use rs_output_watch::history::History;
use rs_output_watch::print::{Print, Printer, RATE};
use rs_output_watch::tracker::{KEEP, Tracker};

fn prints(path: &str) -> Vec<Print> {
    let data = std::fs::read(path).unwrap();
    let (mut dec, mut pr, mut out, mut pcm) = (None, None, Vec::new(), Vec::new());
    for (format, frame) in adts_frames(&data) {
        let d = dec.get_or_insert_with(|| Decoder::new(format).unwrap());
        pcm.clear();
        d.decode(frame, &mut pcm);
        pr.get_or_insert_with(|| Printer::new(format.rate))
            .push(&pcm, &mut out);
    }
    out
}

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let (src, out) = std::thread::scope(|s| {
        let x = s.spawn(|| prints(&a[0]));
        let out = prints(&a[1]);
        (x.join().unwrap(), out)
    });
    // Live, the program is this many seconds ahead of the output.
    let ahead = 150 * RATE;
    let (mut program, mut t) = (History::new(KEEP), Tracker::default());
    program.push(&src[..ahead]);
    let started = std::time::Instant::now();
    let (mut place, mut dark) = (None, 0);
    for (i, sec) in out.chunks(RATE).enumerate() {
        let next = (ahead + i * RATE).min(src.len());
        program.push(&src[next..(next + RATE).min(src.len())]);
        for j in t.push(sec, &program) {
            println!(
                "{i:5} s: {:?} {:.2} s, output {:.2}, program {:.2}",
                j.kind,
                j.secs,
                j.output as f32 / RATE as f32,
                j.program as f32 / RATE as f32
            );
        }
        if t.unmatched_secs() > 10.0 {
            dark += 1;
        }
        if place != t.place() {
            println!("{i:5} s: place {:?} -> {:?}", place, t.place());
            place = t.place();
        }
    }
    println!(
        "{} s output, {dark} s without a match for over 10 s, {:?} CPU",
        out.len() / RATE,
        started.elapsed()
    );
}
