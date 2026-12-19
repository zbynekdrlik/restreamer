//! Watches one live broadcast against another one of the same program, to check
//! the watch on real live sound without a box (#467):
//! `cargo run --release --example live -- <yt-dlp> <program video> <output video>`

use std::time::Duration;

use rs_output_watch::aac::adts_frames;
use rs_output_watch::finder::YtDlp;
use rs_output_watch::hls;
use rs_output_watch::program::Program;
use rs_output_watch::watch::{Timing, Watch};

/// Feeds the sound of `video` to `program`, 5 segments back from the live edge.
async fn feed(finder: YtDlp, video: String, program: Program) -> Result<(), String> {
    let err = |e: reqwest::Error| e.without_url().to_string();
    let get = async |url: reqwest::Url| {
        let reply = reqwest::get(url).await?.error_for_status()?;
        reply.bytes().await
    };
    let mut ear = program.ear();
    let (mut next, mut header) = (None, false);
    loop {
        let at = finder.find(&video).await?;
        for _ in 0..600 {
            let text = get(at.clone()).await.map_err(err)?;
            let list = hls::parse(&String::from_utf8_lossy(&text), &at).ok_or("no playlist")?;
            let edge = list.segments[list.segments.len().saturating_sub(5)..].first();
            let from = next.or(edge.map(|s| s.seq));
            for s in list.segments.iter().filter(|s| Some(s.seq) >= from) {
                let segment = get(s.url.clone()).await.map_err(err)?;
                for (format, frame) in adts_frames(&segment) {
                    if !header {
                        let rate = if format.rate == 48_000 { 3 } else { 4 };
                        ear.hear(
                            0,
                            &[0xAF, 0, 0x10 | rate >> 1, rate << 7 | format.channels << 3],
                        );
                        header = true;
                    }
                    ear.hear(0, &[&[0xAF, 1], frame].concat());
                }
                next = Some(s.seq + 1);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [file, program_video, output_video] = args.as_slice() else {
        panic!("usage: live <yt-dlp> <program video> <output video>");
    };
    let finder = YtDlp { file: file.into() };
    let program = Program::default();
    let watch = Watch::new(
        Timing::default(),
        finder.clone(),
        program.clone(),
        output_video,
    );
    let status = watch.status();
    tokio::spawn(watch.run(|r| println!("JUMP {r:?}")));
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let s = status.lock().expect("status").clone();
            println!(
                "{:?} behind {:?}, {} jumps",
                s.unknown,
                s.behind_secs,
                s.jumps.len()
            );
        }
    });
    let why = feed(finder, program_video.clone(), program).await;
    panic!("the program ended: {why:?}");
}
