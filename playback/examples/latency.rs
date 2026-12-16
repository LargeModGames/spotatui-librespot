//! Opt-in network benchmark. Reads the existing login, uses no file cache,
//! sends no Connect commands and discards PCM instead of opening a device.
//! Times are microseconds to the first PCM packet and the first packet above
//! 0.0001. The latter includes simulated pacing and OS sleep jitter, excluding
//! speaker output. Set SPOTATUI_BENCH_CACHE to the streaming cache directory
//! and pass two Spotify track URIs as arguments.
use librespot_core::{SpotifyUri, cache::Cache, config::SessionConfig, session::Session};
use spotatui_librespot_playback::{
    SAMPLES_PER_SECOND,
    audio_backend::{Sink, SinkResult},
    config::{Bitrate, PlayerConfig},
    convert::Converter,
    decoder::AudioPacket,
    mixer::NoOpVolume,
    player::{Player, PlayerEvent, PlayerEventChannel},
};
use std::{
    env,
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

struct Probe(mpsc::UnboundedSender<(Instant, bool)>);
impl Sink for Probe {
    fn write(&mut self, packet: AudioPacket, _: &mut Converter) -> SinkResult<()> {
        let now = Instant::now();
        let data = packet.samples().expect("PCM decoder");
        let _ = self.0.send((now, data.iter().any(|s| s.abs() > 0.0001)));
        std::thread::sleep(Duration::from_secs_f64(
            data.len() as f64 / SAMPLES_PER_SECOND as f64,
        ));
        Ok(())
    }
}

async fn wait(rx: &mut PlayerEventChannel, wanted: impl Fn(&PlayerEvent) -> bool) {
    while let Some(event) = rx.recv().await {
        assert!(
            !matches!(event, PlayerEvent::Unavailable { .. }),
            "track unavailable"
        );
        if wanted(&event) {
            return;
        }
    }
    panic!("player exited");
}

async fn packet(rx: &mut mpsc::UnboundedReceiver<(Instant, bool)>, start: Instant, kind: &str) {
    let mut first = None;
    while let Some((now, signal)) = rx.recv().await {
        if now < start {
            continue;
        }
        let us = (now - start).as_micros();
        first.get_or_insert(us);
        if signal {
            println!("{kind} packet_us={} signal_packet_us={us}", first.unwrap());
            return;
        }
    }
    panic!("sink closed");
}

#[tokio::main]
async fn main() {
    let path =
        PathBuf::from(env::var_os("SPOTATUI_BENCH_CACHE").expect("explicit cache directory"));
    let tracks: Vec<_> = env::args()
        .skip(1)
        .map(|s| SpotifyUri::from_uri(&s).unwrap())
        .collect();
    assert_eq!(tracks.len(), 2);
    assert!(path.join("credentials.json").is_file());
    let login = Cache::new(Some(path), None, None, None)
        .unwrap()
        .credentials()
        .expect("cached login");
    let session = Session::new(SessionConfig::default(), None);
    let at = Instant::now();
    tokio::time::timeout(Duration::from_secs(30), session.connect(login, false))
        .await
        .unwrap()
        .expect("login");
    tokio::time::timeout(Duration::from_secs(3), async {
        while session.get_user_attribute("type").is_none() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(session.get_user_attribute("type").as_deref() == Some("premium"));
    println!("session_us={}", at.elapsed().as_micros());
    let (tx, mut rx) = mpsc::unbounded_channel();
    let config = PlayerConfig {
        bitrate: Bitrate::Bitrate320,
        ..Default::default()
    };
    let player = Player::new(config, session.clone(), Box::new(NoOpVolume), move || {
        Box::new(Probe(tx))
    });
    let mut events = player.get_player_event_channel();
    for i in 0..6 {
        println!("round={i}");
        tokio::time::timeout(Duration::from_secs(25), async {
            let at = Instant::now();
            player.load(tracks[i % 2].clone(), true, 0);
            packet(&mut rx, at, "load").await;
            player.pause();
            wait(&mut events, |e| matches!(e, PlayerEvent::Paused { .. })).await;
            let at = Instant::now();
            player.play();
            packet(&mut rx, at, "resume").await;
            player.pause();
            wait(&mut events, |e| matches!(e, PlayerEvent::Paused { .. })).await;
            let at = Instant::now();
            player.seek(30000);
            player.play();
            packet(&mut rx, at, "seek_play").await;
            player.stop();
            wait(&mut events, |e| matches!(e, PlayerEvent::Stopped { .. })).await;
            let at = Instant::now();
            let next = &tracks[1 - i % 2];
            player.preload(next.clone());
            wait(
                &mut events,
                |e| matches!(e, PlayerEvent::Preloading { track_id } if track_id == next),
            )
            .await;
            println!("preparation_us={}", at.elapsed().as_micros());
            let at = Instant::now();
            player.load(next.clone(), true, 0);
            packet(&mut rx, at, "prepared").await;
            player.stop();
            wait(&mut events, |e| matches!(e, PlayerEvent::Stopped { .. })).await;
        })
        .await
        .expect("playback deadline");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    session.shutdown();
}
