//! Offline timings for the first command on a new player, a round trip on the
//! active thread, and shutdown. No login, network request or output device.
use librespot_core::{config::SessionConfig, session::Session};
use spotatui_librespot_playback::{
    audio_backend::{Sink, SinkResult},
    config::PlayerConfig,
    convert::Converter,
    decoder::AudioPacket,
    mixer::NoOpVolume,
    player::{Player, PlayerEvent, PlayerEventChannel},
};
use std::time::{Duration, Instant};

struct Silent;
impl Sink for Silent {
    fn write(&mut self, _: AudioPacket, _: &mut Converter) -> SinkResult<()> {
        unreachable!("no audio should reach this sink");
    }
}

async fn ping(player: &Player, events: &mut PlayerEventChannel, value: u16) {
    player.emit_volume_changed_event(value);
    assert!(matches!(
        events.recv().await,
        Some(PlayerEvent::VolumeChanged { volume }) if value == volume
    ));
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let hold = std::env::args().nth(1).as_deref() == Some("--hold");
    let session = Session::new(SessionConfig::default(), None);
    let mut first = Vec::new();
    let mut steady = Vec::new();
    let mut stop = Vec::new();
    if hold {
        println!("before");
        std::thread::sleep(Duration::from_secs(2));
    }
    for i in 0..34 {
        let start = Instant::now();
        let player = Player::new(
            PlayerConfig::default(),
            session.clone(),
            Box::new(NoOpVolume),
            || Box::new(Silent),
        );
        let mut events = player.get_player_event_channel();
        ping(&player, &mut events, 42).await;
        let boot = start.elapsed().as_nanos();
        if hold {
            println!("live");
            std::thread::sleep(Duration::from_secs(2));
            return;
        }
        let start = Instant::now();
        for n in 0..32 {
            ping(&player, &mut events, n).await;
        }
        let round_trip = start.elapsed().as_nanos() / 32;
        let start = Instant::now();
        drop(player);
        let shutdown = start.elapsed().as_nanos();
        if i >= 3 {
            first.push(boot);
            steady.push(round_trip);
            stop.push(shutdown);
        }
    }
    println!("perf player_command batch=1 ns={first:?}");
    println!("perf player_round_trip batch=32 ns={steady:?}");
    println!("perf player_shutdown batch=1 ns={stop:?}");
}
