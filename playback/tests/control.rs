//! Exercise the real command loop without a login or an output device.
//! fixtures/silence.flac is generated audio, 1.2 s, stereo 44.1 kHz,
//! 192 frames per block. The local URI duration is in whole seconds.
use librespot_core::{SpotifyUri, config::SessionConfig, session::Session};
use spotatui_librespot_playback::{
    audio_backend::{Sink, SinkResult},
    config::PlayerConfig,
    convert::Converter,
    decoder::AudioPacket,
    mixer::NoOpVolume,
    player::{Player, PlayerEvent},
};
use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);

struct Silent {
    writes: Arc<AtomicUsize>,
    resume: mpsc::Receiver<()>,
}

impl Sink for Silent {
    fn write(&mut self, _: AudioPacket, _: &mut Converter) -> SinkResult<()> {
        if self.writes.fetch_add(1, Ordering::Relaxed) == 0 {
            self.resume.recv_timeout(TIMEOUT).unwrap();
        }
        Ok(())
    }
}

#[tokio::test]
async fn control_bursts_leave_room_for_audio_and_pause_before_eof() {
    let (release, resume) = mpsc::channel();
    let writes = Arc::new(AtomicUsize::new(0));
    let sink = Silent {
        writes: writes.clone(),
        resume,
    };
    let config = PlayerConfig {
        local_file_directories: vec![
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures"),
        ],
        ..Default::default()
    };
    let player = Player::new(
        config,
        Session::new(SessionConfig::default(), None),
        Box::new(NoOpVolume),
        move || Box::new(sink),
    );
    let mut events = player.get_player_event_channel();
    let track = SpotifyUri::Local {
        artist: "Probe".into(),
        album_title: "Suite".into(),
        track_title: "TrackA".into(),
        duration: Duration::from_secs(1),
    };
    player.load(track, true, 0);
    tokio::time::timeout(TIMEOUT, async {
        let mut received = 0;
        loop {
            match events.recv().await.expect("player exited") {
                PlayerEvent::Playing { .. } => {
                    // More than a Tokio task's cooperative budget in one continuous play.
                    for volume in 1..=200 {
                        player.emit_volume_changed_event(volume);
                    }
                    player.pause();
                    release.send(()).unwrap();
                }
                PlayerEvent::VolumeChanged { volume } => {
                    received += 1;
                    assert_eq!(volume, received);
                }
                PlayerEvent::Paused { .. } => {
                    assert_eq!(received, 200);
                    break;
                }
                PlayerEvent::EndOfTrack { .. } => panic!("EOF after {received} notifications"),
                PlayerEvent::Unavailable { .. } => panic!("missing local fixture"),
                _ => {}
            }
        }
        // Neither one packet per notification nor an unbounded drain.
        assert!((2..200).contains(&writes.load(Ordering::Relaxed)));
    })
    .await
    .unwrap();
}
