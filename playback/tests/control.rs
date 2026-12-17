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
    discards: Arc<AtomicUsize>,
    resume: mpsc::Receiver<()>,
}

impl Sink for Silent {
    fn discard_pending(&mut self) {
        self.discards.fetch_add(1, Ordering::SeqCst);
    }

    fn write(&mut self, _: AudioPacket, _: &mut Converter) -> SinkResult<()> {
        if self.writes.fetch_add(1, Ordering::Relaxed) == 0 {
            self.resume.recv_timeout(TIMEOUT).unwrap();
        }
        Ok(())
    }
}

fn fixture(sink: Silent) -> (Arc<Player>, SpotifyUri) {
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
    let track = SpotifyUri::Local {
        artist: "Probe".into(),
        album_title: "Suite".into(),
        track_title: "TrackA".into(),
        duration: Duration::from_secs(1),
    };
    (player, track)
}

#[tokio::test]
async fn control_bursts_leave_room_for_audio_and_pause_before_eof() {
    let (release, resume) = mpsc::channel();
    let writes = Arc::new(AtomicUsize::new(0));
    let sink = Silent {
        writes: writes.clone(),
        discards: Arc::default(),
        resume,
    };
    let (player, track) = fixture(sink);
    let mut events = player.get_player_event_channel();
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

#[tokio::test]
async fn only_live_discontinuities_discard_queued_samples() {
    let (release, resume) = mpsc::channel();
    let discards = Arc::new(AtomicUsize::new(0));
    let (player, track) = fixture(Silent {
        writes: Arc::default(),
        discards: discards.clone(),
        resume,
    });
    let mut events = player.get_player_event_channel();
    player.load(track.clone(), true, 0);
    tokio::time::timeout(TIMEOUT, async {
        let mut started = false;
        let mut repeated = false;
        let mut seeks = 0;
        loop {
            match events.recv().await.expect("player exited") {
                PlayerEvent::Playing { .. } if !started => {
                    started = true;
                    assert_eq!(discards.load(Ordering::SeqCst), 0);
                    player.seek(400);
                    player.load(track.clone(), true, 100);
                    player.pause();
                    player.seek(0);
                    player.play();
                    release.send(()).unwrap();
                }
                PlayerEvent::Seeked { .. } => seeks += 1,
                PlayerEvent::EndOfTrack { .. } => {
                    // Both seeks succeeded, but the paused one has no output.
                    // The live restart also invalidates the queue.
                    assert_eq!(seeks, 2);
                    assert_eq!(discards.load(Ordering::SeqCst), 2);
                    if repeated {
                        break;
                    }
                    repeated = true;
                    player.load(track.clone(), true, 0);
                }
                PlayerEvent::Unavailable { .. } => panic!("missing local fixture"),
                _ => {}
            }
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn switching_tracks_discards_the_old_tail_before_waiting_for_the_next_file() {
    let (release, resume) = mpsc::channel();
    let discards = Arc::new(AtomicUsize::new(0));
    let (player, mut track) = fixture(Silent {
        writes: Arc::default(),
        discards: discards.clone(),
        resume,
    });
    let mut events = player.get_player_event_channel();
    player.load(track.clone(), true, 0);
    if let SpotifyUri::Local { track_title, .. } = &mut track {
        *track_title = "Missing from the fixture".into();
    }
    tokio::time::timeout(TIMEOUT, async {
        loop {
            match events.recv().await.expect("player exited") {
                PlayerEvent::Playing { .. } => {
                    player.load(track.clone(), true, 0);
                    release.send(()).unwrap();
                }
                PlayerEvent::Loading { track_id, .. } if track_id == track => {
                    assert_eq!(discards.load(Ordering::SeqCst), 1);
                    break;
                }
                PlayerEvent::EndOfTrack { .. } => panic!("late switch"),
                _ => {}
            }
        }
    })
    .await
    .unwrap();
}
