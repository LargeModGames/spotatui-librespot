use std::collections::VecDeque;
use std::process::exit;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::thread;
use std::time::{Duration, Instant};

use rodio::Source;

use cpal::traits::{DeviceTrait, HostTrait};
use thiserror::Error;

use super::{Sink, SinkError, SinkResult};
use crate::config::AudioFormat;
use crate::convert::Converter;
use crate::decoder::AudioPacket;
use crate::{NUM_CHANNELS, SAMPLE_RATE};

#[cfg(all(
    feature = "rodiojack-backend",
    not(any(target_os = "linux", target_os = "dragonfly", target_os = "freebsd"))
))]
compile_error!("Rodio JACK backend is currently only supported on linux.");

#[cfg(feature = "rodio-backend")]
pub fn mk_rodio(device: Option<String>, format: AudioFormat) -> Box<dyn Sink> {
    Box::new(open(cpal::default_host(), device, format))
}

#[cfg(feature = "rodiojack-backend")]
pub fn mk_rodiojack(device: Option<String>, format: AudioFormat) -> Box<dyn Sink> {
    Box::new(open(
        cpal::host_from_id(cpal::HostId::Jack).unwrap(),
        device,
        format,
    ))
}

#[derive(Debug, Error)]
pub enum RodioError {
    #[error("<RodioSink> No Device Available")]
    NoDeviceAvailable,
    #[error("<RodioSink> device \"{0}\" is Not Available")]
    DeviceNotAvailable(String),
    #[error("<RodioSink> Play Error: {0}")]
    PlayError(#[from] rodio::PlayError),
    #[error("<RodioSink> Stream Error: {0}")]
    StreamError(#[from] rodio::StreamError),
    #[error("<RodioSink> Cannot Get Audio Devices: {0}")]
    DevicesError(#[from] cpal::DevicesError),
    #[error("<RodioSink> {0}")]
    Samples(String),
}

impl From<RodioError> for SinkError {
    fn from(e: RodioError) -> SinkError {
        use RodioError::*;
        let es = e.to_string();
        match e {
            StreamError(_) | PlayError(_) | Samples(_) => SinkError::OnWrite(es),
            NoDeviceAvailable | DeviceNotAvailable(_) => SinkError::ConnectionRefused(es),
            DevicesError(_) => SinkError::InvalidParams(es),
        }
    }
}

impl From<cpal::DefaultStreamConfigError> for RodioError {
    fn from(_: cpal::DefaultStreamConfigError) -> RodioError {
        RodioError::NoDeviceAvailable
    }
}

impl From<cpal::SupportedStreamConfigsError> for RodioError {
    fn from(_: cpal::SupportedStreamConfigsError) -> RodioError {
        RodioError::NoDeviceAvailable
    }
}

// Expose one fixed stereo stream to the mixer. Otherwise an empty queue
// initially reports mono, and each packet boundary can reset the resampler.
// The same adapter lets each packet own the converter's Vec without copying it.
struct Stereo<I>(I);

impl<I: Iterator<Item = f32>> Iterator for Stereo<I> {
    type Item = f32;

    #[inline]
    fn next(&mut self) -> Option<f32> {
        self.0.next()
    }
}

impl<I: Iterator<Item = f32>> rodio::Source for Stereo<I> {
    fn current_span_len(&self) -> Option<usize> {
        None
    }

    fn channels(&self) -> u16 {
        NUM_CHANNELS as u16
    }

    fn sample_rate(&self) -> u32 {
        SAMPLE_RATE
    }

    fn total_duration(&self) -> Option<Duration> {
        None
    }
}

// The player already owns volume, position and pause. Feeding Rodio's
// queue directly avoids duplicating those controls and their per-packet locks.
struct PacketQueue {
    input: Arc<rodio::queue::SourcesQueueInput>,
    pending: Arc<AtomicUsize>,
    generation: Arc<AtomicUsize>,
}

impl PacketQueue {
    fn new(mixer: &rodio::mixer::Mixer) -> Self {
        let (input, output) = rodio::queue::queue(true);
        mixer.add(Stereo(output));
        Self {
            input,
            pending: Arc::default(),
            generation: Arc::default(),
        }
    }

    fn len(&self) -> usize {
        self.pending.load(Ordering::Relaxed)
    }

    fn append(&self, source: impl rodio::Source + Send + 'static) {
        let generation = Arc::clone(&self.generation);
        let id = generation.load(Ordering::Relaxed);
        // Poll the active packet on a stereo frame boundary (352 samples at 44.1 kHz).
        let source = source
            .stoppable()
            .periodic_access(Duration::from_millis(4), move |s| {
                if generation.load(Ordering::Relaxed) != id {
                    s.stop();
                }
            });
        self.pending.fetch_add(1, Ordering::Relaxed);
        self.input
            .append(rodio::source::Done::new(source, self.pending.clone()));
    }

    fn discard(&mut self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
        // Done decrements on exhaustion. Unstarted sources never get polled.
        self.pending
            .fetch_sub(self.input.clear(), Ordering::Relaxed);
    }
}

pub struct RodioSink {
    output: PacketQueue,
    _stream: rodio::OutputStream,
    /// The sample count of each packet still in the sink, oldest first.
    queued: VecDeque<usize>,
}

fn list_formats(device: &cpal::Device) {
    match device.default_output_config() {
        Ok(cfg) => {
            debug!("  Default config:");
            debug!("    {cfg:?}");
        }
        Err(e) => {
            // Use loglevel debug, since even the output is only debug
            debug!("Error getting default rodio::Sink config: {e}");
        }
    };

    match device.supported_output_configs() {
        Ok(mut cfgs) => {
            if let Some(first) = cfgs.next() {
                debug!("  Available configs:");
                debug!("    {first:?}");
            } else {
                return;
            }

            for cfg in cfgs {
                debug!("    {cfg:?}");
            }
        }
        Err(e) => {
            debug!("Error getting supported rodio::Sink configs: {e}");
        }
    }
}

fn list_outputs(host: &cpal::Host) -> Result<(), cpal::DevicesError> {
    let mut default_device_name = None;

    if let Some(default_device) = host.default_output_device() {
        default_device_name = default_device.name().ok();
        println!(
            "Default Audio Device:\n  {}",
            default_device_name.as_deref().unwrap_or("[unknown name]")
        );

        list_formats(&default_device);

        println!("Other Available Audio Devices:");
    } else {
        warn!("No default device was found");
    }

    for device in host.output_devices()? {
        match device.name() {
            Ok(name) if Some(&name) == default_device_name.as_ref() => (),
            Ok(name) => {
                println!("  {name}");
                list_formats(&device);
            }
            Err(e) => {
                warn!("Cannot get device name: {e}");
                println!("   [unknown name]");
                list_formats(&device);
            }
        }
    }

    Ok(())
}

fn create_sink(
    host: &cpal::Host,
    device: Option<String>,
    format: AudioFormat,
) -> Result<rodio::OutputStream, RodioError> {
    let cpal_device = match device.as_deref() {
        Some("?") => match list_outputs(host) {
            Ok(()) => exit(0),
            Err(e) => {
                error!("{e}");
                exit(1);
            }
        },
        Some(device_name) => {
            // Ignore devices for which getting name fails, or format doesn't match
            host.output_devices()?
                .find(|d| d.name().ok().is_some_and(|name| name == device_name)) // Ignore devices for which getting name fails
                .ok_or_else(|| RodioError::DeviceNotAvailable(device_name.to_string()))?
        }
        None => host
            .default_output_device()
            .ok_or(RodioError::NoDeviceAvailable)?,
    };

    let name = cpal_device.name().ok();
    info!(
        "Using audio device: {}",
        name.as_deref().unwrap_or("[unknown name]")
    );

    // First try native stereo 44.1 kHz playback, then fall back to the device default sample rate
    // (some devices only support 48 kHz and Rodio will resample linearly), then fall back to
    // whatever the default device config is (like mono).
    let default_config = cpal_device.default_output_config()?;
    let config = cpal_device
        .supported_output_configs()?
        .find(|c| c.channels() == NUM_CHANNELS as cpal::ChannelCount)
        .and_then(|c| {
            c.try_with_sample_rate(cpal::SampleRate(SAMPLE_RATE))
                .or_else(|| c.try_with_sample_rate(default_config.sample_rate()))
        })
        .unwrap_or(default_config);

    let sample_format = match format {
        AudioFormat::F64 => cpal::SampleFormat::F64,
        AudioFormat::F32 => cpal::SampleFormat::F32,
        AudioFormat::S32 => cpal::SampleFormat::I32,
        AudioFormat::S24 | AudioFormat::S24_3 => cpal::SampleFormat::I24,
        AudioFormat::S16 => cpal::SampleFormat::I16,
    };

    let mut stream = match rodio::OutputStreamBuilder::default()
        .with_device(cpal_device.clone())
        .with_config(&config.config())
        .with_sample_format(sample_format)
        .open_stream()
    {
        Ok(exact_stream) => exact_stream,
        Err(e) => {
            warn!("unable to create Rodio output, falling back to default: {e}");
            rodio::OutputStreamBuilder::from_device(cpal_device)?.open_stream_or_fallback()?
        }
    };

    // disable logging on stream drop
    stream.log_on_drop(false);

    Ok(stream)
}

pub fn open(host: cpal::Host, device: Option<String>, format: AudioFormat) -> RodioSink {
    info!(
        "Using Rodio sink with format {format:?} and cpal host: {}",
        host.id().name()
    );

    let stream = create_sink(&host, device, format).unwrap();

    debug!("Rodio sink was created");
    RodioSink {
        output: PacketQueue::new(stream.mixer()),
        _stream: stream,
        queued: VecDeque::new(),
    }
}

impl Sink for RodioSink {
    fn stop(&mut self) -> SinkResult<()> {
        // The player treats stop errors as fatal. A lost device must not
        // strand it waiting for the tail or replay those samples on recovery.
        if self.wait_for_queue(true).is_err() {
            self.discard_pending();
        }
        Ok(())
    }

    fn discard_pending(&mut self) {
        self.output.discard();
        self.queued.clear();
    }

    fn write(&mut self, packet: AudioPacket, converter: &mut Converter) -> SinkResult<()> {
        let samples = packet
            .samples()
            .map_err(|e| RodioError::Samples(e.to_string()))?;
        let samples_f32 = converter.f64_to_f32(samples);
        let sample_count = samples_f32.len();
        self.output.append(Stereo(samples_f32.into_iter()));
        self.queued.push_back(sample_count);

        self.wait_for_queue(false)
    }
}

impl RodioSink {
    fn wait_for_queue(&mut self, drain: bool) -> SinkResult<()> {
        let mut progress = Instant::now();
        loop {
            let pending = self.output.len();
            let played = self.queued.len().saturating_sub(pending);
            if played > 0 {
                self.queued.drain(..played);
                progress = Instant::now();
            }
            if pending == 0 || (!drain && !is_full(&self.queued)) {
                return Ok(());
            }
            if progress.elapsed() >= Duration::from_secs(2) {
                return Err(SinkError::OnWrite("audio queue stopped draining".into()));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// Whether the sink holds more than half a second of audio ahead of its newest packet,
/// counted in samples. Packets are about 256 to 3000 samples long, so a count of packets
/// holds too little audio when they are short, and an output that takes a large buffer at
/// once then runs dry. The newest packet does not count: one that is over the budget alone
/// would wait for its own end, and the sink would be empty before the next one arrives.
fn is_full(queued: &VecDeque<usize>) -> bool {
    const HALF_SECOND: usize = SAMPLE_RATE as usize * NUM_CHANNELS as usize / 2;
    queued.iter().rev().skip(1).sum::<usize>() > HALF_SECOND
}

impl RodioSink {
    #[allow(dead_code)]
    pub const NAME: &'static str = "rodio";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn discarding_an_active_packet_keeps_the_next_generation_intact() {
        let (mixer, mut output) = rodio::mixer::mixer(2, 44100);
        let mut queue = PacketQueue::new(&mixer);
        let packet = |v| rodio::buffer::SamplesBuffer::new(2, 44100, vec![v; 8192]);
        queue.append(packet(0.25));
        queue.append(packet(0.5));
        assert!(output.by_ref().take(2048).any(|s| s == 0.25));
        queue.discard();
        assert_eq!(queue.len(), 1);
        let stereo = [0.75, -0.75].repeat(4096);
        queue.append(rodio::buffer::SamplesBuffer::new(2, 44100, stereo.clone()));
        let next: Vec<_> = output.by_ref().take(11_000).collect();
        assert!(!next.contains(&0.5));
        let first = next.iter().position(|&s| s == 0.75).unwrap();
        // One sample was consumed before requesting the discard.
        assert_eq!((first + 1) % 2, 0);
        assert!(first < 1024);
        assert_eq!(&next[first..first + stereo.len()], stereo);
        assert_eq!(queue.len(), 0);
        queue.discard();
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn continuous_stereo_does_not_depend_on_decoder_packet_boundaries() {
        let samples: Vec<_> = (0..10_000)
            .flat_map(|i| {
                [
                    0.25 + (i % 201) as f32 / 500.0,
                    -0.3 - (i % 59) as f32 / 200.0,
                ]
            })
            .collect();
        for rate in [44100, 48000, 96000] {
            let render = |chunk| {
                let (mixer, mut output) = rodio::mixer::mixer(2, rate);
                let queue = PacketQueue::new(&mixer);
                for packet in samples.chunks(chunk) {
                    queue.append(Stereo(packet.to_vec().into_iter()));
                }
                output.by_ref().take(12_000).collect::<Vec<_>>()
            };
            let whole = render(samples.len());
            assert!(whole.chunks_exact(2).all(|s| s[0] >= 0. && s[1] <= 0.));
            assert!(whole[whole.len() - 2] > 0.0 && whole[whole.len() - 1] < 0.0);
            if rate == 44100 {
                assert_eq!(whole, samples[..whole.len()]);
            }
            for len in [256, 2048, 8192] {
                assert!(render(len) == whole, "rate {rate}, packet size {len}");
            }
        }
    }

    #[test]
    #[ignore = "offline performance benchmark"]
    fn perf_rodio_mixer() {
        let samples = [0.25, -0.5].repeat(SAMPLE_RATE as usize);
        for hz in [44100, 48000] {
            let (mixer, mut output) = rodio::mixer::mixer(2, hz);
            let queue = PacketQueue::new(&mixer);
            let mut times = Vec::new();
            for run in 0..34 {
                let start = Instant::now();
                for packet in samples.chunks(2048) {
                    queue.append(Stereo(packet.to_vec().into_iter()));
                }
                for _ in 0..2 * hz {
                    std::hint::black_box(output.next().unwrap());
                }
                if run >= 3 {
                    times.push(start.elapsed().as_nanos());
                }
            }
            println!("perf stereo_mixer_{hz} batch=1 ns={times:?}");
        }
    }

    #[test]
    fn short_packets_fill_the_sink_by_samples_not_by_count() {
        let mut queued: VecDeque<usize> = std::iter::repeat_n(256, 27).collect();
        assert!(!is_full(&queued));
        queued.extend(std::iter::repeat_n(256, 147));
        assert!(is_full(&queued));
    }

    #[test]
    fn a_packet_over_the_budget_does_not_wait_for_its_own_end() {
        let mut queued = VecDeque::from([65536]);
        assert!(!is_full(&queued));
        queued.push_back(65536);
        assert!(is_full(&queued));
    }
}
