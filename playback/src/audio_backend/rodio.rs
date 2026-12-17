use std::process::exit;
use std::thread;
use std::time::{Duration, Instant};

use cpal::traits::{DeviceTrait, HostTrait};
use thiserror::Error;

use super::{PcmQueue, Sink, SinkError, SinkResult};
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

// Even 16-frame packets fit the buffered duration and the newest packet.
const PACKET_SLOTS: usize = 1536;

fn packet_queue(mixer: &rodio::mixer::Mixer) -> PcmQueue {
    let (writer, samples) = PcmQueue::pair(PACKET_SLOTS);
    mixer.add(Stereo(samples));
    writer
}

pub struct RodioSink {
    output: PcmQueue,
    _stream: rodio::OutputStream,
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

// CPAL probes Android's default device by querying AudioTrack across
// many format combinations. Try our preferred stereo stream first on
// the system route. Named devices still use their advertised formats.
#[cfg(any(test, target_os = "android"))]
fn android_preferred_config(device: Option<&str>) -> Option<cpal::StreamConfig> {
    device.is_none().then_some(cpal::StreamConfig {
        sample_rate: cpal::SampleRate(SAMPLE_RATE),
        channels: NUM_CHANNELS as cpal::ChannelCount,
        buffer_size: cpal::BufferSize::Default,
    })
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

    let sample_format = match format {
        AudioFormat::F64 => cpal::SampleFormat::F64,
        AudioFormat::F32 => cpal::SampleFormat::F32,
        AudioFormat::S32 => cpal::SampleFormat::I32,
        AudioFormat::S24 | AudioFormat::S24_3 => cpal::SampleFormat::I24,
        AudioFormat::S16 => cpal::SampleFormat::I16,
    };

    let open = |config: &cpal::StreamConfig| {
        rodio::OutputStreamBuilder::default()
            .with_device(cpal_device.clone())
            .with_config(config)
            .with_sample_format(sample_format)
            .open_stream()
    };
    #[cfg(target_os = "android")]
    if let Some(preferred) = android_preferred_config(device.as_deref()) {
        if let Ok(mut stream) = open(&preferred) {
            stream.log_on_drop(false);
            return Ok(stream);
        }
    }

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

    let mut stream = match open(&config.config()) {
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
        output: packet_queue(stream.mixer()),
        _stream: stream,
    }
}

impl Sink for RodioSink {
    fn stop(&mut self) -> SinkResult<()> {
        // The player treats stop errors as fatal. A lost device must not
        // strand it waiting for the tail or replay those samples on recovery.
        if self.wait_for_queue(0).is_err() {
            self.discard_pending();
        }
        Ok(())
    }

    fn write_delay(&mut self) -> Duration {
        self.output.write_delay()
    }

    fn discard_pending(&mut self) {
        self.output.discard();
    }

    fn write(&mut self, packet: AudioPacket, converter: &mut Converter) -> SinkResult<()> {
        let samples = packet
            .samples()
            .map_err(|e| RodioError::Samples(e.to_string()))?;
        self.output.append(samples, converter)?;
        // Do not wait on the newest packet itself, even if it is longer
        // than the whole budget. It could finish before the next write.
        self.wait_for_queue(PcmQueue::BUFFER_TARGET + samples.len())
    }
}

impl RodioSink {
    fn wait_for_queue(&mut self, max_samples: usize) -> SinkResult<()> {
        let mut progress = Instant::now();
        let mut best = usize::MAX;
        loop {
            let pending = self.output.pending_samples();
            if pending <= max_samples && self.output.pending_packets() < PACKET_SLOTS {
                return Ok(());
            }
            if pending < best {
                best = pending;
                progress = Instant::now();
            }
            if progress.elapsed() >= Duration::from_secs(2) {
                return Err(SinkError::OnWrite("audio queue stopped draining".into()));
            }
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl RodioSink {
    #[allow(dead_code)]
    pub const NAME: &'static str = "rodio";
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_default_android_route_tries_native_stereo_before_discovery() {
        let config = android_preferred_config(None).unwrap();
        assert_eq!(config.sample_rate.0, 44_100);
        assert_eq!(config.channels, 2);
        assert!(matches!(config.buffer_size, cpal::BufferSize::Default));
        assert!(android_preferred_config(Some("usb")).is_none());
    }

    #[test]
    fn discarding_an_active_packet_keeps_the_next_generation_intact() {
        let (mixer, mut output) = rodio::mixer::mixer(2, 44100);
        let mut queue = packet_queue(&mixer);
        let mut converter = Converter::new(None);
        let packet = |v| vec![v; 8192];
        queue.append(&packet(0.25), &mut converter).unwrap();
        queue.append(&packet(0.5), &mut converter).unwrap();
        assert!(output.by_ref().take(2048).any(|s| s == 0.25));
        queue.discard();
        // The active and waiting packets retire on the next mixer read.
        assert_eq!(queue.pending_packets(), 2);
        let stereo = [0.75, -0.75].repeat(4096);
        queue.append(&stereo, &mut converter).unwrap();
        let next: Vec<_> = output.by_ref().take(11_000).collect();
        assert!(!next.contains(&0.5));
        let first = next.iter().position(|&s| s == 0.75).unwrap();
        // One sample was consumed before requesting the discard.
        assert_eq!((first + 1) % 2, 0);
        assert!(first < 1024);
        assert_eq!(
            &next[first..first + stereo.len()],
            converter.f64_to_f32(&stereo)
        );
        assert_eq!(queue.pending_packets(), 0);
        queue.discard();
        assert_eq!(queue.pending_packets(), 0);
    }

    #[test]
    fn continuous_stereo_does_not_depend_on_decoder_packet_boundaries() {
        let samples: Vec<_> = (0..10_000)
            .flat_map(|i| {
                [
                    0.25 + (i % 201) as f64 / 500.0,
                    -0.3 - (i % 59) as f64 / 200.0,
                ]
            })
            .collect();
        for rate in [44100, 48000, 96000] {
            let render = |chunk| {
                let (mixer, mut output) = rodio::mixer::mixer(2, rate);
                let mut queue = packet_queue(&mixer);
                let mut converter = Converter::new(None);
                for packet in samples.chunks(chunk) {
                    queue.append(packet, &mut converter).unwrap();
                }
                output.by_ref().take(12_000).collect::<Vec<_>>()
            };
            let whole = render(samples.len());
            assert!(
                whole
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .all(|s| s[0] >= 0. && s[1] <= 0.)
            );
            assert!(whole[whole.len() - 2] > 0.0 && whole[whole.len() - 1] < 0.0);
            if rate == 44100 {
                assert!(whole.iter().zip(&samples).all(|(&x, &y)| x == y as f32));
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
            let mut queue = packet_queue(&mixer);
            let mut converter = Converter::new(None);
            let mut times = Vec::new();
            for run in 0..34 {
                let start = Instant::now();
                for packet in samples.chunks(2048) {
                    queue.append(packet, &mut converter).unwrap();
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
        let (mut queue, _reader) = PcmQueue::pair(PACKET_SLOTS);
        let mut converter = Converter::new(None);
        let first_full = PcmQueue::BUFFER_TARGET / 256 + 2;
        for i in 1..=first_full {
            queue.append(&[0.0; 256], &mut converter).unwrap();
            assert_eq!(
                queue.pending_samples() > PcmQueue::BUFFER_TARGET + 256,
                i == first_full
            );
        }
    }

    #[test]
    fn a_packet_over_the_budget_does_not_wait_for_its_own_end() {
        let (mut queue, _reader) = PcmQueue::pair(PACKET_SLOTS);
        let mut converter = Converter::new(None);
        let packet = vec![0.0; 65536];
        queue.append(&packet, &mut converter).unwrap();
        assert!(queue.pending_samples() <= PcmQueue::BUFFER_TARGET + packet.len());
        queue.append(&packet, &mut converter).unwrap();
        assert!(queue.pending_samples() > PcmQueue::BUFFER_TARGET + packet.len());
    }
}
