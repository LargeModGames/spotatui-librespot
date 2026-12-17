//! Stereo PCM from a single decoder thread to a mixer on another thread.
//!
//! The mixer returns exhausted packets through a second SPSC ring. Allocating,
//! converting, reusing and dropping the vectors all happen on the writer.

use super::{SinkError, SinkResult};
use crate::convert::Converter;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

/// The submitting half of a 44.1 kHz interleaved stereo stream. Shared by the
/// two Rodio backends, which use different versions of the Source trait.
pub struct PcmQueue {
    ready: rtrb::Producer<(usize, Vec<f32>)>,
    retired: rtrb::Consumer<Vec<f32>>,
    generation: Arc<AtomicUsize>,
    sent: usize,
    samples: usize,
    spare: Vec<f32>,
}

struct Packets {
    ready: rtrb::Consumer<(usize, Vec<f32>)>,
    retired: rtrb::Producer<Vec<f32>>,
    generation: Arc<AtomicUsize>,
    active: usize,
    samples: Vec<f32>,
    pos: usize,
    end: usize,
}

impl PcmQueue {
    /// The iterator never ends. Like Rodio's keep-alive queue it emits stereo
    /// silence on starvation. Capacity includes the packet currently playing.
    pub fn pair(capacity: usize) -> (Self, impl Iterator<Item = f32> + Send) {
        let (send, ready) = rtrb::RingBuffer::new(capacity);
        let (retired, receive) = rtrb::RingBuffer::new(capacity);
        let generation = Arc::new(AtomicUsize::new(0));
        (
            Self {
                ready: send,
                retired: receive,
                generation: generation.clone(),
                sent: 0,
                samples: 0,
                spare: Vec::new(),
            },
            Packets {
                ready,
                retired,
                generation,
                active: 0,
                samples: Vec::new(),
                pos: 0,
                end: 0,
            },
        )
    }

    /// Count a packet until its last sample has been read.
    pub fn pending_packets(&self) -> usize {
        self.sent - self.retired.slots()
    }

    fn reclaim(&mut self) {
        while let Ok(samples) = self.retired.pop() {
            self.samples -= samples.len();
            self.sent -= 1;
            self.spare = samples;
        }
    }

    pub(super) fn pending_samples(&mut self) -> usize {
        self.reclaim();
        self.samples
    }

    /// The producer must leave space for one more packet before writing.
    pub fn append(&mut self, data: &[f64], converter: &mut Converter) -> SinkResult<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.reclaim();
        if self.sent == self.ready.buffer().capacity() {
            return Err(SinkError::OnWrite("audio queue full".into()));
        }
        let mut samples = std::mem::take(&mut self.spare);
        converter.f64_to_f32_into(data, &mut samples);
        let id = self.generation.load(Ordering::Relaxed);
        self.ready
            .push((id, samples))
            .expect("reserved packet slot");
        self.sent += 1;
        self.samples += data.len();
        Ok(())
    }

    /// Skip obsolete packets, including the rest of the active one. They still
    /// count against capacity until the mixer returns them to the writer.
    pub fn discard(&mut self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
    }
}

impl Packets {
    fn refill(&mut self) {
        // Check for cancellation every 176 stereo frames (just under 4 ms).
        const BLOCK: usize = 352;
        let id = self.generation.load(Ordering::Relaxed);
        if self.pos < self.samples.len() && id == self.active {
            self.end = (self.pos + BLOCK).min(self.samples.len());
            return;
        }
        // Every submitted packet occupies exactly one ring slot or the active
        // position. The writer reserves capacity in both rings on submission.
        if !self.samples.is_empty() {
            self.retired
                .push(std::mem::take(&mut self.samples))
                .unwrap();
        }
        self.pos = 0;
        while let Ok((active, samples)) = self.ready.pop() {
            // Read after pop so we never reject a newly submitted generation.
            if active == self.generation.load(Ordering::Relaxed) {
                self.active = active;
                self.end = samples.len().min(BLOCK);
                self.samples = samples;
                return;
            }
            self.retired.push(samples).unwrap();
        }
        // Match Rodio's keep-alive silence until the next packet arrives.
        self.end = 512;
    }
}

impl Iterator for Packets {
    type Item = f32;

    #[inline]
    fn next(&mut self) -> Option<f32> {
        if self.pos == self.end {
            self.refill();
        }
        let pos = self.pos;
        self.pos += 1;
        Some(self.samples.get(pos).copied().unwrap_or(0.0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capacity_includes_the_active_packet_and_the_writer_reuses_slots() {
        let (mut queue, mut read) = PcmQueue::pair(2);
        let mut converter = Converter::new(None);
        queue.append(&[], &mut converter).unwrap();
        assert_eq!(queue.pending_packets(), 0);
        queue.append(&[0.1, -0.5], &mut converter).unwrap();
        queue
            .append(&[0.3, -0.1, 0.4, -0.9], &mut converter)
            .unwrap();
        assert_eq!(read.next(), Some(0.1));
        assert_eq!(queue.pending_samples(), 6);
        assert!(queue.append(&[0.7, -0.7], &mut converter).is_err());
        assert_eq!(read.next(), Some(-0.5));
        assert_eq!(read.next(), Some(0.3));
        assert_eq!(queue.pending_packets(), 1);
        assert_eq!(queue.pending_samples(), 4);
        queue.append(&[0.7, -0.7], &mut converter).unwrap();
        assert_eq!(
            read.take(6).collect::<Vec<_>>(),
            [-0.1, 0.4, -0.9, 0.7, -0.7, 0.0]
        );
        assert_eq!(queue.pending_packets(), 0);
        assert_eq!(queue.pending_samples(), 0);
    }

    #[test]
    fn skipped_packets_return_to_the_writer_even_when_every_slot_was_full() {
        let (mut queue, mut read) = PcmQueue::pair(4);
        let mut converter = Converter::new(None);
        for _ in 0..100 {
            for _ in 0..4 {
                queue.append(&[0.8, 0.2], &mut converter).unwrap();
            }
            queue.discard();
            assert!(read.by_ref().take(512).all(|s| s == 0.0));
            assert_eq!(queue.pending_packets(), 0);
            assert_eq!(queue.pending_samples(), 0);
        }
        queue
            .append(&[f64::MIN_POSITIVE, -0.0, 0.3, -1.5], &mut converter)
            .unwrap();
        let data = read.take(4).map(f32::to_bits).collect::<Vec<_>>();
        assert_eq!(data, [0f32, -0.0, 0.3, -1.5].map(f32::to_bits));
    }

    #[test]
    fn packet_order_and_stereo_alignment_survive_concurrent_starvation() {
        let (mut queue, mut read) = PcmQueue::pair(8);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        let writer = std::thread::spawn(move || {
            let mut converter = Converter::new(None);
            for i in 1..=5000 {
                while queue.pending_packets() == 8 {
                    assert!(std::time::Instant::now() < deadline, "consumer stalled");
                    std::thread::yield_now();
                }
                queue
                    .append(&[i as f64, -(i as f64)], &mut converter)
                    .unwrap();
            }
        });
        for i in 1..=5000 {
            loop {
                let left = read.next().unwrap();
                let right = read.next().unwrap();
                if left == 0.0 {
                    assert_eq!(right, 0.0);
                    assert!(std::time::Instant::now() < deadline, "producer stalled");
                    std::thread::yield_now();
                } else {
                    assert_eq!([left, right], [i as f32, -(i as f32)]);
                    break;
                }
            }
        }
        writer.join().unwrap();
    }
}
