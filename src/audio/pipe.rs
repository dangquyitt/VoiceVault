use std::io;
use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};

use thiserror::Error;

use super::buffer::RingBuffer;

pub const DEFAULT_CAPACITY: usize = 64 << 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum PipeError {
    #[error("audio pipe is closed")]
    Closed,
    #[error("audio pipe read was interrupted")]
    Interrupted,
}

impl From<PipeError> for io::Error {
    fn from(err: PipeError) -> Self {
        match err {
            PipeError::Closed => io::Error::new(io::ErrorKind::BrokenPipe, err),
            PipeError::Interrupted => io::Error::other(err),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipeStats {
    pub len: usize,
    pub capacity: usize,
    pub dropped: u64,
    pub closed: bool,
}

#[derive(Debug)]
struct PipeState {
    ring: RingBuffer<u8>,
    closed: bool,
    interrupted: bool,
    dropped: u64,
}

#[derive(Debug)]
pub struct AudioPipe {
    state: Mutex<PipeState>,
    readable: Condvar,
    capacity: usize,
}

impl AudioPipe {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        let capacity = if capacity == 0 {
            DEFAULT_CAPACITY
        } else {
            capacity
        };
        Self {
            state: Mutex::new(PipeState {
                ring: RingBuffer::new(capacity),
                closed: false,
                interrupted: false,
                dropped: 0,
            }),
            readable: Condvar::new(),
            capacity,
        }
    }

    pub fn write(&self, src: &[u8]) -> Result<usize, PipeError> {
        if src.is_empty() {
            return Ok(0);
        }

        let mut state = self.lock();
        if state.closed {
            return Err(PipeError::Closed);
        }

        let dropped = state.ring.write(src);
        state.dropped += dropped as u64;
        self.readable.notify_all();
        Ok(src.len())
    }

    pub fn read(&self, dst: &mut [u8]) -> Result<usize, PipeError> {
        if dst.is_empty() {
            return Ok(0);
        }

        let want = dst.len().min(self.capacity);
        let mut state = self.lock();

        while state.ring.len() < want {
            if state.closed {
                break;
            }
            if state.interrupted {
                state.interrupted = false;
                return Err(PipeError::Interrupted);
            }
            state = self
                .readable
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
        }

        Ok(state.ring.read(&mut dst[..want]))
    }

    pub fn interrupt(&self) {
        let mut state = self.lock();
        if state.closed {
            return;
        }
        state.interrupted = true;
        self.readable.notify_all();
    }

    pub fn close(&self) {
        let mut state = self.lock();
        if state.closed {
            return;
        }
        state.closed = true;
        self.readable.notify_all();
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.lock().ring.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    #[must_use]
    pub fn dropped(&self) -> u64 {
        self.lock().dropped
    }

    #[must_use]
    pub fn stats(&self) -> PipeStats {
        let state = self.lock();
        PipeStats {
            len: state.ring.len(),
            capacity: self.capacity,
            dropped: state.dropped,
            closed: state.closed,
        }
    }

    fn lock(&self) -> MutexGuard<'_, PipeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Default for AudioPipe {
    fn default() -> Self {
        Self::new(DEFAULT_CAPACITY)
    }
}

impl io::Read for &AudioPipe {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        AudioPipe::read(self, buf).map_err(io::Error::from)
    }
}

impl io::Write for &AudioPipe {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        AudioPipe::write(self, buf).map_err(io::Error::from)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl io::Read for AudioPipe {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        io::Read::read(&mut &*self, buf)
    }
}

impl io::Write for AudioPipe {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        io::Write::write(&mut &*self, buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration;

    const BLOCK_SETTLE: Duration = Duration::from_millis(30);
    const WAKE_TIMEOUT: Duration = Duration::from_secs(2);

    fn read_frame(pipe: &AudioPipe, size: usize) -> Result<Vec<u8>, PipeError> {
        let mut frame = vec![0u8; size];
        let n = pipe.read(&mut frame)?;
        frame.truncate(n);
        Ok(frame)
    }

    #[test]
    fn new_capacity_cases() {
        let cases = [
            ("explicit capacity is honoured", 32, 32),
            ("zero falls back to the default", 0, DEFAULT_CAPACITY),
        ];

        for (name, capacity, want) in cases {
            assert_eq!(AudioPipe::new(capacity).capacity(), want, "{name}");
        }
        assert_eq!(AudioPipe::default().capacity(), DEFAULT_CAPACITY);
    }

    #[test]
    fn zero_length_slices_return_immediately() {
        let pipe = AudioPipe::new(8);
        assert_eq!(pipe.write(&[]), Ok(0));
        assert_eq!(pipe.read(&mut []), Ok(0));

        pipe.close();
        assert_eq!(pipe.write(&[]), Ok(0));
        assert_eq!(pipe.read(&mut []), Ok(0));
    }

    #[test]
    fn overflow_is_counted_in_stats() {
        let pipe = AudioPipe::new(4);
        assert_eq!(pipe.write(&[1, 2, 3]), Ok(3));
        assert_eq!(pipe.write(&[4, 5, 6]), Ok(3));

        assert_eq!(
            pipe.stats(),
            PipeStats {
                len: 4,
                capacity: 4,
                dropped: 2,
                closed: false,
            }
        );
        assert_eq!(read_frame(&pipe, 4), Ok(vec![3, 4, 5, 6]));
    }

    #[test]
    fn read_larger_than_capacity_over_wrapped_buffer() {
        let pipe = AudioPipe::new(4);
        pipe.write(&[1, 2, 3]).unwrap();
        assert_eq!(read_frame(&pipe, 2), Ok(vec![1, 2]));
        pipe.write(&[4, 5, 6]).unwrap();

        assert_eq!(read_frame(&pipe, 10), Ok(vec![3, 4, 5, 6]));
    }

    #[test]
    fn closed_pipe_cases() {
        let pipe = AudioPipe::new(8);
        pipe.write(&[1, 2, 3]).unwrap();
        pipe.close();
        pipe.close();

        assert_eq!(read_frame(&pipe, 4), Ok(vec![1, 2, 3]));
        assert_eq!(read_frame(&pipe, 4), Ok(vec![]));
        assert_eq!(pipe.write(&[9]), Err(PipeError::Closed));
        assert!(pipe.stats().closed);
    }

    #[test]
    fn blocked_reader_wakes() {
        struct Case {
            name: &'static str,
            capacity: usize,
            read_size: usize,
            wake: fn(&AudioPipe),
            want: Result<Vec<u8>, PipeError>,
        }

        let cases = [
            Case {
                name: "a write wakes the reader",
                capacity: 8,
                read_size: 4,
                wake: |pipe| {
                    pipe.write(b"abcd").unwrap();
                },
                want: Ok(b"abcd".to_vec()),
            },
            Case {
                name: "writes that add up to the read wake the reader",
                capacity: 8,
                read_size: 4,
                wake: |pipe| {
                    pipe.write(b"ab").unwrap();
                    pipe.write(b"cd").unwrap();
                },
                want: Ok(b"abcd".to_vec()),
            },
            Case {
                name: "a write larger than capacity wakes the reader",
                capacity: 4,
                read_size: 4,
                wake: |pipe| {
                    pipe.write(b"abcdef").unwrap();
                },
                want: Ok(b"cdef".to_vec()),
            },
            Case {
                name: "a full buffer wakes a read larger than capacity",
                capacity: 4,
                read_size: 8,
                wake: |pipe| {
                    pipe.write(b"abcd").unwrap();
                },
                want: Ok(b"abcd".to_vec()),
            },
            Case {
                name: "close wakes the reader with end of stream",
                capacity: 8,
                read_size: 4,
                wake: AudioPipe::close,
                want: Ok(vec![]),
            },
            Case {
                name: "close wakes a short read with what is buffered",
                capacity: 8,
                read_size: 4,
                wake: |pipe| {
                    pipe.write(b"ab").unwrap();
                    pipe.close();
                },
                want: Ok(b"ab".to_vec()),
            },
            Case {
                name: "interrupt wakes a reader waiting on an empty buffer",
                capacity: 8,
                read_size: 4,
                wake: AudioPipe::interrupt,
                want: Err(PipeError::Interrupted),
            },
            Case {
                name: "interrupt wakes a reader waiting on a partly filled buffer",
                capacity: 8,
                read_size: 4,
                wake: |pipe| {
                    pipe.write(b"pc").unwrap();
                    pipe.interrupt();
                },
                want: Err(PipeError::Interrupted),
            },
        ];

        for case in cases {
            let pipe = AudioPipe::new(case.capacity);
            let got = thread::scope(|scope| {
                let reader = scope.spawn(|| read_frame(&pipe, case.read_size));
                thread::sleep(BLOCK_SETTLE);
                (case.wake)(&pipe);
                reader.join().unwrap()
            });
            assert_eq!(got, case.want, "{}", case.name);
        }
    }

    #[test]
    fn interrupt_signal_cases() {
        struct Case {
            name: &'static str,
            setup: fn(&AudioPipe),
            want: Result<Vec<u8>, PipeError>,
        }

        let cases = [
            Case {
                name: "a pending interrupt releases the next read at once",
                setup: AudioPipe::interrupt,
                want: Err(PipeError::Interrupted),
            },
            Case {
                name: "close outranks a later interrupt",
                setup: |pipe| {
                    pipe.close();
                    pipe.interrupt();
                },
                want: Ok(vec![]),
            },
            Case {
                name: "close outranks an interrupt that is already pending",
                setup: |pipe| {
                    pipe.interrupt();
                    pipe.close();
                },
                want: Ok(vec![]),
            },
            Case {
                name: "buffered data outranks a pending interrupt",
                setup: |pipe| {
                    pipe.write(b"pcm!").unwrap();
                    pipe.interrupt();
                },
                want: Ok(b"pcm!".to_vec()),
            },
        ];

        for case in cases {
            let pipe = AudioPipe::new(8);
            (case.setup)(&pipe);
            assert_eq!(read_frame(&pipe, 4), case.want, "{}", case.name);
        }
    }

    #[test]
    fn interrupt_keeps_buffer_usable() {
        let pipe = AudioPipe::new(8);
        pipe.write(&[1, 2]).unwrap();
        pipe.interrupt();
        pipe.interrupt();

        assert_eq!(read_frame(&pipe, 4), Err(PipeError::Interrupted));
        assert_eq!(pipe.len(), 2);

        pipe.write(&[3, 4]).unwrap();
        assert_eq!(read_frame(&pipe, 4), Ok(vec![1, 2, 3, 4]));
    }

    #[test]
    fn interrupt_releases_one_reader() {
        const READERS: usize = 3;
        let pipe = AudioPipe::new(16);
        let (results, received) = mpsc::channel();

        thread::scope(|scope| {
            for _ in 0..READERS {
                let results = results.clone();
                let pipe = &pipe;
                scope.spawn(move || results.send(read_frame(pipe, 4)).unwrap());
            }

            thread::sleep(BLOCK_SETTLE);
            pipe.interrupt();
            assert_eq!(
                received.recv_timeout(WAKE_TIMEOUT),
                Ok(Err(PipeError::Interrupted))
            );
            assert!(
                received.recv_timeout(BLOCK_SETTLE).is_err(),
                "a second reader returned before close"
            );

            pipe.close();
            for _ in 1..READERS {
                assert_eq!(received.recv_timeout(WAKE_TIMEOUT), Ok(Ok(vec![])));
            }
        });
    }

    #[test]
    fn every_blocked_reader_wakes() {
        const READERS: usize = 8;
        let pipe = AudioPipe::new(64);

        thread::scope(|scope| {
            let readers: Vec<_> = (0..READERS)
                .map(|_| scope.spawn(|| read_frame(&pipe, 1)))
                .collect();

            thread::sleep(BLOCK_SETTLE);
            for _ in 0..READERS {
                pipe.write(b"z").unwrap();
                thread::sleep(Duration::from_millis(2));
            }

            for reader in readers {
                assert_eq!(reader.join().unwrap(), Ok(b"z".to_vec()));
            }
        });
    }

    #[test]
    fn concurrent_writers_account_for_every_byte() {
        struct Case {
            name: &'static str,
            capacity: usize,
            writers: usize,
            writes: usize,
            chunk: usize,
        }

        let cases = [
            Case {
                name: "roomy buffer",
                capacity: 1024,
                writers: 8,
                writes: 200,
                chunk: 16,
            },
            Case {
                name: "buffer smaller than a chunk",
                capacity: 8,
                writers: 4,
                writes: 200,
                chunk: 16,
            },
            Case {
                name: "single byte writes",
                capacity: 64,
                writers: 4,
                writes: 500,
                chunk: 1,
            },
        ];

        for case in cases {
            let pipe = AudioPipe::new(case.capacity);
            let payload = vec![7u8; case.chunk];

            let read_total = thread::scope(|scope| {
                let pipe = &pipe;
                let payload = &payload;

                let reader = scope.spawn(move || {
                    let mut frame = vec![0u8; case.chunk];
                    let mut total = 0usize;
                    loop {
                        match pipe.read(&mut frame) {
                            Ok(0) => return total,
                            Ok(n) => total += n,
                            Err(err) => panic!("{}: unexpected read error: {err}", case.name),
                        }
                    }
                });

                let writers: Vec<_> = (0..case.writers)
                    .map(|_| {
                        scope.spawn(move || {
                            for _ in 0..case.writes {
                                pipe.write(payload).unwrap();
                            }
                        })
                    })
                    .collect();
                for writer in writers {
                    writer.join().unwrap();
                }

                pipe.close();
                reader.join().unwrap()
            });

            let written = case.writers * case.writes * case.chunk;
            assert_eq!(
                written as u64,
                read_total as u64 + pipe.dropped(),
                "{}: every byte is either read or dropped",
                case.name
            );
        }
    }

    #[test]
    fn io_copy_drains_until_end_of_stream() {
        let pipe = AudioPipe::new(16);
        (&pipe).write_all(b"hello pcm").unwrap();
        pipe.close();

        let mut out = Vec::new();
        let copied = io::copy(&mut &pipe, &mut out).unwrap();

        assert_eq!(copied, 9);
        assert_eq!(out, b"hello pcm");
    }

    #[test]
    fn io_errors_map_to_distinct_kinds() {
        let pipe = AudioPipe::new(8);
        pipe.interrupt();
        let interrupted = io::Read::read(&mut &pipe, &mut [0u8; 4]).unwrap_err();
        assert_eq!(interrupted.kind(), io::ErrorKind::Other);

        pipe.close();
        let closed = io::Write::write(&mut &pipe, b"x").unwrap_err();
        assert_eq!(closed.kind(), io::ErrorKind::BrokenPipe);
    }

    #[test]
    fn io_copy_stops_on_interrupt_instead_of_retrying() {
        let pipe = AudioPipe::new(8);
        pipe.interrupt();

        let err = io::copy(&mut &pipe, &mut io::sink()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::Other);
    }
}
