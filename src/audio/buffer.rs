#[derive(Debug)]
pub struct RingBuffer<T> {
    data: Box<[T]>,
    read_pos: usize,
    write_pos: usize,
    len: usize,
}

impl<T: Copy + Default> RingBuffer<T> {
    #[must_use]
    pub fn new(capacity: usize) -> Self {
        assert!(capacity > 0, "ring buffer capacity must be positive");
        Self {
            data: vec![T::default(); capacity].into_boxed_slice(),
            read_pos: 0,
            write_pos: 0,
            len: 0,
        }
    }

    #[must_use]
    pub fn capacity(&self) -> usize {
        self.data.len()
    }

    #[must_use]
    pub fn len(&self) -> usize {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    #[must_use]
    pub fn is_full(&self) -> bool {
        self.len == self.capacity()
    }

    pub fn write(&mut self, src: &[T]) -> usize {
        let capacity = self.capacity();

        if src.len() >= capacity {
            let dropped = self.len + src.len() - capacity;
            self.data.copy_from_slice(&src[src.len() - capacity..]);
            self.read_pos = 0;
            self.write_pos = 0;
            self.len = capacity;
            return dropped;
        }

        let dropped = (self.len + src.len()).saturating_sub(capacity);
        self.read_pos = (self.read_pos + dropped) % capacity;
        self.len -= dropped;

        let until_end = src.len().min(capacity - self.write_pos);
        let (head, wrapped) = src.split_at(until_end);
        self.data[self.write_pos..self.write_pos + head.len()].copy_from_slice(head);
        self.data[..wrapped.len()].copy_from_slice(wrapped);

        self.write_pos = (self.write_pos + src.len()) % capacity;
        self.len += src.len();
        dropped
    }

    pub fn read(&mut self, dst: &mut [T]) -> usize {
        let capacity = self.capacity();
        let n = dst.len().min(self.len);

        let until_end = n.min(capacity - self.read_pos);
        dst[..until_end].copy_from_slice(&self.data[self.read_pos..self.read_pos + until_end]);
        dst[until_end..n].copy_from_slice(&self.data[..n - until_end]);

        self.read_pos = (self.read_pos + n) % capacity;
        self.len -= n;
        n
    }

    pub fn clear(&mut self) {
        self.read_pos = 0;
        self.write_pos = 0;
        self.len = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(ring: &mut RingBuffer<u8>) -> Vec<u8> {
        let mut out = vec![0; ring.len()];
        let n = ring.read(&mut out);
        out.truncate(n);
        out
    }

    #[test]
    fn write_then_read_cases() {
        struct Case {
            name: &'static str,
            capacity: usize,
            writes: &'static [&'static [u8]],
            want: &'static [u8],
            want_dropped: usize,
        }

        let cases = [
            Case {
                name: "fits without wrapping",
                capacity: 4,
                writes: &[&[1, 2, 3]],
                want: &[1, 2, 3],
                want_dropped: 0,
            },
            Case {
                name: "exactly fills capacity",
                capacity: 4,
                writes: &[&[1, 2], &[3, 4]],
                want: &[1, 2, 3, 4],
                want_dropped: 0,
            },
            Case {
                name: "overflow drops oldest",
                capacity: 4,
                writes: &[&[1, 2, 3], &[4, 5]],
                want: &[2, 3, 4, 5],
                want_dropped: 1,
            },
            Case {
                name: "repeated overflow accumulates drops",
                capacity: 4,
                writes: &[&[1, 2, 3, 4], &[5, 6], &[7, 8, 9]],
                want: &[6, 7, 8, 9],
                want_dropped: 5,
            },
            Case {
                name: "write equal to capacity replaces all",
                capacity: 4,
                writes: &[&[1, 2], &[3, 4, 5, 6]],
                want: &[3, 4, 5, 6],
                want_dropped: 2,
            },
            Case {
                name: "write larger than capacity keeps newest tail",
                capacity: 3,
                writes: &[&[1], &[2, 3, 4, 5, 6]],
                want: &[4, 5, 6],
                want_dropped: 3,
            },
            Case {
                name: "empty write is a no-op",
                capacity: 2,
                writes: &[&[]],
                want: &[],
                want_dropped: 0,
            },
        ];

        for case in cases {
            let mut ring = RingBuffer::new(case.capacity);
            let dropped: usize = case.writes.iter().map(|w| ring.write(w)).sum();
            assert_eq!(dropped, case.want_dropped, "{}: dropped", case.name);
            assert_eq!(drain(&mut ring), case.want, "{}: content", case.name);
            assert!(ring.is_empty(), "{}: empty after drain", case.name);
        }
    }

    #[test]
    fn data_survives_wrap_around() {
        let mut ring = RingBuffer::new(4);
        ring.write(&[1, 2, 3]);
        let mut first = [0u8; 2];
        assert_eq!(ring.read(&mut first), 2);
        assert_eq!(first, [1, 2]);

        assert_eq!(ring.write(&[4, 5, 6]), 0);
        assert!(ring.is_full());
        assert_eq!(drain(&mut ring), [3, 4, 5, 6]);
    }

    #[test]
    fn interleaved_writes_and_reads_stay_in_order() {
        let mut ring = RingBuffer::new(5);
        let mut out = Vec::new();
        let mut frame = [0u8; 2];

        for chunk in [&[1, 2, 3][..], &[4, 5], &[6], &[7, 8, 9]] {
            ring.write(chunk);
            let n = ring.read(&mut frame);
            out.extend_from_slice(&frame[..n]);
        }
        out.extend(drain(&mut ring));

        assert_eq!(out, [1, 2, 3, 4, 5, 6, 7, 8, 9]);
    }

    #[test]
    fn read_returns_only_what_is_buffered() {
        let mut ring = RingBuffer::new(8);
        ring.write(&[7, 8]);
        let mut dst = [0u8; 5];
        assert_eq!(ring.read(&mut dst), 2);
        assert_eq!(&dst[..2], &[7, 8]);
        assert_eq!(ring.read(&mut dst), 0);
    }

    #[test]
    fn clear_empties_buffer() {
        let mut ring = RingBuffer::new(4);
        ring.write(&[1.0f32, 2.0, 3.0]);
        ring.clear();
        assert!(ring.is_empty());
        ring.write(&[9.0]);
        let mut dst = [0.0f32; 1];
        assert_eq!(ring.read(&mut dst), 1);
        assert!((dst[0] - 9.0).abs() < f32::EPSILON);
    }

    #[test]
    #[should_panic(expected = "capacity must be positive")]
    fn zero_capacity_panics() {
        let _ = RingBuffer::<u8>::new(0);
    }
}
