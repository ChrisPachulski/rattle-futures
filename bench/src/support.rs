use std::time::Duration;

pub struct Checksum {
    state: u64,
}

impl Checksum {
    pub fn new() -> Checksum {
        Checksum {
            state: 0xcbf2_9ce4_8422_2325,
        }
    }

    pub fn add(&mut self, value: u64) {
        self.state = (self.state.rotate_left(23) ^ value).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    }
}

/// Text and bytes.
impl Checksum {
    pub fn add_bytes(&mut self, bytes: &[u8]) {
        self.add(bytes.len() as u64);
        for byte in bytes {
            self.state = (self.state ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3);
        }
    }
}

pub fn report(name: &str, iterations: usize, spent: Duration, checksum: Checksum) {
    println!(
        "{} {} {} {:016x}",
        name,
        iterations,
        spent.as_nanos(),
        checksum.state
    );
}
