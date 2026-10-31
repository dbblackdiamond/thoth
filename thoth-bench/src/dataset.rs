//! Deterministic gate datasets: Zipfian text over a synthetic vocabulary, and vectors drawn from
//! a Gaussian mixture. Every draw is a function of a `u64` state the caller seeds, so a document
//! is regenerated exactly to check a read.

pub fn splitmix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// Uniform in [0, 1).
fn uniform(x: &mut u64) -> f64 {
    *x = splitmix(*x);
    (*x >> 11) as f64 / (1u64 << 53) as f64
}

/// One standard normal draw (Box-Muller).
fn normal(x: &mut u64) -> f64 {
    let u1 = 1.0 - uniform(x);
    let u2 = uniform(x);
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

pub struct Dataset {
    vocab: Vec<String>,
    /// Cumulative Zipf probabilities of `vocab`, rank 1 first.
    cdf: Vec<f64>,
    dims: usize,
    /// `clusters` centroids of `dims`, row after row.
    centroids: Vec<f32>,
    spread: f64,
}

impl Dataset {
    /// Words of rank r are drawn with probability proportional to `1 / r^zipf_s`. Vectors are a
    /// centroid (standard normal components) plus normal noise of `spread`.
    pub fn new(
        seed: u64,
        vocab_size: usize,
        zipf_s: f64,
        dims: usize,
        clusters: usize,
        spread: f64,
    ) -> Self {
        // Letters only, so the analyzer keeps each word as one token.
        let vocab = (0..vocab_size)
            .map(|mut r| {
                let mut w = String::from("w");
                loop {
                    w.push((b'a' + (r % 26) as u8) as char);
                    r /= 26;
                    if r == 0 {
                        return w;
                    }
                }
            })
            .collect();
        let mut sum = 0.0;
        let mut cdf: Vec<f64> = (1..=vocab_size)
            .map(|r| {
                sum += 1.0 / (r as f64).powf(zipf_s);
                sum
            })
            .collect();
        cdf.iter_mut().for_each(|c| *c /= sum);
        let mut x = seed ^ 0xC3A5_C85C_97CB_3127;
        let centroids = (0..clusters * dims)
            .map(|_| normal(&mut x) as f32)
            .collect();
        Self {
            vocab,
            cdf,
            dims,
            centroids,
            spread,
        }
    }

    pub fn word(&self, x: &mut u64) -> &str {
        let u = uniform(x);
        let r = self
            .cdf
            .partition_point(|&c| c < u)
            .min(self.vocab.len() - 1);
        &self.vocab[r]
    }

    /// Words separated by spaces, about `bytes` long.
    pub fn text(&self, x: &mut u64, bytes: usize) -> String {
        let mut t = String::with_capacity(bytes + 16);
        while t.len() < bytes {
            if !t.is_empty() {
                t.push(' ');
            }
            t.push_str(self.word(x));
        }
        t
    }

    /// A point near a uniformly chosen centroid.
    pub fn vector(&self, x: &mut u64) -> Vec<f32> {
        let clusters = self.centroids.len() / self.dims;
        *x = splitmix(*x);
        let c = (*x % clusters as u64) as usize;
        self.centroids[c * self.dims..(c + 1) * self.dims]
            .iter()
            .map(|&m| m + (self.spread * normal(x)) as f32)
            .collect()
    }
}
