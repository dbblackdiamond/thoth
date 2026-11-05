//! Deterministic gate datasets: Zipfian text over a synthetic vocabulary, and vectors on a
//! low-dimensional subspace plus a little noise. Every draw is a function of a `u64` state the
//! caller seeds, so a document is regenerated exactly to check a read.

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

/// `n` standard normal draws, both of each Box-Muller pair: the soak's recall pass regenerates
/// every vector, and this is most of its cost.
fn normals(x: &mut u64, n: usize) -> Vec<f32> {
    let mut v = Vec::with_capacity(n + 1);
    while v.len() < n {
        let r = (-2.0 * (1.0 - uniform(x)).ln()).sqrt();
        let (s, c) = (std::f64::consts::TAU * uniform(x)).sin_cos();
        v.extend([(r * c) as f32, (r * s) as f32]);
    }
    v.truncate(n);
    v
}

pub struct Dataset {
    vocab: Vec<String>,
    /// Cumulative Zipf probabilities of `vocab`, rank 1 first.
    cdf: Vec<f64>,
    latent_dims: usize,
    /// The map from the latent space: `dims` rows of `latent_dims`.
    basis: Vec<f32>,
}

/// Noise per output dimension, against a unit variance from the latent part.
const NOISE: f32 = 0.1;

impl Dataset {
    /// Words of rank r are drawn with probability proportional to `1 / r^zipf_s`. Vectors are a
    /// standard normal point of `latent_dims` mapped into `dims` by a fixed random linear map
    /// (unit variance per output dimension), plus normal noise of [`NOISE`].
    pub fn new(seed: u64, vocab_size: usize, zipf_s: f64, dims: usize, latent_dims: usize) -> Self {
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
        let scale = 1.0 / (latent_dims as f64).sqrt();
        let basis = normals(&mut x, dims * latent_dims)
            .into_iter()
            .map(|b| b * scale as f32)
            .collect();
        Self {
            vocab,
            cdf,
            latent_dims,
            basis,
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

    pub fn vector(&self, x: &mut u64) -> Vec<f32> {
        let g = normals(x, self.latent_dims + self.basis.len() / self.latent_dims);
        let (z, noise) = g.split_at(self.latent_dims);
        self.basis
            .chunks_exact(self.latent_dims)
            .zip(noise)
            .map(|(row, e)| row.iter().zip(z).map(|(a, b)| a * b).sum::<f32>() + NOISE * e)
            .collect()
    }
}
