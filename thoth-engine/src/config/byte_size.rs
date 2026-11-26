//! Byte sizes in config files: a plain integer, or a number with a binary unit as Kubernetes
//! writes them (`16Gi`, `512Mi`, `1.5Gi`), or with a trailing B (`16GiB`). Decimal units
//! (`16G`, `16GB`) are refused: people write them meaning binary, and read as decimal they would
//! give about 7% less than intended at G.
//!
//! On a `u64`, `u32` or `usize` field: `#[serde(deserialize_with = "byte_size::deserialize")]`.
//! Serializing is unchanged, so a written config still holds integers.
use serde::de::{self, Deserializer, Visitor};
use std::fmt;
use std::marker::PhantomData;

pub fn deserialize<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    D: Deserializer<'de>,
    T: TryFrom<u64>,
{
    deserializer.deserialize_any(ByteSize(PhantomData))
}

struct ByteSize<T>(PhantomData<T>);

impl<'de, T: TryFrom<u64>> Visitor<'de> for ByteSize<T> {
    type Value = T;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a byte size: an integer, or a number with Ki, Mi, Gi or Ti (16Gi, 1.5Gi)")
    }

    fn visit_u64<E: de::Error>(self, v: u64) -> Result<T, E> {
        T::try_from(v).map_err(|_| E::custom(format!("{v} bytes is too large for this field")))
    }

    fn visit_i64<E: de::Error>(self, v: i64) -> Result<T, E> {
        match u64::try_from(v) {
            Ok(v) => self.visit_u64(v),
            Err(_) => Err(E::invalid_value(de::Unexpected::Signed(v), &self)),
        }
    }

    fn visit_str<E: de::Error>(self, v: &str) -> Result<T, E> {
        self.visit_u64(parse(v).map_err(E::custom)?)
    }
}

/// The bytes `text` names: digits with an optional fraction, then an optional binary unit.
pub fn parse(text: &str) -> Result<u64, String> {
    let text = text.trim();
    let split = text
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(text.len());
    let (number, unit) = (&text[..split], text[split..].trim_start());
    let shift = match unit {
        "" | "B" => 0,
        "Ki" | "KiB" => 10,
        "Mi" | "MiB" => 20,
        "Gi" | "GiB" => 30,
        "Ti" | "TiB" => 40,
        "k" | "K" | "kB" | "KB" | "M" | "MB" | "G" | "GB" | "T" | "TB" => {
            let binary = format!("{}i", unit[..1].to_ascii_uppercase());
            return Err(format!(
                "`{text}`: decimal units are refused as ambiguous; write {number}{binary} for binary"
            ));
        }
        _ => {
            return Err(format!(
                "`{text}`: unknown unit `{unit}`; use Ki, Mi, Gi or Ti"
            ))
        }
    };
    let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
    let digits = |s: &str| s.bytes().all(|b| b.is_ascii_digit());
    // At most 12 fraction digits keeps every step below inside u128.
    if whole.is_empty() || !digits(fraction) || fraction.len() > 12 || number.ends_with('.') {
        return Err(format!("`{text}` is not a byte size, e.g. 16Gi or 1.5Gi"));
    }
    let whole: u128 = whole
        .parse::<u64>()
        .map_err(|_| format!("`{text}` is too large"))?
        .into();
    let scale = 10u128.pow(fraction.len() as u32);
    let fraction = (if fraction.is_empty() {
        0
    } else {
        fraction.parse::<u128>().unwrap()
    }) << shift;
    if fraction % scale != 0 {
        return Err(format!("`{text}` is not a whole number of bytes"));
    }
    u64::try_from((whole << shift) + fraction / scale).map_err(|_| format!("`{text}` is too large"))
}

#[cfg(test)]
mod tests {
    use super::parse;

    #[test]
    fn units() {
        assert_eq!(parse("0"), Ok(0));
        assert_eq!(parse("4096"), Ok(4096));
        assert_eq!(parse("512B"), Ok(512));
        assert_eq!(parse("16Ki"), Ok(16 << 10));
        assert_eq!(parse("16KiB"), Ok(16 << 10));
        assert_eq!(parse("512Mi"), Ok(512 << 20));
        assert_eq!(parse("2304MiB"), Ok(2_415_919_104));
        assert_eq!(parse("1Gi"), Ok(1 << 30));
        assert_eq!(parse(" 16 GiB "), Ok(16 << 30));
        assert_eq!(parse("2Ti"), Ok(2 << 40));
    }

    #[test]
    fn fractions_only_when_whole() {
        assert_eq!(parse("1.5Gi"), Ok(1_610_612_736));
        assert_eq!(parse("2.25Gi"), Ok(2_415_919_104));
        assert_eq!(parse("0.5Ki"), Ok(512));
        assert!(parse("0.1Ki").unwrap_err().contains("whole number"));
        assert!(parse("1.5").unwrap_err().contains("whole number"));
        assert_eq!(parse("1.0"), Ok(1));
    }

    #[test]
    fn refusals() {
        let err = parse("16GB").unwrap_err();
        assert!(err.contains("decimal") && err.contains("16Gi"), "{err}");
        assert!(parse("8k").unwrap_err().contains("8Ki"));
        assert!(parse("16Gb").unwrap_err().contains("unknown unit"));
        assert!(parse("16gi").unwrap_err().contains("unknown unit"));
        for bad in [
            "",
            "Gi",
            ".5Gi",
            "1.Gi",
            "1.2.3Gi",
            "-1Gi",
            "1.0000000000001Ki",
        ] {
            assert!(parse(bad).is_err(), "{bad:?} parsed");
        }
        assert!(parse("16777216Ti").unwrap_err().contains("too large"));
        assert!(parse("99999999999999999999")
            .unwrap_err()
            .contains("too large"));
        assert_eq!(parse("16777215Ti"), Ok(16_777_215 << 40));
    }
}
