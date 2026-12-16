//! Row hashing and result digests matching Kyber's `digest.ts`.
//!
//! A row hash is FNV-1a 64-bit over each value in order. A value is encoded as its
//! UTF-8 byte length in four little-endian bytes followed by its UTF-8 bytes; NULL
//! is the single four-byte length `0xffffffff`. The digest string is
//! `<count>:<xor>:<first>:<last>` with three 16-character lowercase hexadecimal
//! hashes, and all zeroes for the ends of an empty result.

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;
const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

fn fnv_bytes(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    hash
}

/// Hash one row's values in column order.
pub fn row_hash(values: &[Option<String>]) -> u64 {
    let mut hash = FNV_OFFSET_BASIS;
    for value in values {
        match value {
            None => {
                hash = fnv_bytes(hash, &0xffff_ffff_u32.to_le_bytes());
            }
            Some(text) => {
                let bytes = text.as_bytes();
                let length = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
                hash = fnv_bytes(hash, &length.to_le_bytes());
                hash = fnv_bytes(hash, bytes);
            }
        }
    }
    hash
}

fn hex(value: u64) -> String {
    format!("{value:016x}")
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Digest {
    xor: u64,
}

impl Digest {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn toggle(&mut self, row: &[Option<String>]) {
        self.xor ^= row_hash(row);
    }

    pub fn of(rows: &[Vec<Option<String>>]) -> Self {
        let mut digest = Self::new();
        for row in rows {
            digest.toggle(row);
        }
        digest
    }

    pub fn ends(
        &self,
        count: usize,
        first: Option<&[Option<String>]>,
        last: Option<&[Option<String>]>,
    ) -> String {
        let first = if count == 0 {
            0
        } else {
            first.map(row_hash).unwrap_or(0)
        };
        let last = if count == 0 {
            0
        } else {
            last.map(row_hash).unwrap_or(0)
        };
        format!("{count}:{}:{}:{}", hex(self.xor), hex(first), hex(last))
    }

    pub fn result_digest(rows: &[Vec<Option<String>>]) -> String {
        let digest = Self::of(rows);
        digest.ends(
            rows.len(),
            rows.first().map(Vec::as_slice),
            rows.last().map(Vec::as_slice),
        )
    }
}

/// Canonical digest string for a slice of rows libraries may wrap directly.
pub fn digest_rows(rows: &[Vec<Option<String>>]) -> String {
    let mut digest = Digest::new();
    for row in rows {
        digest.toggle(row);
    }
    digest.ends(
        rows.len(),
        rows.first().map(Vec::as_slice),
        rows.last().map(Vec::as_slice),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(values: &[Option<&str>]) -> Vec<Option<String>> {
        values.iter().map(|v| v.map(str::to_string)).collect()
    }

    #[test]
    fn matches_protocol_vectors() {
        let first = row(&[Some("1"), Some("Write the docs")]);
        let second = row(&[Some("2"), Some("Ship it")]);
        assert_eq!(hex(row_hash(&first)), "2b0949cfb3d91156");
        assert_eq!(hex(row_hash(&second)), "40960c1846108b78");
        assert_eq!(
            digest_rows(std::slice::from_ref(&first)),
            "1:2b0949cfb3d91156:2b0949cfb3d91156:2b0949cfb3d91156"
        );
        assert_eq!(
            digest_rows(&[first.clone(), second.clone()]),
            "2:6b9f45d7f5c99a2e:2b0949cfb3d91156:40960c1846108b78"
        );
        assert_eq!(
            digest_rows(&[]),
            "0:0000000000000000:0000000000000000:0000000000000000"
        );
    }

    #[test]
    fn null_and_unicode_use_utf8_length() {
        let null = row(&[None]);
        let unicode = row(&[Some("é")]);
        assert_ne!(row_hash(&null), row_hash(&unicode));
        assert_eq!(
            unicode[0].as_deref().map(str::len),
            Some(2),
            "UTF-8 bytes are hashed, not UTF-16 units"
        );
        let mut digest = Digest::new();
        digest.toggle(&null);
        digest.toggle(&null);
        assert_eq!(
            digest.ends(0, None, None),
            "0:0000000000000000:0000000000000000:0000000000000000"
        );
    }
}
