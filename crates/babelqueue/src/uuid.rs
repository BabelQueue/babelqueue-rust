//! UUID v4 formatting on top of `getrandom` (ADR-0041 D2). The core does not depend on the `uuid`
//! crate.

use crate::error::EncodeError;

const HEX: &[u8; 16] = b"0123456789abcdef";

/// A random RFC 4122 version-4 UUID in its lowercase, hyphenated form.
pub(crate) fn uuid_v4() -> Result<String, EncodeError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| EncodeError::Entropy(e.to_string()))?;
    Ok(format_v4(bytes))
}

fn format_v4(mut bytes: [u8; 16]) -> String {
    bytes[6] = (bytes[6] & 0x0f) | 0x40; // version 4
    bytes[8] = (bytes[8] & 0x3f) | 0x80; // variant 10
    let mut out = String::with_capacity(36);
    for (i, byte) in bytes.iter().enumerate() {
        if matches!(i, 4 | 6 | 8 | 10) {
            out.push('-');
        }
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_a_fixed_input_as_a_v4_uuid() {
        let uuid = format_v4([0xff; 16]);
        assert_eq!(uuid, "ffffffff-ffff-4fff-bfff-ffffffffffff");
        let uuid = format_v4([0x00; 16]);
        assert_eq!(uuid, "00000000-0000-4000-8000-000000000000");
    }

    #[test]
    fn minted_uuids_are_well_formed_and_distinct() {
        let a = uuid_v4().expect("entropy");
        let b = uuid_v4().expect("entropy");
        assert_ne!(a, b);
        for u in [&a, &b] {
            assert_eq!(u.len(), 36);
            let bytes = u.as_bytes();
            for (i, c) in bytes.iter().enumerate() {
                if matches!(i, 8 | 13 | 18 | 23) {
                    assert_eq!(*c, b'-');
                } else {
                    assert!(c.is_ascii_hexdigit() && !c.is_ascii_uppercase());
                }
            }
            assert_eq!(bytes[14], b'4');
            assert!(matches!(bytes[19], b'8' | b'9' | b'a' | b'b'));
        }
    }
}
