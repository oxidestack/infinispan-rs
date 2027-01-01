//! Upstream `MurmurHash3StringCompatTest`: hashing a string directly and hashing its UTF-8 bytes agree.

use infinispan::ch::murmur_hash3::{hash_bytes, hash_str};

#[test]
fn compare_hashes() {
    let mut state = 9005u64;
    let mut next = move |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    for _ in 0..100_000 {
        let len = next(5).abs_diff(next(5)) + 1;
        let mut s = String::new();
        while (s.chars().count() as u64) < len {
            // surrogates are not characters and are drawn again
            s.extend(char::from_u32(next(0x11_0000) as u32));
        }
        assert_eq!(hash_str(&s), hash_bytes(s.as_bytes()), "{s:?}");
    }
}
