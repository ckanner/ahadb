#![cfg(test)]

use super::*;

const FORMAT: &[u8; 8] = b"AHASNP01";

#[test]
fn strict_length_endianness_and_authority() {
    let mut w = Writer::new(FORMAT);
    w.reserve(usize::MAX);
    assert_eq!(w.finish(), Err(Error::Capacity));
    let mut w = Writer::new(FORMAT);
    w.reserve(40);
    w.put(&7u16.to_be_bytes());
    w.put(&300u32.to_be_bytes());
    w.put(&u64::MAX.to_be_bytes());
    w.put(&900u128.to_be_bytes());
    w.blob(&[]);
    w.blob(&[0, 254, 255]);
    let bytes = w.finish().unwrap();
    let hash = digest(&bytes);
    let mut r = Reader::open(&bytes, hash, FORMAT).unwrap();
    assert_eq!(r.remaining(), &bytes[8..]);
    assert!(Reader(&[1, 2]).split_suffix(3).is_err());
    let (first, last) = Reader(&[1, 2, 3]).split_suffix(1).unwrap();
    assert_eq!(first.remaining(), &[1, 2]);
    assert_eq!(last, &[3]);
    assert_eq!(r.u16(), Ok(7));
    assert_eq!(r.u32(), Ok(300));
    assert_eq!(r.u64(), Ok(u64::MAX));
    assert_eq!(r.id().unwrap().get(), 900);
    assert_eq!(r.blob().unwrap(), &[]);
    assert_eq!(r.blob().unwrap(), &[0, 254, 255]);
    for failed in [
        r.u16().err(),
        r.u32().err(),
        r.u64().err(),
        r.id().err(),
        r.blob().err(),
    ] {
        assert_eq!(failed, Some(Error::Invalid));
    }
    assert_eq!(r.finish(), Ok(()));
    assert_eq!(
        Reader::open(&bytes, hash, FORMAT).unwrap().finish(),
        Err(Error::Invalid)
    );
    assert_eq!(
        Reader::open(&bytes, hash, b"AHASNP02").err(),
        Some(Error::Invalid)
    );
    assert_eq!(
        Reader::open(&bytes, [0; 32], FORMAT).err(),
        Some(Error::Invalid)
    );
    assert_eq!(Reader(&[0; 16]).id(), Err(Error::Invalid));
    assert_eq!(Reader(&[255; 4]).blob(), Err(Error::Invalid));
}

#[test]
fn hard_bound_includes_headers_and_cannot_return_any_prefix_after_failure() {
    let mut w = Writer::new(FORMAT);
    w.blob(&vec![0; MAX_BYTES - 12]);
    let mut bytes = w.finish().unwrap();
    assert_eq!(bytes.len(), MAX_BYTES);
    let mut r = Reader::open(&bytes, digest(&bytes), FORMAT).unwrap();
    assert_eq!(r.blob().unwrap().len(), MAX_BYTES - 12);
    assert_eq!(r.finish(), Ok(()));
    bytes.push(42);
    assert_eq!(
        Reader::open(&bytes, [0; 32], FORMAT).err(),
        Some(Error::Capacity)
    );
    let mut w = Writer::new(FORMAT);
    w.blob(&bytes);
    w.put(&[1]);
    assert_eq!(w.finish(), Err(Error::Capacity));
}
