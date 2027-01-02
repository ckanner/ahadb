//! Canonical full and linked formats, fixed-width unsigned big-endian fields.
//! Every page address
//! is content-derived. Only an independently bound manifest orders the pages.
use super::*;
use ahadb_archive::MAX_PAYLOAD;
use std::borrow::Cow;

const MAGIC: &[u8; 8] = b"AHACMF01";
const DELTA: &[u8; 8] = b"AHACMF02";
const HEADER: usize = 44;
const DELTA_HEADER: usize = HEADER + 33;
const ADDRESS: usize = 36;
const ENTRY: usize = 21;
const PER_PAGE: usize = MAX_PAYLOAD / (MAX_COMMAND + ENTRY);
const MAX_PAGES: usize =
    MAX_SNAPSHOT_BYTES.div_ceil(MAX_PAYLOAD) + (MAX_SLOTS as usize).div_ceil(PER_PAGE);
const MAX_MANIFEST: usize = HEADER + MAX_PAGES * ADDRESS;

pub(super) struct Loaded<'a> {
    pub image: Cow<'a, [u8]>,
    pub entries: Vec<Entry>,
    pub references: Vec<Reference>,
}

pub(super) fn store(
    stream: Stream,
    kind: ObjectKind,
    bytes: &[u8],
    writer: &mut dyn Create,
    reader: &mut dyn Get,
) -> Result<Digest> {
    let digest = image_digest(bytes);
    stream
        .object(kind, digest, bytes.len())?
        .store(writer, reader, bytes)?;
    Ok(digest)
}

pub(super) fn write(
    window: Window,
    image: &[u8],
    entries: &[Entry],
    writer: &mut dyn Create,
    reader: &mut dyn Get,
) -> Result<(Digest, usize)> {
    let mut manifest = Vec::with_capacity(MAX_MANIFEST);
    manifest.extend(magic(window));
    manifest.extend(window.binding());
    manifest.extend((image.len() as u32).to_be_bytes());
    if let Some(link) = window.link {
        manifest.extend(link.pin);
        manifest.push(link.depth);
    }
    let mut append = |bytes: &[u8]| -> Result<()> {
        let digest = store(window.stream, ObjectKind::Payload, bytes, writer, reader)?;
        manifest.extend((bytes.len() as u32).to_be_bytes());
        manifest.extend(digest);
        Ok(())
    };
    if window.link.is_none() {
        for page in image.chunks(MAX_PAYLOAD) {
            append(page)?;
        }
    }
    let mut page = Vec::new();
    for entry in entries {
        if page.len() + ENTRY + entry.data.len() > MAX_PAYLOAD {
            append(&page)?;
            page.clear();
        }
        page.extend(entry.index.to_be_bytes());
        page.extend(entry.term.to_be_bytes());
        page.push(u8::from(entry.sync_log));
        page.extend((entry.data.len() as u32).to_be_bytes());
        page.extend_from_slice(&entry.data);
    }
    if !page.is_empty() {
        append(&page)?;
    }
    let id = store(
        window.stream,
        ObjectKind::Manifest,
        &manifest,
        writer,
        reader,
    )?;
    Ok((id, manifest.len()))
}

fn width(bytes: &[u8]) -> usize {
    u32::from_be_bytes(bytes.try_into().expect("four-byte width")) as usize
}

fn decode(mut bytes: &[u8], out: &mut Vec<Entry>, count: usize, mut previous: usize) -> Result<()> {
    while !bytes.is_empty() {
        if bytes.len() < ENTRY || out.len() >= count || bytes[16] > 1 {
            return Err(Error::Invalid);
        }
        let n = width(&bytes[17..ENTRY]);
        if n > MAX_COMMAND
            || n > bytes.len() - ENTRY
            || (previous > 0 && previous + ENTRY + n <= MAX_PAYLOAD)
        {
            return Err(Error::Invalid);
        }
        let entry = Entry {
            index: u64::from_be_bytes(bytes[..8].try_into().expect("checked header")),
            term: u64::from_be_bytes(bytes[8..16].try_into().expect("checked header")),
            sync_log: bytes[16] != 0,
            data: bytes[ENTRY..ENTRY + n].to_vec().into(),
            ..Entry::default()
        };
        out.push(entry);
        previous = 0;
        bytes = &bytes[ENTRY + n..];
    }
    Ok(())
}

fn magic(window: Window) -> &'static [u8; 8] {
    if window.link.is_some() { DELTA } else { MAGIC }
}

pub(super) fn plausible(window: Window, size: usize) -> bool {
    let (header, baseline, minimum) = if window.link.is_some() {
        (DELTA_HEADER, 0, 0)
    } else {
        (HEADER, MAX_SNAPSHOT_BYTES.div_ceil(MAX_PAYLOAD), 1)
    };
    let count = window.count();
    size >= header + (minimum + usize::from(count > 0)) * ADDRESS
        && size <= header + (baseline + count.div_ceil(PER_PAGE)) * ADDRESS
        && (size - header).is_multiple_of(ADDRESS)
}

pub(super) fn read<'a>(
    window: Window,
    id: Digest,
    size: usize,
    reader: &mut dyn Get,
    inherited: Option<&'a [u8]>,
) -> Result<Loaded<'a>> {
    if !plausible(window, size) {
        return Err(Error::Invalid);
    }
    let index = window
        .stream
        .object(ObjectKind::Manifest, id, size)
        .expect("manifest cap below one page");
    let bytes = index.read(reader)?;
    if &bytes[..8] != magic(window) || bytes[8..40] != window.binding() {
        return Err(Error::Invalid);
    }
    let length = width(&bytes[40..HEADER]);
    if !(1..=MAX_SNAPSHOT_BYTES).contains(&length) {
        return Err(Error::Invalid);
    }
    let (mut image, offset) = if let Some(link) = window.link {
        if bytes[HEADER..HEADER + 32] != link.pin || bytes[HEADER + 32] != link.depth {
            return Err(Error::Invalid);
        }
        let image = inherited.expect("caller checked inherited window");
        if image.len() != length {
            return Err(Error::Source);
        }
        (Cow::Borrowed(image), DELTA_HEADER)
    } else {
        (Cow::Owned(Vec::with_capacity(length)), HEADER)
    };
    let mut entries = Vec::with_capacity(window.count());
    let mut references = vec![index.into_reference()];
    let mut previous = 0;
    for descriptor in bytes[offset..].as_chunks::<ADDRESS>().0 {
        let n = width(&descriptor[..4]);
        let id = descriptor[4..].try_into().expect("fixed descriptor");
        let page = window.stream.object(ObjectKind::Payload, id, n)?;
        let part = page.read(reader)?;
        references.push(page.into_reference());
        if image.len() < length {
            if n != (length - image.len()).min(MAX_PAYLOAD) {
                return Err(Error::Invalid);
            }
            image.to_mut().extend_from_slice(&part);
        } else {
            decode(&part, &mut entries, window.count(), previous)?;
            previous = n;
        }
    }
    if image.len() != length {
        return Err(Error::Invalid);
    }
    Ok(Loaded {
        image,
        entries,
        references,
    })
}
