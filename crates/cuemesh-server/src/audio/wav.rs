use super::Capabilities;

/// Accept exactly one 16-byte PCM fmt chunk and one whole-frame data chunk.
/// Never infer duration from a filename, client hint or unverified byte rate.
pub(super) fn validate(file: &[u8], caps: &Capabilities) -> Result<(), InvalidWave> {
    if file.len() > caps.max_bytes {
        return Err(InvalidWave::TooLarge);
    }
    if file.len() <= 44 {
        return Err(InvalidWave::Malformed);
    }
    let word = |at| u16::from_le_bytes([file[at], file[at + 1]]);
    let dword = |at| u32::from_le_bytes([file[at], file[at + 1], file[at + 2], file[at + 3]]);
    let channels = word(22);
    let rate = dword(24);
    let bytes = file.len() - 44;
    if &file[..4] != b"RIFF"
        || dword(4) as usize != file.len() - 8
        || &file[8..16] != b"WAVEfmt "
        || dword(16) != 16
        || word(20) != 1
        || !(1..=2).contains(&channels)
        || !(8_000..=48_000).contains(&rate)
        || word(34) != 16
        || &file[36..40] != b"data"
        || dword(40) as usize != bytes
    {
        return Err(InvalidWave::Malformed);
    }
    let stride = channels * 2;
    let byte_rate = rate * u32::from(stride);
    if word(32) != stride || dword(28) != byte_rate || !bytes.is_multiple_of(stride as usize) {
        return Err(InvalidWave::Malformed);
    }
    if bytes as u64 * 1000 > u64::from(caps.max_duration_ms) * u64::from(byte_rate) {
        return Err(InvalidWave::TooLong);
    }
    Ok(())
}

pub(super) enum InvalidWave {
    Malformed,
    TooLarge,
    TooLong,
}
