pub(crate) fn encode_index_integer(value: i64) -> String {
    let ordered = (value as u64) ^ (1_u64 << 63);
    format!("{ordered:020}")
}

pub(crate) fn decode_index_integer(encoded: &str) -> Option<i64> {
    if encoded.len() != 20 || !encoded.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let ordered = encoded.parse::<u64>().ok()?;
    Some((ordered ^ (1_u64 << 63)) as i64)
}

pub fn encode_index_string(value: &str) -> String {
    let mut encoded = String::with_capacity(value.len());

    for character in value.chars() {
        if character == ':' || character == '\\' {
            encoded.push('\\');
        }
        encoded.push(character);
    }

    encoded
}
