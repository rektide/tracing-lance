use crate::ReadError;
use std::{fmt, str::FromStr};
use uuid::Uuid;

/// An exclusive resume position, not a receipt of sink acceptance.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Token {
    generation: Uuid,
    ordinal: u64,
}

impl Token {
    pub fn new(generation: Uuid, ordinal: u64) -> Result<Self, ReadError> {
        if generation.is_nil() {
            return Err(ReadError::InvalidToken);
        }
        Ok(Self { generation, ordinal })
    }
    pub fn generation(self) -> Uuid {
        self.generation
    }
    pub fn ordinal(self) -> u64 {
        self.ordinal
    }
}

impl fmt::Display for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tl1:{}:{}", self.generation.as_hyphenated(), self.ordinal)
    }
}

impl FromStr for Token {
    type Err = ReadError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.len() > 61 {
            return Err(ReadError::InvalidToken);
        }
        let (g, o) = s.strip_prefix("tl1:").and_then(|s| s.split_once(':')).ok_or(ReadError::InvalidToken)?;
        let generation = canonical_uuid(g).ok_or(ReadError::InvalidToken)?;
        if o.is_empty() || !o.bytes().all(|b| b.is_ascii_digit()) || (o.len() > 1 && o.starts_with('0')) {
            return Err(ReadError::InvalidToken);
        }
        Self::new(generation, o.parse().map_err(|_| ReadError::InvalidToken)?)
    }
}

fn canonical_uuid(input: &str) -> Option<Uuid> {
    if input.len() != 36 {
        return None;
    }
    let u = Uuid::try_parse(input).ok()?;
    let mut buf = Uuid::encode_buffer();
    (!u.is_nil() && u.as_hyphenated().encode_lower(&mut buf) == input).then_some(u)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_versioned_token() {
        let id = "61d01258-32d7-4e8d-bbf3-05b495620170";
        for ordinal in [0, 1, u64::MAX] {
            let text = format!("tl1:{id}:{ordinal}");
            let token = text.parse::<Token>().unwrap();
            assert_eq!(token.ordinal(), ordinal);
            assert_eq!(token.generation().to_string(), id);
            assert_eq!(token.to_string(), text);
        }
        for text in [
            format!("tl0:{id}:1"),
            format!("tl1:{id}:18446744073709551616"),
            format!("tl1:{id}:01"),
            format!("tl1:{id}:+1"),
            format!("tl1:{id}:-1"),
            format!("tl1:{id}:1\n"),
            format!("tl1:{id}:1:2"),
            format!("tl1:{}:0", id.to_ascii_uppercase()),
            format!("tl1:{}:1", Uuid::nil()),
            format!("tl1:{id}:"),
        ] {
            assert_eq!(text.parse::<Token>(), Err(ReadError::InvalidToken));
        }
    }
}
