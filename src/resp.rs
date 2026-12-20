use bytes::{Buf, Bytes, BytesMut};
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum RespValue {
    BulkString(Vec<u8>),   // $5\r\nhello\r\n
    Array(Vec<RespValue>), // *2\r\n$1\r\na\r\n$1\r\nb\r\n
    SimpleString(Vec<u8>), // +OK\r\n
    Integer(i64),          // :42\r\n
    Error(Vec<u8>),        // -ERR invalid integer\r\n
    NullBulkString,        // $-1\r\n
    NullArray,             // *-1\r\n
}

impl RespValue {
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buffer = Vec::new();
        self.encode_into(&mut buffer);
        buffer
    }

    fn encode_into(&self, buffer: &mut Vec<u8>) {
        match self {
            Self::BulkString(bytes) => {
                let header = format!("${}\r\n", bytes.len());
                buffer.reserve(header.len() + bytes.len() + 2);
                buffer.extend_from_slice(header.as_bytes());
                buffer.extend_from_slice(bytes);
                buffer.extend_from_slice(b"\r\n");
            }
            Self::Array(vec) => {
                let header = format!("*{}\r\n", vec.len());
                buffer.extend_from_slice(header.as_bytes());

                // Even a nested array writes into this same buffer. We only need
                // to call encode() once for the whole reply.
                for item in vec {
                    item.encode_into(buffer);
                }
            }
            Self::SimpleString(bytes) => {
                buffer.extend_from_slice(b"+");
                buffer.extend_from_slice(bytes);
                buffer.extend_from_slice(b"\r\n");
            }
            Self::Integer(int) => {
                buffer.extend_from_slice(b":");
                buffer.extend_from_slice(int.to_string().as_bytes());
                buffer.extend_from_slice(b"\r\n");
            }
            Self::Error(bytes) => {
                buffer.extend_from_slice(b"-");
                buffer.extend_from_slice(bytes);
                buffer.extend_from_slice(b"\r\n");
            }
            Self::NullBulkString => {
                buffer.extend_from_slice(b"$-1\r\n");
            }
            Self::NullArray => {
                buffer.extend_from_slice(b"*-1\r\n");
            }
        }
    }
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub(crate) enum RespError {
    #[error("invalid UTF-8")]
    Utf8Error(#[from] std::str::Utf8Error),

    #[error("invalid integer: {0}")]
    InvalidInteger(#[from] std::num::ParseIntError),

    #[error("expected CRLF")]
    ExpectedCrlf,

    #[error("expected length")]
    ExpectedLength,

    #[error("unsupported type: {0}")]
    UnsupportedType(u8),
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum HandlerError {
    #[error(transparent)]
    Parse(#[from] RespError),

    #[error(transparent)]
    Io(#[from] std::io::Error),
}

pub(crate) struct Frame {
    pub(crate) value: RespValue,
    pub(crate) raw: Bytes,
}

#[derive(Debug)]
pub(crate) struct RespHandler {
    stream: TcpStream,
    pending: BytesMut,
    replies: Vec<u8>,
}

const REPLY_BATCH_SIZE: usize = 16 * 1024;

impl RespHandler {
    pub(crate) fn new(stream: TcpStream) -> Self {
        RespHandler {
            stream,
            pending: BytesMut::with_capacity(512),
            replies: Vec::new(),
        }
    }

    // One TCP read can contain part of a frame or several frames.
    // Check the bytes we already have before waiting for more.
    pub(crate) async fn read_frame(&mut self) -> Result<Option<Frame>, HandlerError> {
        loop {
            match parse_resp(&self.pending, 0) {
                Ok(Some((value, next_pos))) => {
                    let raw = self.pending.split_to(next_pos).freeze();
                    return Ok(Some(Frame { value, raw }));
                }
                Err(error) => {
                    self.flush_replies().await?;
                    return Err(error.into());
                }
                // The client may be waiting for our replies before sending more.
                Ok(None) => self.flush_replies().await?,
            }

            let bytes_read = self.stream.read_buf(&mut self.pending).await?;
            if bytes_read == 0 {
                return Ok(None);
            }
        }
    }

    pub(crate) async fn queue_reply(&mut self, reply: RespValue) -> std::io::Result<()> {
        reply.encode_into(&mut self.replies);

        if self.replies.len() >= REPLY_BATCH_SIZE {
            self.flush_replies().await?;
        }

        Ok(())
    }

    pub(crate) async fn flush_replies(&mut self) -> std::io::Result<()> {
        if !self.replies.is_empty() {
            self.stream.write_all(&self.replies).await?;
            self.replies.clear();

            // Don't retain a large GET or LRANGE buffer for the entire connection.
            if self.replies.capacity() > REPLY_BATCH_SIZE {
                self.replies = Vec::new();
            }
        }

        Ok(())
    }

    pub(crate) async fn write_frame(&mut self, reply: &[u8]) -> std::io::Result<()> {
        self.stream.write_all(reply).await
    }

    pub(crate) async fn read_rdb(&mut self) -> anyhow::Result<()> {
        loop {
            if let Some(next_pos) = parse_rdb(&self.pending)? {
                // We skip the snapshot because it's empty for now. The first SET
                // could already be in the buffer right after it.
                self.pending.advance(next_pos);
                return Ok(());
            }

            let bytes_read = self.stream.read_buf(&mut self.pending).await?;
            if bytes_read == 0 {
                anyhow::bail!("Master disconnected before completing the RDB transfer");
            }
        }
    }
}

pub(crate) type ParseResult = Result<Option<(RespValue, usize)>, RespError>;

fn parse_rdb(buf: &[u8]) -> Result<Option<usize>, RespError> {
    let Some(&byte) = buf.first() else {
        return Ok(None);
    };

    if byte != b'$' {
        return Err(RespError::UnsupportedType(byte));
    }

    let Some((length, pos)) = parse_length(buf, 1)? else {
        return Ok(None);
    };

    let Some(pos) = parse_crlf(buf, pos)? else {
        return Ok(None);
    };

    let length = usize::try_from(length).map_err(|_| RespError::ExpectedLength)?;

    if buf.len() - pos < length {
        return Ok(None);
    }

    Ok(Some(pos + length))
}

// On success, return the value and the position of the next byte.
// Ok(None) means the parser needs more data.
pub(crate) fn parse_resp(buf: &[u8], pos: usize) -> ParseResult {
    let byte = match buf.get(pos) {
        Some(byte) => *byte,
        None => return Ok(None),
    };

    match byte {
        b'$' => parse_bulk_string(buf, pos + 1),
        b'*' => parse_array(buf, pos + 1),
        b'+' => parse_simple_string(buf, pos + 1),
        b => Err(RespError::UnsupportedType(b)),
    }
}

// If an item is incomplete, the next call parses the array again.
// TODO: Keep the items that the parser already read.
fn parse_array(buf: &[u8], pos: usize) -> ParseResult {
    let Some((payload_length, pos)) = parse_length(buf, pos)? else {
        return Ok(None);
    };

    let Some(mut next_pos) = parse_crlf(buf, pos)? else {
        return Ok(None);
    };

    let mut array = Vec::new();

    for _ in 0..payload_length {
        let Some((value, pos)) = parse_resp(buf, next_pos)? else {
            return Ok(None);
        };

        next_pos = pos;
        array.push(value);
    }

    Ok(Some((RespValue::Array(array), next_pos)))
}

fn parse_bulk_string(buf: &[u8], pos: usize) -> ParseResult {
    let Some((payload_length, pos)) = parse_length(buf, pos)? else {
        return Ok(None);
    };

    let Some(payload_start) = parse_crlf(buf, pos)? else {
        return Ok(None);
    };

    // The data can contain CRLF. Use the byte count to find the end.
    let payload_end = payload_start + payload_length as usize;

    let Some(next_pos) = parse_crlf(buf, payload_end)? else {
        return Ok(None);
    };

    Ok(Some((
        RespValue::BulkString(buf[payload_start..payload_end].to_vec()),
        next_pos,
    )))
}

fn parse_simple_string(buf: &[u8], pos: usize) -> ParseResult {
    if buf.len() < pos + 2 {
        return Ok(None);
    }

    let rel_crlf = match buf[pos..].windows(2).position(|w| w == b"\r\n") {
        Some(idx) => idx,
        None => return Ok(None),
    };

    let crlf = pos + rel_crlf;
    let payload = buf[pos..crlf].to_vec();
    let next_pos = crlf + 2;

    Ok(Some((RespValue::SimpleString(payload), next_pos)))
}

fn parse_crlf(buf: &[u8], pos: usize) -> Result<Option<usize>, RespError> {
    if buf.len() < pos + 2 {
        return Ok(None);
    }

    if &buf[pos..pos + 2] != b"\r\n" {
        return Err(RespError::ExpectedCrlf);
    }

    Ok(Some(pos + 2))
}

fn parse_length(buf: &[u8], pos: usize) -> Result<Option<(i64, usize)>, RespError> {
    let buf = match buf.get(pos..) {
        Some(buf) => buf,
        None => return Ok(None),
    };

    if buf.is_empty() {
        return Ok(None);
    }

    let digit_count = buf.iter().take_while(|b| b.is_ascii_digit()).count();

    if digit_count == 0 {
        return Err(RespError::ExpectedLength);
    }

    let digit_bytes = &buf[..digit_count];

    let digits = std::str::from_utf8(digit_bytes)?;
    let length = digits.parse::<i64>()?;

    Ok(Some((length, pos + digit_count)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn small_replies_share_a_buffer_until_the_batch_fills() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        let mut handler = RespHandler::new(server);

        handler.queue_reply(RespValue::Integer(1)).await.unwrap();
        handler.queue_reply(RespValue::Integer(2)).await.unwrap();
        assert_eq!(handler.replies, b":1\r\n:2\r\n");

        let large = RespValue::BulkString(vec![42; REPLY_BATCH_SIZE]);
        let mut expected = handler.replies.clone();
        large.encode_into(&mut expected);
        handler.queue_reply(large).await.unwrap();
        assert!(handler.replies.is_empty());
        assert!(handler.replies.capacity() <= REPLY_BATCH_SIZE);

        drop(handler);
        let mut received = Vec::new();
        client.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, expected);
    }

    #[test]
    fn encode_negative_integer() {
        assert_eq!(RespValue::Integer(-42).encode(), b":-42\r\n");
    }

    #[test]
    fn encode_nested_array_preserves_binary_bulk_string() {
        let value = RespValue::Array(vec![
            RespValue::SimpleString(b"OK".to_vec()),
            RespValue::Array(vec![RespValue::BulkString(b"\xff\r\n".to_vec())]),
        ]);

        assert_eq!(value.encode(), b"*2\r\n+OK\r\n*1\r\n$3\r\n\xff\r\n\r\n");
    }

    #[test]
    fn encode_distinguishes_empty_values_from_null_values() {
        assert_eq!(RespValue::Array(Vec::new()).encode(), b"*0\r\n");
        assert_eq!(RespValue::NullArray.encode(), b"*-1\r\n");
        assert_eq!(RespValue::BulkString(Vec::new()).encode(), b"$0\r\n\r\n");
        assert_eq!(RespValue::NullBulkString.encode(), b"$-1\r\n");
    }

    #[test]
    fn parse_simple_string_stops_after_crlf() {
        assert_eq!(
            parse_resp(b"+PONG\r\n+OK\r\n", 0).unwrap(),
            Some((RespValue::SimpleString(b"PONG".to_vec()), 7))
        );
    }

    #[test]
    fn parse_normal_bulk_string() {
        let input = b"$3\r\nhey\r\n";

        let result = parse_resp(input, 0).unwrap();

        assert_eq!(result, Some((RespValue::BulkString(b"hey".to_vec()), 9)));
    }

    #[test]
    fn parse_normal_bulk_string_2() {
        let input = b"$5\r\nhello\r\n";

        assert_eq!(
            parse_resp(input, 0).unwrap(),
            Some((RespValue::BulkString(b"hello".to_vec()), 11))
        );
    }

    #[test]
    fn parse_incomplete_bulk_string() {
        let incomplete = b"$5\r\nhel";

        assert_eq!(parse_resp(incomplete, 0).unwrap(), None);
    }

    #[test]
    fn parse_empty_bulk_string() {
        assert_eq!(
            parse_resp(b"$0\r\n\r\n", 0).unwrap(),
            Some((RespValue::BulkString(Vec::new()), 6))
        );
    }

    #[test]
    fn parse_bulk_string_with_multidigit_length() {
        assert_eq!(
            parse_resp(b"$12\r\nhello world!\r\n", 0).unwrap(),
            Some((RespValue::BulkString(b"hello world!".to_vec()), 19))
        );
    }

    #[test]
    fn parse_bulk_string_with_binary_payload_and_embedded_crlf() {
        assert_eq!(
            parse_resp(b"$4\r\n\xff\r\n\0\r\n", 0).unwrap(),
            Some((RespValue::BulkString(b"\xff\r\n\0".to_vec()), 10))
        );
    }

    #[test]
    fn parse_echo_array() {
        let input = b"*2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n";
        let expected = RespValue::Array(vec![
            RespValue::BulkString(b"ECHO".to_vec()),
            RespValue::BulkString(b"hey".to_vec()),
        ]);

        assert_eq!(parse_resp(input, 0).unwrap(), Some((expected, 23)));
    }

    #[test]
    fn parse_empty_array() {
        assert_eq!(
            parse_resp(b"*0\r\n", 0).unwrap(),
            Some((RespValue::Array(Vec::new()), 4))
        );
    }

    #[test]
    fn parse_nested_array() {
        let input = b"*3\r\n*1\r\n$3\r\nhey\r\n*0\r\n$0\r\n\r\n";
        let expected = RespValue::Array(vec![
            RespValue::Array(vec![RespValue::BulkString(b"hey".to_vec())]),
            RespValue::Array(Vec::new()),
            RespValue::BulkString(Vec::new()),
        ]);

        assert_eq!(parse_resp(input, 0).unwrap(), Some((expected, 27)));
    }

    #[test]
    fn parse_array_from_nonzero_position() {
        let input = b"prefix*1\r\n$3\r\nhey\r\n";
        let expected = RespValue::Array(vec![RespValue::BulkString(b"hey".to_vec())]);

        assert_eq!(parse_resp(input, 6).unwrap(), Some((expected, 19)));
    }

    #[test]
    fn parse_array_leaves_following_value_unconsumed() {
        let input = b"*1\r\n$3\r\nhey\r\n$2\r\nhi\r\n";
        let (value, next_pos) = parse_resp(input, 0).unwrap().unwrap();

        assert_eq!(
            value,
            RespValue::Array(vec![RespValue::BulkString(b"hey".to_vec())])
        );
        assert_eq!(next_pos, 13);
        assert_eq!(
            parse_resp(input, next_pos).unwrap(),
            Some((RespValue::BulkString(b"hi".to_vec()), 21))
        );
    }

    #[test]
    fn parse_incomplete_array_prefixes() {
        let input = b"*2\r\n$4\r\nECHO\r\n$3\r\nhey\r\n";

        // Covers partial headers, a missing child, and a partial second child.
        for end in 0..input.len() {
            assert_eq!(
                parse_resp(&input[..end], 0),
                Ok(None),
                "expected incomplete input for prefix ending at {end}"
            );
        }
    }

    #[test]
    fn parse_array_rejects_malformed_input() {
        let cases: &[(&[u8], RespError)] = &[
            (b"*x\r\n", RespError::ExpectedLength),
            (b"*1xx$0\r\n\r\n", RespError::ExpectedCrlf),
            (b"*1\r\n?", RespError::UnsupportedType(b'?')),
            (b"*1\r\n$3\r\nheyXX", RespError::ExpectedCrlf),
            (b"*1\r\n*1\r\n?", RespError::UnsupportedType(b'?')),
        ];

        for (input, expected_error) in cases {
            assert_eq!(
                parse_resp(input, 0).as_ref().unwrap_err(),
                expected_error,
                "expected an error for {input:?}"
            );
        }
    }
}
