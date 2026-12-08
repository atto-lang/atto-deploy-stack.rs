//! Length-prefixed authenticated stream I/O. One frame at a time, no internal
//! message queue. Dropping this owned stream on any error prevents resync after
//! partial reads/writes, including cancellation of an I/O future.
use crate::{phase_one::Membership, quorum_wire::{Frame, DecodeError, MAX_FRAME}};
use std::{io, time::Duration};
use tokio::{io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt}, time::timeout};

#[derive(Debug)]
pub enum StreamError { Io(io::Error), Deadline, Length, Decode(DecodeError) }

fn canonical_length(n: usize) -> bool {
    matches!(n, 110 | 125 | 150 | 157 | 173)
}

/// Ownership is returned only on success. Cancelled or failed calls drop the
/// stream. Do not wrap borrowed streams in this API if fail-closed ownership
/// is required. The deadline covers header + payload, not individual reads.
pub async fn receive<S: AsyncRead + Unpin>(
    mut stream: S, membership: &Membership, deadline: Duration,
) -> Result<(S, Frame), StreamError> {
    let frame = timeout(deadline, async {
        let mut header = [0u8; 2];
        stream.read_exact(&mut header).await.map_err(StreamError::Io)?;
        let n = usize::from(u16::from_be_bytes(header));
        if !canonical_length(n) { return Err(StreamError::Length); }
        let mut body = [0u8; MAX_FRAME];
        stream.read_exact(&mut body[..n]).await.map_err(StreamError::Io)?;
        Frame::decode_authenticated(&body[..n], membership).map_err(StreamError::Decode)
    }).await.map_err(|_| StreamError::Deadline)??;
    Ok((stream, frame))
}

/// Send one frame with a bounded write deadline. Authentication of outbound
/// frames is checked against the same pinned membership before writing.
pub async fn send<S: AsyncWrite + Unpin>(
    mut stream: S, membership: &Membership, frame: &Frame, deadline: Duration,
) -> Result<S, StreamError> {
    let bytes = frame.encode();
    if !canonical_length(bytes.len()) { return Err(StreamError::Length); }
    Frame::decode_authenticated(&bytes, membership).map_err(StreamError::Decode)?;
    let header = (bytes.len() as u16).to_be_bytes();
    timeout(deadline, async {
        stream.write_all(&header).await.map_err(StreamError::Io)?;
        stream.write_all(&bytes).await.map_err(StreamError::Io)?;
        stream.flush().await.map_err(StreamError::Io)
    }).await.map_err(|_| StreamError::Deadline)??;
    Ok(stream)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::phase_one::{test_membership, test_proposer_key};
    use tokio::io::duplex;
    const LIMIT: Duration = Duration::from_secs(2);

    #[tokio::test]
    async fn fragmented_and_concatenated_frames() {
        let m = test_membership([9;16], &[1,2,3]);
        let frame = Frame::Prepare(m.sign_prepare(65537, &test_proposer_key(1)).unwrap());
        let bytes = frame.encode();
        let packet = [&(bytes.len() as u16).to_be_bytes()[..], &bytes[..]].concat();
        let (mut writer, reader) = duplex(16);
        let task = tokio::spawn(async move {
            for _ in 0..2 { for byte in &packet { writer.write_all(&[*byte]).await.unwrap(); } }
        });
        let (reader, first) = receive(reader, &m, LIMIT).await.unwrap();
        let (_, second) = receive(reader, &m, LIMIT).await.unwrap();
        assert_eq!((first, second), (frame, frame));
        task.await.unwrap();
    }

    #[tokio::test]
    async fn bad_length_truncation_tampering_and_deadline() {
        let m = test_membership([9;16], &[1,2,3]);
        let (mut writer, reader) = duplex(256);
        writer.write_all(&174u16.to_be_bytes()).await.unwrap();
        assert!(matches!(receive(reader, &m, LIMIT).await, Err(StreamError::Length)));
        let (mut writer, reader) = duplex(256);
        writer.write_all(&125u16.to_be_bytes()).await.unwrap();
        writer.write_all(b"ATQ1").await.unwrap();
        drop(writer);
        assert!(matches!(receive(reader, &m, LIMIT).await, Err(StreamError::Io(_))));
        let (mut writer, reader) = duplex(256);
        let mut bytes = Frame::Prepare(m.sign_prepare(65537, &test_proposer_key(1)).unwrap()).encode();
        bytes[124] ^= 1;
        writer.write_all(&125u16.to_be_bytes()).await.unwrap();
        writer.write_all(&bytes).await.unwrap();
        assert!(matches!(receive(reader, &m, LIMIT).await, Err(StreamError::Decode(DecodeError::Authentication))));
        let (_writer, reader) = duplex(16);
        assert!(matches!(receive(reader, &m, Duration::from_millis(10)).await, Err(StreamError::Deadline)));
    }

    #[tokio::test]
    async fn cancelling_owned_receive_closes_peer() {
        let m = test_membership([9;16], &[1,2,3]);
        let (mut peer, reader) = duplex(16);
        peer.write_all(&125u16.to_be_bytes()).await.unwrap();
        let outer = timeout(Duration::from_millis(10), receive(reader, &m, LIMIT)).await;
        assert!(outer.is_err());
        let mut byte = [0u8;1];
        assert_eq!(timeout(LIMIT, peer.read(&mut byte)).await.unwrap().unwrap(), 0);
    }

    #[tokio::test]
    async fn send_receive_and_write_backpressure() {
        let m = test_membership([9;16], &[1,2,3]);
        let frame = Frame::Prepare(m.sign_prepare(65537, &test_proposer_key(1)).unwrap());
        let (writer, reader) = duplex(16);
        let (sent, received) = tokio::join!(send(writer, &m, &frame, LIMIT), receive(reader, &m, LIMIT));
        assert!(sent.is_ok());
        assert_eq!(received.unwrap().1, frame);
        let (writer, _reader) = duplex(1);
        assert!(matches!(send(writer, &m, &frame, Duration::from_millis(10)).await, Err(StreamError::Deadline)));
    }
}
