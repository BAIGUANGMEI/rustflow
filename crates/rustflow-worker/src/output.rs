//! Bounded live log fragments and independent diagnostic tails.
use std::collections::VecDeque;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};

use crate::driver::{LogLine, LogLineSender, LogStream};

const MAX_LINE_BYTES: usize = 64 * 1024;
const TAIL_BYTES: usize = 4_096;
// Keep enough extra bytes to decode a character crossing the left edge.
const RAW_TAIL_BYTES: usize = TAIL_BYTES + 3;

/// Poll output together with the job so cancelling this future cannot leave
/// readers behind. A descendant may hold the output pipe open after exit.
pub(crate) async fn with_output<T>(
    job: impl Future<Output = T>,
    output: impl Future<Output = ()>,
    drain_timeout: Duration,
) -> T {
    tokio::pin!(job, output);
    tokio::select! {
        result = &mut job => {
            if tokio::time::timeout(drain_timeout, output).await.is_err() {
                tracing::warn!(?drain_timeout, "output stream still open after job ended");
            }
            result
        }
        () = &mut output => job.await,
    }
}

pub(crate) fn tail_string(bytes: &[u8]) -> String {
    let bytes = &bytes[bytes.len().saturating_sub(RAW_TAIL_BYTES)..];
    let text = String::from_utf8_lossy(bytes);
    let start = text.ceil_char_boundary(text.len().saturating_sub(TAIL_BYTES));
    text[start..].to_string()
}

pub(crate) struct OutputCapture {
    stream: LogStream,
    sender: Option<LogLineSender>,
    pending: Vec<u8>,
    tail: VecDeque<u8>,
    dropped: u64,
}

impl OutputCapture {
    pub(crate) fn new(stream: LogStream, sender: Option<LogLineSender>) -> Self {
        Self {
            stream,
            sender,
            pending: Vec::new(),
            tail: VecDeque::new(),
            dropped: 0,
        }
    }

    pub(crate) async fn read(&mut self, mut reader: impl AsyncRead + Unpin) {
        let mut buffer = [0; 8192];
        loop {
            match reader.read(&mut buffer).await {
                Ok(0) => break,
                Ok(n) => self.push(&buffer[..n]),
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => {
                    tracing::warn!(stream = ?self.stream, error = %err, "failed reading job output");
                    break;
                }
            }
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) {
        // Keep the raw suffix even if the consumer is absent or over capacity.
        let suffix = &bytes[bytes.len().saturating_sub(RAW_TAIL_BYTES)..];
        let discard = (self.tail.len() + suffix.len()).saturating_sub(RAW_TAIL_BYTES);
        self.tail.drain(..discard);
        self.tail.extend(suffix);
        if self.sender.is_none() {
            return;
        }

        for segment in bytes.split_inclusive(|&b| b == b'\n') {
            let mut part = segment.strip_suffix(b"\n").unwrap_or(segment);
            while !part.is_empty() {
                // Look ahead one byte. At exactly the limit, LF or CRLF may
                // still complete this line without requiring another fragment.
                let take = part.len().min(MAX_LINE_BYTES + 1 - self.pending.len());
                self.pending.extend_from_slice(&part[..take]);
                part = &part[take..];
                if self.pending.len() > MAX_LINE_BYTES
                    && (!part.is_empty() || self.pending.last() != Some(&b'\r'))
                {
                    let mut end = MAX_LINE_BYTES;
                    while end > MAX_LINE_BYTES - 3 && self.pending[end] & 0xc0 == 0x80 {
                        end -= 1;
                    }
                    self.emit(end);
                    self.pending.drain(..end);
                }
            }
            if segment.ends_with(b"\n") {
                self.end_line();
            }
        }
    }

    fn end_line(&mut self) {
        if self.pending.last() == Some(&b'\r') {
            self.pending.pop();
        }
        self.emit(self.pending.len());
        self.pending.clear();
    }

    fn emit(&mut self, end: usize) {
        let Some(sender) = &self.sender else { return };
        let decoded = String::from_utf8_lossy(&self.pending[..end]);
        let mut line = decoded.as_ref();
        loop {
            // Lossy replacement of malformed bytes can expand the UTF-8 text.
            let split = line.floor_char_boundary(MAX_LINE_BYTES);
            match sender.try_reserve() {
                Ok(slot) => slot.send(LogLine {
                    stream: self.stream,
                    line: line[..split].to_owned(),
                }),
                Err(_) => self.dropped += 1,
            }
            line = &line[split..];
            if line.is_empty() {
                break;
            }
        }
    }

    pub(crate) fn finish(mut self) -> String {
        if !self.pending.is_empty() {
            // A final CR without LF is data, even at the look-ahead boundary.
            self.emit(self.pending.len());
        }
        if self.dropped > 0 {
            tracing::warn!(
                stream = ?self.stream,
                dropped_lines = self.dropped,
                "dropped live log lines because the worker log channel was full or closed"
            );
        }
        tail_string(self.tail.make_contiguous())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    fn capture(raw: &[u8], step: usize) -> (Vec<String>, String) {
        let (tx, mut rx) = mpsc::channel(32);
        let mut out = OutputCapture::new(LogStream::Stderr, Some(tx));
        for chunk in raw.chunks(step) {
            out.push(chunk);
            assert!(out.pending.len() <= MAX_LINE_BYTES + 1);
            assert!(out.tail.len() <= RAW_TAIL_BYTES);
        }
        let tail = out.finish();
        assert!(tail.len() <= TAIL_BYTES);
        let mut lines = Vec::new();
        while let Ok(entry) = rx.try_recv() {
            assert_eq!(entry.stream, LogStream::Stderr);
            assert!(entry.line.len() <= MAX_LINE_BYTES);
            lines.push(entry.line);
        }
        (lines, tail)
    }

    #[test]
    fn caps_newline_free_output_and_flushes_the_last_fragment() {
        let (tx, mut rx) = mpsc::channel(16);
        let mut out = OutputCapture::new(LogStream::Stdout, Some(tx));
        out.push(&vec![b'x'; MAX_LINE_BYTES + 123]);
        assert_eq!(out.pending.len(), 123);
        assert_eq!(rx.try_recv().unwrap().line.len(), MAX_LINE_BYTES);
        assert_eq!(out.dropped, 0);
        assert_eq!(out.finish().len(), TAIL_BYTES);
        assert_eq!(rx.try_recv().unwrap().line.len(), 123);
        assert!(rx.is_closed());
    }

    #[test]
    fn output_is_independent_of_input_chunk_boundaries() {
        let long = format!(
            "{}\r🚀{}",
            "雪".repeat(MAX_LINE_BYTES / 3),
            "𝄞".repeat(18_000)
        );
        let exact = "a".repeat(MAX_LINE_BYTES);
        let raw = format!("{long}\r\n{exact}\r\n{exact}\n\nend");
        for step in [
            1,
            7,
            8192,
            16_384,
            MAX_LINE_BYTES,
            MAX_LINE_BYTES + 1,
            raw.len(),
        ] {
            let (lines, tail) = capture(raw.as_bytes(), step);
            assert_eq!(lines.len(), 7, "step={step}");
            assert!(lines[..3].concat() == long);
            assert!(lines[3] == exact && lines[4] == exact);
            assert_eq!(&lines[5..], ["", "end"]);
            assert!(tail.ends_with("\n\nend"));
        }
    }

    #[test]
    fn exact_boundaries_preserve_crlf_blank_lines_and_inner_carriage_returns() {
        let exact = "x".repeat(MAX_LINE_BYTES);
        for ending in ["\n", "\r\n", ""] {
            let raw = format!("{exact}{ending}");
            let (lines, _) = capture(raw.as_bytes(), MAX_LINE_BYTES);
            assert_eq!(lines.len(), 1);
            assert!(lines[0] == exact);
        }
        let raw = format!("{exact}\rnot-a-delimiter\r\n\r\n");
        let (lines, _) = capture(raw.as_bytes(), MAX_LINE_BYTES + 1);
        assert_eq!(&lines[1..], ["\rnot-a-delimiter", ""]);
        let (lines, _) = capture(format!("{exact}\r").as_bytes(), MAX_LINE_BYTES);
        assert_eq!(lines[1], "\r");
    }

    #[test]
    fn lossy_utf8_is_bounded_after_replacement_and_does_not_swallow_later_output() {
        let mut raw = vec![0xff; MAX_LINE_BYTES];
        raw.extend_from_slice(b"\nok");
        let (lines, tail) = capture(&raw, 4095);
        assert!(lines[..lines.len() - 1].concat() == "�".repeat(MAX_LINE_BYTES));
        assert_eq!(lines.last().unwrap(), "ok");
        assert!(tail.ends_with("�\nok"));
    }

    #[test]
    fn absent_full_or_closed_log_channels_do_not_truncate_the_diagnostic_tail() {
        let (tx, rx) = mpsc::channel(1);
        let mut out = OutputCapture::new(LogStream::Stdout, Some(tx));
        out.push(b"one\ntwo\n");
        assert_eq!(out.dropped, 1);
        drop(rx);
        out.push(b"three\n");
        assert_eq!(out.dropped, 2);
        assert_eq!(out.finish(), "one\ntwo\nthree\n");

        let mut out = OutputCapture::new(LogStream::Stdout, None);
        for _ in 0..12 {
            out.push("雪".repeat(2500).as_bytes());
        }
        assert!(out.pending.is_empty());
        assert_eq!(out.finish(), "雪".repeat(TAIL_BYTES / 3));
    }
}
