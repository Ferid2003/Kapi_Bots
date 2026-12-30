//! Turns a track into Opus packets and sends them to a call at the right time.

use std::{collections::VecDeque, io, process::Stdio, time::Duration};

use tokio::{
    io::{AsyncRead, AsyncReadExt, BufReader},
    process::Command,
    time::{Instant, sleep_until},
};

use crate::{
    kapi::{Call, Kapi},
    source::{self, Resolved, Track},
};

/// How far ahead of what is heard the packets go out. It hides a stalled network or a slow YouTube for this long;
/// Kapi accepts up to 10 s.
const LEAD: Duration = Duration::from_secs(2);
const PACKET_MS: u32 = 20;

/// Plays `track` to its end, as heard in the call. `false` when it could not be played, or not to its end.
pub async fn play(kapi: &Kapi, call: Call, track: &Track, resolved: Option<Resolved>) -> bool {
    let resolved = match resolved {
        Some(r) => r,
        None => match source::lookup(track).await {
            Some(r) => r,
            None => return false,
        },
    };
    send(kapi, call, &resolved).await.unwrap_or_else(|e| {
        tracing::error!("ffmpeg: {e}");
        false
    })
}

async fn send(kapi: &Kapi, call: Call, from: &Resolved) -> io::Result<bool> {
    let mut ffmpeg = Command::new("ffmpeg")
        .args(["-hide_banner", "-loglevel", "error", "-nostdin"])
        // The URL came from a web page: it may only lead to other web addresses, never to a local file.
        .args(["-protocol_whitelist", "http,https,tls,tcp,crypto,httpproxy,data"])
        .args(["-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5"])
        .args(["-headers", &from.headers, "-i", &from.url])
        .args(["-vn", "-c:a", "libopus", "-b:a", "128k", "-ar", "48000", "-ac", "2"])
        .args(["-frame_duration", &PACKET_MS.to_string(), "-page_duration", "20000", "-f", "ogg", "pipe:1"])
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut packets = Packets::new(BufReader::new(ffmpeg.stdout.take().expect("stdout is piped")));
    let mut start = Instant::now();
    let mut ms = 0;
    while let Some(packet) = packets.next().await? {
        let due = start + Duration::from_millis(ms.into());
        // Late: Kapi plays this packet at once and moves its clock, so ours has to move with it.
        start += Instant::now().saturating_duration_since(due);
        if let Some(at) = due.checked_sub(LEAD) {
            sleep_until(at).await;
        }
        kapi.play(call, ms, &packet).await;
        ms += PACKET_MS;
    }
    let ok = ffmpeg.wait().await?.success() && ms > 0;
    sleep_until(start + Duration::from_millis(ms.into())).await;
    Ok(ok)
}

/// The Opus packets in ffmpeg's Ogg output.
struct Packets<R> {
    from: R,
    /// Sizes of the pieces left in the current page. A piece of 255 bytes continues in the next one.
    pieces: VecDeque<u8>,
    /// The first two packets describe the stream.
    headers: u8,
}

impl<R: AsyncRead + Unpin> Packets<R> {
    fn new(from: R) -> Self {
        Self { from, pieces: VecDeque::new(), headers: 2 }
    }

    /// `None` at the end of the stream.
    async fn next(&mut self) -> io::Result<Option<Vec<u8>>> {
        let mut packet = vec![];
        loop {
            let Some(n) = self.pieces.pop_front() else {
                let mut page = [0; 27];
                match self.from.read_exact(&mut page).await {
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
                    r => r?,
                };
                let mut pieces = vec![0; page[26].into()];
                self.from.read_exact(&mut pieces).await?;
                self.pieces = pieces.into();
                continue;
            };
            let at = packet.len();
            packet.resize(at + usize::from(n), 0);
            self.from.read_exact(&mut packet[at..]).await?;
            if n == 255 {
                continue;
            }
            if self.headers == 0 {
                return Ok(Some(packet));
            }
            self.headers -= 1;
            packet.clear();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn page(pieces: &[u8]) -> Vec<u8> {
        let mut p = vec![0; 26];
        p.push(pieces.len() as u8);
        p.extend(pieces);
        for (i, n) in pieces.iter().enumerate() {
            p.extend(vec![i as u8; (*n).into()]);
        }
        p
    }

    #[tokio::test]
    async fn packets_are_joined_across_pieces_and_pages_and_headers_are_skipped() {
        let ogg = [page(&[19]), page(&[255, 40]), page(&[5, 255, 3]), page(&[255]), page(&[0, 7])].concat();
        let mut packets = Packets::new(&ogg[..]);
        let mut sizes = vec![];
        while let Some(p) = packets.next().await.unwrap() {
            sizes.push(p.len());
        }
        assert_eq!(sizes, [5, 258, 255, 7]);
    }
}
