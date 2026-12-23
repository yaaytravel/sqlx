use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::AsyncWrite;
use tokio::net::TcpStream;

use crate::io::ReadBuf;
use crate::net::Socket;

impl Socket for TcpStream {
    fn try_read(&mut self, mut buf: &mut dyn ReadBuf) -> io::Result<usize> {
        // Requires `&mut impl BufMut`
        self.try_read_buf(&mut buf)
    }

    fn try_write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let written = (*self).try_write(buf)?;
        acknowledge_at_once(self);
        Ok(written)
    }

    fn poll_read_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (*self).poll_read_ready(cx)
    }

    fn poll_write_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (*self).poll_write_ready(cx)
    }

    fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self).poll_shutdown(cx)
    }
}

/// Have the answer to what was just written acknowledged as it is read.
///
/// Linux otherwise waits up to 40 ms with that, hoping to send it along with the next request. A
/// server that sends an answer in several small writes without `TCP_NODELAY` holds the rest back
/// until then. Linux forgets the setting whenever it sends data, so it is set after every write.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn acknowledge_at_once(stream: &TcpStream) {
    // Only makes answers faster, so there is nothing to do about an error.
    let _ = stream.set_quickack(true);
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
fn acknowledge_at_once(_stream: &TcpStream) {}

#[cfg(unix)]
impl Socket for tokio::net::UnixStream {
    fn try_read(&mut self, mut buf: &mut dyn ReadBuf) -> io::Result<usize> {
        self.try_read_buf(&mut buf)
    }

    fn try_write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (*self).try_write(buf)
    }

    fn poll_read_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (*self).poll_read_ready(cx)
    }

    fn poll_write_ready(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        (*self).poll_write_ready(cx)
    }

    fn poll_shutdown(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(self).poll_shutdown(cx)
    }
}

#[cfg(all(test, target_os = "linux", not(feature = "_rt-async-io")))]
mod tests {
    use std::io::{Read, Write};
    use std::time::{Duration, Instant};

    use bytes::BytesMut;
    use tokio::net::TcpStream;

    use crate::net::Socket;

    const ANSWER: usize = 100;

    /// Answers every byte with two small writes, the second held back until the first is acknowledged.
    fn answer_in_two_writes(listener: std::net::TcpListener) -> std::io::Result<()> {
        let (mut stream, _) = listener.accept()?;
        let mut request = [0];
        while stream.read(&mut request)? > 0 {
            stream.write_all(&[1; ANSWER])?;
            stream.write_all(&[2; ANSWER])?;
        }
        Ok(())
    }

    async fn ask(stream: &mut TcpStream, rounds: u32) {
        for _ in 0..rounds {
            stream.write(&[0]).await.unwrap();
            let mut answer = BytesMut::with_capacity(2 * ANSWER);
            while answer.len() < 2 * ANSWER {
                assert_ne!(stream.read(&mut answer).await.unwrap(), 0);
            }
        }
    }

    #[test]
    fn an_answer_in_small_writes_does_not_wait_for_an_acknowledgement() {
        // Linux acknowledges at once on its own at the start of a connection.
        const WARM_UP: u32 = 40;
        const ROUNDS: u32 = 20;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let server = std::thread::spawn(|| answer_in_two_writes(listener));

        let took = crate::rt::test_block_on(async {
            let mut stream = TcpStream::connect(address).await.unwrap();
            stream.set_nodelay(true).unwrap();
            ask(&mut stream, WARM_UP).await;
            let started = Instant::now();
            ask(&mut stream, ROUNDS).await;
            started.elapsed()
        });

        server.join().unwrap().unwrap();
        // 40 ms a round when it waits.
        assert!(took < ROUNDS * Duration::from_millis(20), "took {took:?}");
    }
}
