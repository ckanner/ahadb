//! Keep the read half of each successfully half-closed TCP socket alive
//! until both real protocol drivers finish. No extra reads, writes, waits,
//! or artificial success on EOF, failed flush, reset or failed shutdown.
use std::{
    io::{self, IoSlice},
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};

type Slot = Arc<OnceLock<TcpStream>>;

#[must_use]
pub struct Retired([Slot; 2]);

impl Retired {
    pub fn complete(&self) -> bool {
        self.0.iter().all(|slot| slot.get().is_some())
    }
}

pub struct Socket {
    tcp: Option<TcpStream>,
    retired: Slot,
    shutdown: bool,
}

pub fn pair(client: TcpStream, server: TcpStream) -> (Socket, Socket, Retired) {
    let bind = |tcp| Socket {
        tcp: Some(tcp),
        retired: Arc::default(),
        shutdown: false,
    };
    let (a, b) = (bind(client), bind(server));
    let retired = Retired([a.retired.clone(), b.retired.clone()]);
    (a, b, retired)
}

impl Drop for Socket {
    fn drop(&mut self) {
        // On premature drop the descriptor closes normally and the missing
        // slot fails the check. Only a successful write shutdown earns a slot.
        if self.shutdown {
            self.retired
                .set(self.tcp.take().unwrap())
                .expect("single socket owner");
        }
    }
}

impl Socket {
    fn inner(&mut self) -> Pin<&mut TcpStream> {
        Pin::new(self.tcp.as_mut().unwrap())
    }
}

impl AsyncRead for Socket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.inner().poll_read(cx, buf)
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.inner().poll_write(cx, buf)
    }

    fn is_write_vectored(&self) -> bool {
        self.tcp.as_ref().unwrap().is_write_vectored()
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        self.inner().poll_write_vectored(cx, bufs)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.inner().poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = self.inner().poll_shutdown(cx);
        self.shutdown = matches!(result, Poll::Ready(Ok(())));
        result
    }
}
