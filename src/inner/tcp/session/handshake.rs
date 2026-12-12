use crate::tcp::{TcpHandshakeCallback, TcpHandshakeIo};
use crate::Result;
use std::future::Future;
use std::pin::Pin;

type HandshakeFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;
pub(crate) type Handshake =
    dyn for<'a> Fn(&'a mut TcpHandshakeIo) -> HandshakeFuture<'a> + Send + Sync;

impl<'a, F, Fut> TcpHandshakeCallback<'a> for F
where
    F: Clone + FnOnce(&'a mut TcpHandshakeIo) -> Fut,
    Fut: Future<Output = Result<()>> + Send + 'a,
{
    fn handshake(&self, io: &'a mut TcpHandshakeIo) -> HandshakeFuture<'a> {
        Box::pin(self.clone()(io))
    }
}
