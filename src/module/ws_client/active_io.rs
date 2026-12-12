use crate::error::NetError;
use crate::module::ws_client::io_diagnostics::{CloseHandshake, CloseInitiator};
use crate::module::ws_client::write::control_message::ControlMessage;
use crate::ws::CloseFrame;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// 当前连接代次正在运行的 WebSocket I/O 资源。
///
/// worker 在握手成功后为该代连接创建一对读写任务。停止连接时会先按需通过控制通道
/// 请求写任务发送关闭帧，再取消并中止两个任务；代次不匹配的旧资源只会被直接终止。
pub(super) struct ActiveIo {
    pub(super) handshake: Arc<CloseHandshake>,
    /// 创建这些资源时的连接代次，用于避免旧连接影响当前连接。
    pub(super) generation: u64,
    /// 由读写任务共享的取消令牌，用于协同停止本代 I/O。
    pub(super) cancel: CancellationToken,
    /// 发往写任务的控制消息通道。
    ///
    /// 读任务用它回复 Pong，worker 用它请求发送 Close 并等待写侧确认。
    pub(super) control_tx: mpsc::Sender<ControlMessage>,
    /// 本代 WebSocket 读任务的句柄。
    pub(super) read_handle: JoinHandle<()>,
    /// 本代 WebSocket 写任务的句柄。
    pub(super) write_handle: JoinHandle<()>,
}

impl ActiveIo {
    pub(super) async fn close_handshake(
        &self,
        frame: Option<CloseFrame>,
        deadline: Instant,
    ) -> Result<(), NetError> {
        let handshake = &self.handshake;
        if handshake.initiator.get_or_init(|| CloseInitiator::Local) == &CloseInitiator::Local {
            let write_close = async {
                let (reply, written) = oneshot::channel();
                self.control_tx
                    .send(ControlMessage::CloseWith {
                        frame,
                        deadline,
                        reply,
                    })
                    .await
                    .map_err(|_| handshake.writer_gone())?;
                written.await.map_err(|_| handshake.writer_gone())?
            };
            tokio::select! {
                biased;
                result = handshake.result() => return result,
                result = write_close => result?,
            }
            handshake.local_flushed.cancel();
        }
        // A peer-initiated close already owns its automatic reply. In that
        // race the read result includes the acknowledgement of its flush.
        handshake.result().await
    }
}
