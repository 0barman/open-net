use crate::error::{ErrorKind, ErrorStage};
use crate::{NetError, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use tokio::sync::mpsc;

type Message = (u64, Vec<u8>);

#[derive(Clone)]
pub(super) struct InboxSender {
    messages: mpsc::Sender<Message>,
    budget: Option<(usize, Arc<AtomicUsize>)>,
}

pub(super) struct InboxReceiver {
    messages: mpsc::Receiver<Message>,
    remaining: Option<Arc<AtomicUsize>>,
}

pub(super) fn channel(frames: usize, bytes: Option<usize>) -> (InboxSender, InboxReceiver) {
    let (sender, receiver) = mpsc::channel(frames);
    let budget = bytes.map(|limit| (limit, Arc::new(AtomicUsize::new(limit))));
    let remaining = budget.as_ref().map(|(_, remaining)| Arc::clone(remaining));
    (
        InboxSender {
            messages: sender,
            budget,
        },
        InboxReceiver {
            messages: receiver,
            remaining,
        },
    )
}

impl InboxSender {
    pub(super) fn try_send(&self, generation: u64, frame: Vec<u8>) -> Result<()> {
        let size = frame.len();
        if self.budget.as_ref().is_some_and(|(limit, _)| size > *limit) {
            return Err(NetError::from(ErrorKind::ItemTooLarge).with_stage(ErrorStage::Receive));
        }
        let slot = self.messages.try_reserve().map_err(|error| {
            let kind = match error {
                mpsc::error::TrySendError::Full(_) => ErrorKind::QueueFull,
                mpsc::error::TrySendError::Closed(_) => ErrorKind::Closed,
            };
            NetError::from(kind).with_stage(ErrorStage::Receive)
        })?;
        if let Some((_, remaining)) = &self.budget {
            remaining
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |available| {
                    available.checked_sub(size)
                })
                .map_err(|_| {
                    NetError::from(ErrorKind::QueueFull).with_stage(ErrorStage::Receive)
                })?;
        }
        // The channel slot has already been reserved, so publishing cannot fail
        // after charging the byte budget.
        slot.send((generation, frame));
        Ok(())
    }
}

impl InboxReceiver {
    pub(super) async fn recv(&mut self) -> Option<Message> {
        let message = self.messages.recv().await?;
        if let Some(remaining) = &self.remaining {
            remaining.fetch_add(message.1.len(), Ordering::Relaxed);
        }
        Some(message)
    }
}
