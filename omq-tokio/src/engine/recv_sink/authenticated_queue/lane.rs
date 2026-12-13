//! Metadata ring with cancel-safe admission and batched capacity returns.

use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;
use tokio::sync::{Semaphore, SemaphorePermit, TryAcquireError, mpsc};

use super::AuthenticatedRecvItem;
use crate::engine::{RingDrain, StateSignal};

struct Producer {
    ring: Mutex<yring::Producer<AuthenticatedRecvItem>>,
    credit: Arc<Semaphore>,
    signal: Arc<dyn Fn() + Send + Sync>,
    space: Arc<StateSignal>,
    waiting: Arc<AtomicBool>,
}

#[derive(Clone)]
pub(crate) struct Sender(Arc<Producer>);

pub(crate) struct Permit<'a> {
    sender: &'a Sender,
    credit: SemaphorePermit<'a>,
}

impl Permit<'_> {
    pub(crate) fn send(self, item: AuthenticatedRecvItem) {
        let mut producer = self.sender.0.ring.lock();
        if producer.is_consumer_dropped() {
            return;
        }
        // A permit accounts for one published, reserved or unreleased slot.
        // Only the consumer releases slots, before returning their permits.
        assert!(producer.push(item).is_ok(), "reserved metadata ring slot");
        self.credit.forget();
        if let yring::FlushResult::Flushed {
            was_empty: true, ..
        } = producer.flush_and_check()
        {
            (self.sender.0.signal)();
        }
    }
}

impl Sender {
    pub(crate) fn is_closed(&self) -> bool {
        self.0.credit.is_closed()
    }

    pub(crate) fn capacity(&self) -> usize {
        let available = self.0.credit.available_permits();
        if available == 0 {
            // Register before rechecking so a concurrent capacity return cannot
            // leave a direct producer asleep with space available.
            self.0.waiting.store(true, Ordering::Release);
            return self.0.credit.available_permits();
        }
        available
    }

    pub(crate) fn space(&self) -> Arc<StateSignal> {
        self.0.space.clone()
    }

    pub(crate) async fn reserve(&self) -> Result<Permit<'_>, mpsc::error::SendError<()>> {
        let credit = self
            .0
            .credit
            .acquire()
            .await
            .map_err(|_| mpsc::error::SendError(()))?;
        Ok(Permit {
            sender: self,
            credit,
        })
    }

    pub(crate) fn try_send(
        &self,
        item: AuthenticatedRecvItem,
    ) -> Result<(), mpsc::error::TrySendError<AuthenticatedRecvItem>> {
        let credit = match self.0.credit.try_acquire() {
            Ok(credit) => credit,
            Err(TryAcquireError::Closed) => return Err(mpsc::error::TrySendError::Closed(item)),
            Err(TryAcquireError::NoPermits) => return Err(mpsc::error::TrySendError::Full(item)),
        };
        Permit {
            sender: self,
            credit,
        }
        .send(item);
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Receiver {
    ring: yring::Consumer<AuthenticatedRecvItem>,
    producer: Weak<Producer>,
    drain: RingDrain,
    credit: Arc<Semaphore>,
    space: Arc<StateSignal>,
    waiting: Arc<AtomicBool>,
}

impl Receiver {
    pub(super) fn is_closed(&self) -> bool {
        self.producer.strong_count() == 0
    }

    pub(super) fn is_empty(&self) -> bool {
        self.ring.is_empty()
    }

    pub(super) fn try_recv(&mut self) -> Result<AuthenticatedRecvItem, mpsc::error::TryRecvError> {
        let before = self.drain.popped;
        let (item, _) = self.drain.pop(&mut self.ring);
        let released = before + usize::from(item.is_some()) - self.drain.popped;
        if released > 0 {
            self.credit.add_permits(released);
            if self.waiting.swap(false, Ordering::AcqRel) {
                self.space.notify_changed();
            }
        }
        item.ok_or_else(|| {
            if self.is_closed() {
                mpsc::error::TryRecvError::Disconnected
            } else {
                mpsc::error::TryRecvError::Empty
            }
        })
    }
}

impl Drop for Receiver {
    fn drop(&mut self) {
        self.credit.close();
        self.space.notify_changed();
    }
}

pub(super) fn channel(capacity: usize, signal: Arc<dyn Fn() + Send + Sync>) -> (Sender, Receiver) {
    let (producer, consumer) = crate::engine::queue_ring(capacity);
    let credit = Arc::new(Semaphore::new(capacity));
    let space = Arc::new(StateSignal::new());
    let waiting = Arc::new(AtomicBool::new(false));
    let producer = Arc::new(Producer {
        ring: Mutex::new(producer),
        credit: credit.clone(),
        signal,
        space: space.clone(),
        waiting: waiting.clone(),
    });
    let receiver = Receiver {
        ring: consumer,
        producer: Arc::downgrade(&producer),
        drain: RingDrain::default(),
        credit,
        space,
        waiting,
    };
    (Sender(producer), receiver)
}
