use crate::{
    dispatching::{
        distribution::default_distribution_function, DefaultKey, DpHandlerDescription,
        ShutdownToken,
    },
    error_handlers::{ErrorHandler, LoggingErrorHandler},
    requests::{Request, Requester},
    stop::StopToken,
    types::{Update, UpdateKind},
    update_listeners::{self, UpdateListener},
};

use dptree::di::DependencyMap;
use either::Either;
use futures::{
    future::{self, BoxFuture},
    stream::FuturesUnordered,
    FutureExt as _, Stream, StreamExt as _,
};
use tokio::sync::mpsc;

use std::{
    collections::HashMap,
    fmt::Debug,
    future::Future,
    hash::Hash,
    ops::{ControlFlow, Deref},
    pin::{pin, Pin},
    sync::{
        atomic::{AtomicBool, AtomicU32, Ordering},
        Arc, Mutex, PoisonError,
    },
    task::{Context, Poll},
};

const DEFAULT_WORKER_QUEUE_SIZE: usize = 64;

/// The queue in which a worker of [`Dispatcher`] holds the updates it hasn't
/// handled yet.
///
/// See [`DispatcherBuilder::worker_queue`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerQueue {
    /// At most this many updates. When a worker's queue is full, the
    /// dispatcher waits for a free slot before it takes the next update of any
    /// key.
    ///
    /// ## Panics
    /// Dispatching panics if the size is 0.
    Bounded(usize),
    /// Any number of updates. The dispatcher never waits for a worker.
    Unbounded,
}

/// What happened to the backlog of a worker of [`Dispatcher`].
///
/// See [`DispatcherBuilder::on_worker_backlog`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerBacklog {
    /// The worker's queue grew to this many updates, the threshold.
    Reached(usize),
    /// The worker's queue, which had reached the threshold, is empty again.
    Cleared,
}

/// The builder for [`Dispatcher`].
///
/// See also: ["Dispatching or
/// REPLs?"](../dispatching/index.html#dispatching-or-repls)
pub struct DispatcherBuilder<R, Err, Key> {
    bot: R,
    dependencies: DependencyMap,
    handler: Arc<UpdateHandler<Err>>,
    default_handler: DefaultHandler,
    error_handler: Arc<dyn ErrorHandler<Err> + Send + Sync>,
    ctrlc_handler: bool,
    distribution_f: fn(&Update) -> Option<Key>,
    worker_queue: Option<WorkerQueue>,
    backlog_reporting: Option<BacklogReporting<Key>>,
}

impl<R, Err, Key> DispatcherBuilder<R, Err, Key>
where
    R: Clone + Requester + Clone + Send + Sync + 'static,
    Err: Debug + Send + Sync + 'static,
{
    /// Specifies a handler that will be called for an unhandled update.
    ///
    /// By default, it is a mere [`log::warn`].
    #[must_use]
    pub fn default_handler<H, Fut>(self, handler: H) -> Self
    where
        H: Fn(Arc<Update>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let handler = Arc::new(handler);

        Self {
            default_handler: Arc::new(move |upd| {
                let handler = Arc::clone(&handler);
                Box::pin(handler(upd))
            }),
            ..self
        }
    }

    /// Specifies a handler that will be called on a handler error.
    ///
    /// By default, it is [`LoggingErrorHandler`].
    #[must_use]
    pub fn error_handler(self, handler: Arc<dyn ErrorHandler<Err> + Send + Sync>) -> Self {
        Self { error_handler: handler, ..self }
    }

    /// Specifies dependencies that can be used inside of handlers.
    ///
    /// By default, there is no dependencies.
    #[must_use]
    pub fn dependencies(self, dependencies: DependencyMap) -> Self {
        Self { dependencies, ..self }
    }

    /// Enables the `^C` handler that [`shutdown`]s dispatching.
    ///
    /// [`shutdown`]: ShutdownToken::shutdown
    #[cfg(feature = "ctrlc_handler")]
    #[must_use]
    pub fn enable_ctrlc_handler(self) -> Self {
        Self { ctrlc_handler: true, ..self }
    }

    /// Specifies size of the queue for workers.
    ///
    /// Same as [`worker_queue`] with [`WorkerQueue::Bounded`].
    ///
    /// [`worker_queue`]: DispatcherBuilder::worker_queue
    #[must_use]
    pub fn worker_queue_size(self, size: usize) -> Self {
        self.worker_queue(WorkerQueue::Bounded(size))
    }

    /// Specifies the queue of each worker.
    ///
    /// Updates with the same [distribution key] are handled one at a time, by a
    /// worker of that key, and the queue holds the ones waiting for their turn.
    ///
    /// By default, it depends on the update listener. When the listener has
    /// [backpressure], such as long polling, the queue holds 64 updates: a key
    /// whose updates arrive faster than they are handled then slows down the
    /// requests for new updates. When it hasn't, such as a webhook, the queue
    /// is unbounded. The updates would pile up in memory anyway, in the
    /// listener; a bounded queue only decides that they pile up in front of
    /// the dispatcher, where one slow key holds up the updates of all others.
    ///
    /// [distribution key]: DispatcherBuilder::distribution_function
    /// [backpressure]: UpdateListener::backpressure
    #[must_use]
    pub fn worker_queue(self, queue: WorkerQueue) -> Self {
        Self { worker_queue: Some(queue), ..self }
    }

    /// Specifies `report`, a function told when the queue of a worker grows to
    /// `threshold` updates and when it empties afterwards.
    ///
    /// `report` is given the worker's [distribution key] and a
    /// [`WorkerBacklog`]: [`Reached`] when the queue grows to `threshold`,
    /// then [`Cleared`] once the worker has taken the last update in it. The
    /// two always alternate, and a key is reported again only after it was
    /// cleared. Updates without a key are handled concurrently and are never
    /// reported.
    ///
    /// `report` is called while the worker's queue is locked, either by the
    /// loop that hands updates to the workers or by the worker itself, so it
    /// must return quickly and must not block.
    ///
    /// [`Reached`]: WorkerBacklog::Reached
    /// [`Cleared`]: WorkerBacklog::Cleared
    /// [`distribution_function`] resets it, since it changes the type of the
    /// keys: call this method after it.
    ///
    /// [distribution key]: DispatcherBuilder::distribution_function
    /// [`distribution_function`]: DispatcherBuilder::distribution_function
    #[must_use]
    pub fn on_worker_backlog<F>(self, threshold: usize, report: F) -> Self
    where
        F: Fn(&Key, WorkerBacklog) + Send + Sync + 'static,
        Key: Clone + Send + Sync + 'static,
    {
        let report = Arc::new(report);
        let bind: BindBacklogReport<Key> = Arc::new(move |key: &Key| {
            let report = Arc::clone(&report);
            let key = key.clone();
            Arc::new(move |event| report(&key, event))
        });
        Self { backlog_reporting: Some(BacklogReporting { threshold, bind }), ..self }
    }

    /// Specifies the stack size available to the dispatcher.
    ///
    /// By default, it's 8 * 1024 * 1024 bytes (8 MiB).
    #[must_use]
    #[deprecated(since = "0.15.0", note = "This method is a no-op; you can just remove it.")]
    pub fn stack_size(self, _size: usize) -> Self {
        self
    }

    /// Specifies the distribution function that decides how updates are grouped
    /// before execution.
    ///
    /// ## Update grouping
    ///
    /// When [`Dispatcher`] receives updates, it runs dispatching tree
    /// (handlers) concurrently. This means that multiple updates can be
    /// processed at the same time.
    ///
    /// However, this is not always convenient. For example, if you have global
    /// state, then you may want to process some updates sequentially, to
    /// prevent state inconsistencies.
    ///
    /// This is why `teloxide` allows grouping updates. Updates for which the
    /// distribution function `f` returns the same "distribution key" `K` will
    /// be run in sequence (while still being processed concurrently with the
    /// updates with different distribution keys).
    ///
    /// Updates for which `f` returns `None` will always be processed in
    /// parallel.
    ///
    /// ## Default distribution function
    ///
    /// By default the distribution function is equivalent to `|upd|
    /// upd.chat().map(|chat| chat.id)`, so updates from the same chat will be
    /// processed sequentially.
    ///
    /// This pair nicely with dialogue system, which has state attached to
    /// chats.
    ///
    /// ## Examples
    ///
    /// Grouping updates by user who caused this update to happen:
    ///
    /// ```
    /// use teloxide::{dispatching::Dispatcher, dptree, Bot};
    ///
    /// let bot = Bot::new("TOKEN");
    /// let handler = dptree::entry() /* ... */;
    /// let dp = Dispatcher::builder(bot, handler)
    ///     .distribution_function(|upd| upd.from().map(|user| user.id))
    ///     .build();
    /// # let _: Dispatcher<_, (), _> = dp;
    /// ```
    ///
    /// Not grouping updates at all, always processing updates concurrently:
    ///
    /// ```
    /// use teloxide::{dispatching::Dispatcher, dptree, Bot};
    ///
    /// let bot = Bot::new("TOKEN");
    /// let handler = dptree::entry() /* ... */;
    /// let dp = Dispatcher::builder(bot, handler).distribution_function(|_| None::<()>).build();
    /// # let _: Dispatcher<_, (), _> = dp;
    /// ```
    #[must_use]
    pub fn distribution_function<K>(
        self,
        f: fn(&Update) -> Option<K>,
    ) -> DispatcherBuilder<R, Err, K>
    where
        K: Hash + Eq,
    {
        let Self {
            bot,
            dependencies,
            handler,
            default_handler,
            error_handler,
            ctrlc_handler,
            distribution_f: _,
            worker_queue,
            backlog_reporting: _,
        } = self;

        DispatcherBuilder {
            bot,
            dependencies,
            handler,
            default_handler,
            error_handler,
            ctrlc_handler,
            distribution_f: f,
            worker_queue,
            backlog_reporting: None,
        }
    }

    /// Constructs [`Dispatcher`].
    ///
    /// ## Panics
    /// This function will panic at run-time if [`dptree`] fails to type-check
    /// the provided handler. An appropriate error message will be emitted.
    #[must_use]
    pub fn build(self) -> Dispatcher<R, Err, Key> {
        let Self {
            bot,
            dependencies,
            handler,
            default_handler,
            error_handler,
            distribution_f,
            worker_queue,
            backlog_reporting,
            ctrlc_handler,
        } = self;

        dptree::type_check(
            handler.sig(),
            &dependencies,
            &[
                dptree::Type::of::<R>(),
                dptree::Type::of::<teloxide_core::types::Update>(),
                dptree::Type::of::<teloxide_core::types::Me>(),
            ],
        );

        // If the `ctrlc_handler` feature is not enabled, don't emit a warning.
        let _ = ctrlc_handler;

        let dp = Dispatcher {
            bot,
            dependencies,
            handler,
            default_handler,
            error_handler,
            state: ShutdownToken::new(),
            distribution_f,
            worker_queue,
            backlog_reporting,
            workers: HashMap::new(),
            default_worker: None,
            active_workers: Default::default(),
        };

        #[cfg(feature = "ctrlc_handler")]
        {
            if ctrlc_handler {
                let mut dp = dp;
                dp.setup_ctrlc_handler_inner();
                return dp;
            }
        }

        dp
    }
}

/// The base for update dispatching.
///
/// ## Update grouping
///
/// `Dispatcher` generally processes updates concurrently. However, by default,
/// updates from the same chat are processed sequentially. Learn more about
/// [update grouping].
///
/// See also: ["Dispatching or
/// REPLs?"](../dispatching/index.html#dispatching-or-repls)
///
/// [update grouping]: DispatcherBuilder#update-grouping
pub struct Dispatcher<R, Err, Key> {
    bot: R,
    dependencies: DependencyMap,

    handler: Arc<UpdateHandler<Err>>,
    default_handler: DefaultHandler,

    distribution_f: fn(&Update) -> Option<Key>,
    worker_queue: Option<WorkerQueue>,
    backlog_reporting: Option<BacklogReporting<Key>>,
    active_workers: ActiveWorkers,
    // Tokio TX channel parts associated with chat IDs that consume updates sequentially.
    workers: HashMap<Key, Worker>,
    // The default TX part that consume updates concurrently.
    default_worker: Option<Worker>,

    error_handler: Arc<dyn ErrorHandler<Err> + Send + Sync>,

    state: ShutdownToken,
}

// How many workers are handling an update now, and the most there have been.
#[derive(Clone, Default)]
struct ActiveWorkers {
    current: Arc<AtomicU32>,
    max: Arc<AtomicU32>,
}

struct Worker {
    tx: WorkerSender,
    handle: tokio::task::JoinHandle<()>,
    is_waiting: Arc<AtomicBool>,
    queue: Arc<Mutex<QueueState>>,
    backlog_report: Option<WorkerBacklogReport>,
}

// Shared by the loop that fills a worker's queue and the worker that empties
// it, so that the two always see the same length.
#[derive(Default)]
struct QueueState {
    // Updates sent to the worker that it hasn't taken yet.
    pending: usize,
    // Whether `Reached` was reported and `Cleared` wasn't yet.
    backlogged: bool,
}

struct BacklogReporting<Key> {
    threshold: usize,
    // Gives each worker a report that already knows its key.
    bind: BindBacklogReport<Key>,
}

#[derive(Clone)]
struct WorkerBacklogReport {
    threshold: usize,
    report: BacklogReport,
}

enum WorkerSender {
    Bounded(mpsc::Sender<Update>),
    Unbounded(mpsc::UnboundedSender<Update>),
}

enum WorkerReceiver {
    Bounded(mpsc::Receiver<Update>),
    Unbounded(mpsc::UnboundedReceiver<Update>),
}

// TODO: it is allowed to return message as response on telegram request in
// webhooks, so we can allow this too. See more there: https://core.telegram.org/bots/api#making-requests-when-getting-updates

/// A handler that processes updates from Telegram.
pub type UpdateHandler<Err> = dptree::Handler<'static, Result<(), Err>, DpHandlerDescription>;

type DefaultHandler = Arc<dyn Fn(Arc<Update>) -> BoxFuture<'static, ()> + Send + Sync>;

type BacklogReport = Arc<dyn Fn(WorkerBacklog) + Send + Sync>;

type BindBacklogReport<Key> = Arc<dyn Fn(&Key) -> BacklogReport + Send + Sync>;

impl<R, Err> Dispatcher<R, Err, DefaultKey>
where
    R: Requester + Clone + Send + Sync + 'static,
    Err: Send + Sync + 'static,
{
    /// Constructs a new [`DispatcherBuilder`] with `bot` and `handler`.
    #[must_use]
    pub fn builder(bot: R, handler: UpdateHandler<Err>) -> DispatcherBuilder<R, Err, DefaultKey>
    where
        Err: Debug,
    {
        DispatcherBuilder {
            bot,
            dependencies: DependencyMap::new(),
            handler: Arc::new(handler),
            default_handler: Arc::new(|upd| {
                log::warn!("Unhandled update: {upd:?}");
                Box::pin(async {})
            }),
            error_handler: LoggingErrorHandler::new(),
            ctrlc_handler: false,
            worker_queue: None,
            backlog_reporting: None,
            distribution_f: default_distribution_function,
        }
    }
}

impl<R, Err, Key> Dispatcher<R, Err, Key>
where
    R: Requester + Clone + Send + Sync + 'static,
    Err: Send + Sync + 'static,
    Key: Hash + Eq + Clone + Send,
{
    /// Starts your bot with the default parameters.
    ///
    /// The default parameters are a long polling update listener and log all
    /// errors produced by this listener.
    ///
    /// Each time a handler is invoked, [`Dispatcher`] adds the following
    /// dependencies (in addition to those passed to
    /// [`DispatcherBuilder::dependencies`]):
    ///
    ///  - Your bot passed to [`Dispatcher::builder`];
    ///  - An update from Telegram;
    ///  - [`crate::types::Me`] (can be used in [`HandlerExt::filter_command`]).
    ///
    /// [`HandlerExt::filter_command`]: crate::dispatching::HandlerExt::filter_command
    pub async fn dispatch(&mut self)
    where
        R: Requester + Clone,
        <R as Requester>::GetUpdates: Send,
    {
        let listener = update_listeners::polling_default(self.bot.clone()).await;
        let error_handler =
            LoggingErrorHandler::with_custom_text("An error from the update listener");

        self.dispatch_with_listener(listener, error_handler).await;
    }

    /// Starts your bot with custom `update_listener` and
    /// `update_listener_error_handler`.
    ///
    /// This method adds the same dependencies as [`Dispatcher::dispatch`].
    pub async fn dispatch_with_listener<'a, UListener, Eh>(
        &'a mut self,
        update_listener: UListener,
        update_listener_error_handler: Arc<Eh>,
    ) where
        UListener: UpdateListener + Send + 'a,
        Eh: ErrorHandler<UListener::Err> + Send + Sync + 'a,
        UListener::Err: Debug,
    {
        self.try_dispatch_with_listener(update_listener, update_listener_error_handler)
            .await
            .expect("Couldn't prepare dispatching context")
    }

    /// Same as `dispatch_with_listener` but returns a `Err(_)` instead of
    /// panicking when the initial telegram api call (`get_me`) fails.
    ///
    /// Starts your bot with custom `update_listener` and
    /// `update_listener_error_handler`.
    ///
    /// This method adds the same dependencies as [`Dispatcher::dispatch`].
    pub async fn try_dispatch_with_listener<'a, UListener, Eh>(
        &'a mut self,
        mut update_listener: UListener,
        update_listener_error_handler: Arc<Eh>,
    ) -> Result<(), R::Err>
    where
        UListener: UpdateListener + Send + 'a,
        Eh: ErrorHandler<UListener::Err> + Send + Sync + 'a,
        UListener::Err: Debug,
    {
        // FIXME: there should be a way to check if dependency is already inserted
        let me = self.bot.get_me().send().await?;
        self.dependencies.insert(me);
        self.dependencies.insert(self.bot.clone());

        let description = self.handler.description();
        let allowed_updates = description.allowed_updates();
        log::debug!("hinting allowed updates: {allowed_updates:?}");
        update_listener.hint_allowed_updates(&mut allowed_updates.into_iter());

        let stop_token = Some(update_listener.stop_token());
        self.start_listening(update_listener, update_listener_error_handler, stop_token).await;

        Ok(())
    }

    async fn start_listening<'a, UListener, Eh>(
        &'a mut self,
        mut update_listener: UListener,
        update_listener_error_handler: Arc<Eh>,
        mut stop_token: Option<StopToken>,
    ) where
        UListener: UpdateListener + 'a,
        Eh: ErrorHandler<UListener::Err> + 'a,
        UListener::Err: Debug,
    {
        self.state.start_dispatching();

        let queue = self.worker_queue.unwrap_or(if update_listener.backpressure() {
            WorkerQueue::Bounded(DEFAULT_WORKER_QUEUE_SIZE)
        } else {
            WorkerQueue::Unbounded
        });

        let stream = update_listener.as_stream();
        tokio::pin!(stream);

        loop {
            self.remove_inactive_workers_if_needed().await;

            let res = future::select(stream.next(), pin!(self.state.wait_for_changes()))
                .map(either)
                .await
                .map_either(|l| l.0, |r| r.0);

            match res {
                Either::Left(upd) => match upd {
                    Some(upd) => {
                        self.process_update(upd, &update_listener_error_handler, queue).await
                    }
                    None => break,
                },
                Either::Right(()) => {
                    if self.state.is_shutting_down() {
                        if let Some(token) = stop_token.take() {
                            log::debug!("Start shutting down dispatching...");
                            token.stop();
                        }
                    }
                }
            }
        }

        self.workers
            .drain()
            .map(|(_chat_id, worker)| worker.handle)
            .chain(self.default_worker.take().map(|worker| worker.handle))
            .collect::<FuturesUnordered<_>>()
            .for_each(|res| async {
                res.expect("Failed to wait for a worker.");
            })
            .await;

        self.state.done();
    }

    async fn process_update<LErr, LErrHandler>(
        &mut self,
        update: Result<Update, LErr>,
        err_handler: &Arc<LErrHandler>,
        queue: WorkerQueue,
    ) where
        LErrHandler: ErrorHandler<LErr>,
    {
        match update {
            Ok(upd) => {
                if let UpdateKind::Error(err) = upd.kind {
                    log::error!(
                        "Cannot parse an update.\nError: {err:?}\n\
                            This is a bug in teloxide-core, please open an issue here: \
                            https://github.com/teloxide/teloxide/issues.",
                    );
                    return;
                }

                let worker = match (self.distribution_f)(&upd) {
                    Some(key) => self.workers.entry(key.clone()).or_insert_with(|| {
                        let deps = self.dependencies.clone();
                        let handler = Arc::clone(&self.handler);
                        let default_handler = Arc::clone(&self.default_handler);
                        let error_handler = Arc::clone(&self.error_handler);
                        let backlog_report =
                            self.backlog_reporting.as_ref().map(|reporting| WorkerBacklogReport {
                                threshold: reporting.threshold,
                                report: (reporting.bind)(&key),
                            });

                        spawn_worker(
                            deps,
                            handler,
                            default_handler,
                            error_handler,
                            self.active_workers.clone(),
                            queue,
                            backlog_report,
                        )
                    }),
                    None => self.default_worker.get_or_insert_with(|| {
                        let deps = self.dependencies.clone();
                        let handler = Arc::clone(&self.handler);
                        let default_handler = Arc::clone(&self.default_handler);
                        let error_handler = Arc::clone(&self.error_handler);

                        spawn_default_worker(deps, handler, default_handler, error_handler, queue)
                    }),
                };

                lock(&worker.queue).put(worker.backlog_report.as_ref());
                worker.tx.send(upd).await.expect("TX is dead");
            }
            Err(err) => err_handler.clone().handle_error(err).await,
        }
    }

    async fn remove_inactive_workers_if_needed(&mut self) {
        let workers = self.workers.len();
        let max = self.active_workers.max.load(Ordering::Relaxed) as usize;

        if workers <= max {
            return;
        }

        self.remove_inactive_workers().await;
    }

    #[inline(never)] // Cold function.
    async fn remove_inactive_workers(&mut self) {
        let handles = self
            .workers
            .iter()
            .filter(|(_, worker)| {
                lock(&worker.queue).pending == 0 && worker.is_waiting.load(Ordering::Relaxed)
            })
            .map(|(k, _)| k)
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .map(|key| {
                let Worker { tx, handle, .. } = self.workers.remove(&key).unwrap();

                // Close channel, worker should stop almost immediately
                // (it's been supposedly waiting on the channel)
                drop(tx);

                handle
            });

        for handle in handles {
            // We must wait for worker to stop anyway, even though it should stop
            // immediately. This helps in case if we've checked that the worker
            // is waiting in between it received the update and set the flag.
            let _ = handle.await;
        }
    }

    /// Returns a shutdown token, which can later be used to
    /// [`ShutdownToken::shutdown`].
    pub fn shutdown_token(&self) -> ShutdownToken {
        self.state.clone()
    }
}

impl<R, Err, Key> Dispatcher<R, Err, Key> {
    #[cfg(feature = "ctrlc_handler")]
    fn setup_ctrlc_handler_inner(&mut self) {
        let token = self.state.clone();
        tokio::spawn(async move {
            loop {
                tokio::signal::ctrl_c().await.expect("Failed to listen for ^C");

                match token.shutdown() {
                    Ok(f) => {
                        log::info!("^C received, trying to shutdown the dispatcher...");
                        f.await;
                        log::info!("dispatcher is shutdown...");
                    }
                    Err(_) => {
                        log::info!("^C received, the dispatcher isn't running, ignoring the signal")
                    }
                }
            }
        });
    }
}

fn spawn_worker<Err>(
    deps: DependencyMap,
    handler: Arc<UpdateHandler<Err>>,
    default_handler: DefaultHandler,
    error_handler: Arc<dyn ErrorHandler<Err> + Send + Sync>,
    active_workers: ActiveWorkers,
    queue: WorkerQueue,
    backlog_report: Option<WorkerBacklogReport>,
) -> Worker
where
    Err: Send + Sync + 'static,
{
    let (tx, mut rx) = worker_channel(queue);
    let is_waiting = Arc::new(AtomicBool::new(true));
    let is_waiting_local = Arc::clone(&is_waiting);
    let queue = Arc::new(Mutex::new(QueueState::default()));
    let queue_local = Arc::clone(&queue);
    let backlog_report_local = backlog_report.clone();

    let deps = Arc::new(deps);

    let handle = tokio::spawn(async move {
        while let Some(update) = rx.next().await {
            is_waiting_local.store(false, Ordering::Relaxed);
            lock(&queue_local).take(backlog_report_local.as_ref());
            {
                let current = active_workers.current.fetch_add(1, Ordering::Relaxed) + 1;
                active_workers.max.fetch_max(current, Ordering::Relaxed);
            }

            let deps = Arc::clone(&deps);
            let handler = Arc::clone(&handler);
            let default_handler = Arc::clone(&default_handler);
            let error_handler = Arc::clone(&error_handler);

            handle_update(update, deps, handler, default_handler, error_handler).await;

            active_workers.current.fetch_sub(1, Ordering::Relaxed);
            is_waiting_local.store(true, Ordering::Relaxed);
        }
    });

    Worker { tx, handle, is_waiting, queue, backlog_report }
}

fn spawn_default_worker<Err>(
    deps: DependencyMap,
    handler: Arc<UpdateHandler<Err>>,
    default_handler: DefaultHandler,
    error_handler: Arc<dyn ErrorHandler<Err> + Send + Sync>,
    queue: WorkerQueue,
) -> Worker
where
    Err: Send + Sync + 'static,
{
    let (tx, rx) = worker_channel(queue);
    let queue = Arc::new(Mutex::new(QueueState::default()));
    let queue_local = Arc::clone(&queue);

    let deps = Arc::new(deps);

    let handle = tokio::spawn(rx.for_each_concurrent(None, move |update| {
        lock(&queue_local).take(None);
        let deps = Arc::clone(&deps);
        let handler = Arc::clone(&handler);
        let default_handler = Arc::clone(&default_handler);
        let error_handler = Arc::clone(&error_handler);

        handle_update(update, deps, handler, default_handler, error_handler)
    }));

    Worker { tx, handle, is_waiting: Arc::new(AtomicBool::new(true)), queue, backlog_report: None }
}

impl QueueState {
    fn put(&mut self, backlog_report: Option<&WorkerBacklogReport>) {
        self.pending += 1;
        if let Some(WorkerBacklogReport { threshold, report }) = backlog_report {
            if self.pending == *threshold && !self.backlogged {
                self.backlogged = true;
                report(WorkerBacklog::Reached(self.pending));
            }
        }
    }

    fn take(&mut self, backlog_report: Option<&WorkerBacklogReport>) {
        self.pending -= 1;
        if self.pending == 0 && self.backlogged {
            self.backlogged = false;
            if let Some(WorkerBacklogReport { report, .. }) = backlog_report {
                report(WorkerBacklog::Cleared);
            }
        }
    }
}

// A panic in a backlog report leaves the state consistent, so the lock is
// taken even when poisoned.
fn lock(queue: &Mutex<QueueState>) -> std::sync::MutexGuard<'_, QueueState> {
    queue.lock().unwrap_or_else(PoisonError::into_inner)
}

fn worker_channel(queue: WorkerQueue) -> (WorkerSender, WorkerReceiver) {
    match queue {
        WorkerQueue::Bounded(size) => {
            let (tx, rx) = mpsc::channel(size);
            (WorkerSender::Bounded(tx), WorkerReceiver::Bounded(rx))
        }
        WorkerQueue::Unbounded => {
            let (tx, rx) = mpsc::unbounded_channel();
            (WorkerSender::Unbounded(tx), WorkerReceiver::Unbounded(rx))
        }
    }
}

impl WorkerSender {
    async fn send(&self, update: Update) -> Result<(), Update> {
        match self {
            Self::Bounded(tx) => tx.send(update).await.map_err(|e| e.0),
            Self::Unbounded(tx) => tx.send(update).map_err(|e| e.0),
        }
    }
}

impl Stream for WorkerReceiver {
    type Item = Update;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Update>> {
        match self.get_mut() {
            Self::Bounded(rx) => rx.poll_recv(cx),
            Self::Unbounded(rx) => rx.poll_recv(cx),
        }
    }
}

async fn handle_update<Err>(
    update: Update,
    deps: Arc<DependencyMap>,
    handler: Arc<UpdateHandler<Err>>,
    default_handler: DefaultHandler,
    error_handler: Arc<dyn ErrorHandler<Err> + Send + Sync>,
) where
    Err: Send + Sync + 'static,
{
    let mut deps = deps.deref().clone();
    deps.insert(update);

    match handler.dispatch(deps).await {
        ControlFlow::Break(Ok(())) => {}
        ControlFlow::Break(Err(err)) => error_handler.clone().handle_error(err).await,
        ControlFlow::Continue(deps) => {
            let update = deps.get();
            (default_handler)(update).await;
        }
    }
}

fn either<L, R>(x: future::Either<L, R>) -> Either<L, R> {
    match x {
        future::Either::Left(l) => Either::Left(l),
        future::Either::Right(r) => Either::Right(r),
    }
}
#[cfg(test)]
mod tests {
    use std::{
        convert::{identity, Infallible},
        time::Duration,
    };

    use teloxide_core::Bot;
    use tokio::{sync::RwLock, time::error::Elapsed};
    use tokio_stream::wrappers::UnboundedReceiverStream;

    use super::*;
    use crate::{stop::mk_stop_token, update_listeners::StatefulListener};

    #[tokio::test]
    async fn test_tokio_spawn() {
        tokio::spawn(async {
            // Just check that this code compiles.
            if false {
                Dispatcher::<_, Infallible, _>::builder(Bot::new(""), dptree::entry())
                    .build()
                    .dispatch()
                    .await;
            }
        })
        .await
        .unwrap();
    }

    const BLOCKED: i64 = 1;
    const OTHER: i64 = 2;
    const MORE_THAN_A_QUEUE: i32 = 100;
    const A_WHILE: Duration = Duration::from_millis(300);

    #[tokio::test]
    async fn without_backpressure_a_blocked_key_holds_back_only_itself() {
        let mut harness = start(false, identity);
        let guard = Arc::clone(&harness.gate).write_owned().await;

        harness.send_to_blocked_then_others(MORE_THAN_A_QUEUE);
        let others = [harness.next().await, harness.next().await];
        assert!(others.contains(&(Some(OTHER), 1)), "{others:?}");
        assert!(others.contains(&(None, 0)), "{others:?}");

        drop(guard);
        let blocked = harness.take(MORE_THAN_A_QUEUE).await;
        assert_eq!(blocked, in_order(MORE_THAN_A_QUEUE));
        harness.finish().await;
    }

    #[tokio::test]
    async fn with_backpressure_a_full_queue_holds_back_every_key() {
        let mut harness = start(true, identity);
        a_full_queue_holds_back_every_key(&mut harness).await;
    }

    #[tokio::test]
    async fn an_explicit_queue_overrides_the_listener() {
        let mut harness =
            start(false, |builder| builder.worker_queue_size(DEFAULT_WORKER_QUEUE_SIZE));
        a_full_queue_holds_back_every_key(&mut harness).await;
    }

    async fn a_full_queue_holds_back_every_key(harness: &mut Harness) {
        let guard = Arc::clone(&harness.gate).write_owned().await;

        harness.send_to_blocked_then_others(MORE_THAN_A_QUEUE);
        let while_blocked = tokio::time::timeout(A_WHILE, harness.handled.recv()).await;
        assert!(matches!(while_blocked, Err(Elapsed { .. })), "{while_blocked:?}");

        drop(guard);
        let handled = harness.take(MORE_THAN_A_QUEUE + 2).await;
        let blocked: Vec<_> =
            handled.iter().filter(|(chat, _)| *chat == Some(BLOCKED)).copied().collect();
        assert_eq!(blocked, in_order(MORE_THAN_A_QUEUE));
        assert!(handled.contains(&(Some(OTHER), 1)), "{handled:?}");
        assert!(handled.contains(&(None, 0)), "{handled:?}");
    }

    #[tokio::test]
    async fn idle_workers_are_collected_and_busy_ones_are_not() {
        for queue in [WorkerQueue::Bounded(DEFAULT_WORKER_QUEUE_SIZE), WorkerQueue::Unbounded] {
            let (mut dispatcher, gate, mut handled) = dispatcher(identity);
            let errors = LoggingErrorHandler::new();

            dispatcher.process_update(Ok::<_, Infallible>(message(OTHER, 1)), &errors, queue).await;
            next(&mut handled).await;
            wait_until_idle(&dispatcher, OTHER).await;

            let guard = Arc::clone(&gate).write_owned().await;
            dispatcher
                .process_update(Ok::<_, Infallible>(message(BLOCKED, 1)), &errors, queue)
                .await;
            dispatcher
                .process_update(Ok::<_, Infallible>(message(BLOCKED, 2)), &errors, queue)
                .await;

            dispatcher.remove_inactive_workers().await;
            assert!(dispatcher.workers.contains_key(&key_of(BLOCKED)), "{queue:?}");
            assert!(!dispatcher.workers.contains_key(&key_of(OTHER)), "{queue:?}");

            drop(guard);
            next(&mut handled).await;
            next(&mut handled).await;
            wait_until_idle(&dispatcher, BLOCKED).await;
            dispatcher.remove_inactive_workers().await;
            assert!(dispatcher.workers.is_empty(), "{queue:?}");
        }
    }

    #[tokio::test]
    async fn a_backlog_is_reported_when_reached_and_when_cleared() {
        let reports = Arc::new(Mutex::new(Vec::new()));
        let reported = Arc::clone(&reports);
        let mut harness = start(false, move |builder| {
            builder.on_worker_backlog(10, move |key: &DefaultKey, event| {
                reported.lock().unwrap().push((key.clone(), event));
            })
        });
        let guard = Arc::clone(&harness.gate).write_owned().await;

        harness.send_to_blocked_then_others(30);
        harness.next().await;
        harness.next().await;
        let reports_while_blocked = reports.lock().unwrap().clone();
        assert_eq!(reports_while_blocked, vec![(key_of(BLOCKED), WorkerBacklog::Reached(10))]);

        drop(guard);
        harness.take(30).await;
        let reports_after = reports.lock().unwrap().clone();
        assert_eq!(
            reports_after,
            vec![
                (key_of(BLOCKED), WorkerBacklog::Reached(10)),
                (key_of(BLOCKED), WorkerBacklog::Cleared)
            ]
        );
        harness.finish().await;
    }

    type Handled = (Option<i64>, i32);

    struct Harness {
        updates: mpsc::UnboundedSender<Update>,
        handled: mpsc::UnboundedReceiver<Handled>,
        gate: Arc<RwLock<()>>,
        dispatching: tokio::task::JoinHandle<()>,
    }

    impl Harness {
        fn send_to_blocked_then_others(&self, count: i32) {
            (1..=count)
                .map(|id| message(BLOCKED, id))
                .chain([message(OTHER, 1), inline_query()])
                .for_each(|update| self.updates.send(update).unwrap());
        }

        async fn next(&mut self) -> Handled {
            next(&mut self.handled).await
        }

        async fn take(&mut self, count: i32) -> Vec<Handled> {
            let mut taken = Vec::new();
            for _ in 0..count {
                taken.push(self.next().await);
            }
            taken
        }

        async fn finish(self) {
            drop(self.updates);
            self.dispatching.await.unwrap();
        }
    }
    fn start(backpressure: bool, configure: impl FnOnce(Builder) -> Builder) -> Harness {
        let (mut dispatcher, gate, handled) = dispatcher(configure);
        let (updates, rx) = mpsc::unbounded_channel();
        let (stop_token, _) = mk_stop_token();
        let stream =
            UnboundedReceiverStream::new(rx).map(Ok as fn(Update) -> Result<Update, Infallible>);
        let listener =
            StatefulListener::new((stream, stop_token), first, |state: &mut (_, StopToken)| {
                state.1.clone()
            });
        let listener = if backpressure { listener } else { listener.without_backpressure() };
        let dispatching = tokio::spawn(async move {
            dispatcher.start_listening(listener, LoggingErrorHandler::new(), None).await;
        });
        Harness { updates, handled, gate, dispatching }
    }

    type Builder = DispatcherBuilder<Bot, Infallible, DefaultKey>;
    type TestDispatcher = Dispatcher<Bot, Infallible, DefaultKey>;

    fn dispatcher(
        configure: impl FnOnce(Builder) -> Builder,
    ) -> (TestDispatcher, Arc<RwLock<()>>, mpsc::UnboundedReceiver<Handled>) {
        let gate = Arc::new(RwLock::new(()));
        let (log, handled) = mpsc::unbounded_channel::<Handled>();
        let builder = Dispatcher::builder(Bot::new(""), handler())
            .dependencies(dptree::deps![Arc::clone(&gate), log]);
        (configure(builder).build(), gate, handled)
    }

    /// Records every update it handles, after waiting for the gate if the
    /// update belongs to the blocked chat.
    fn handler() -> UpdateHandler<Infallible> {
        dptree::endpoint(
            |update: Update, gate: Arc<RwLock<()>>, log: mpsc::UnboundedSender<Handled>| async move {
                let chat = update.chat().map(|chat| chat.id.0);
                if chat == Some(BLOCKED) {
                    drop(gate.read().await);
                }
                let id = match &update.kind {
                    UpdateKind::Message(message) => message.id.0,
                    _ => 0,
                };
                log.send((chat, id)).unwrap();
                Ok(())
            },
        )
    }

    async fn next(handled: &mut mpsc::UnboundedReceiver<Handled>) -> Handled {
        tokio::time::timeout(Duration::from_secs(5), handled.recv())
            .await
            .expect("no update was handled in time")
            .expect("the handler is gone")
    }

    async fn wait_until_idle(dispatcher: &TestDispatcher, chat: i64) {
        let worker = &dispatcher.workers[&key_of(chat)];
        tokio::time::timeout(Duration::from_secs(5), async {
            while !worker.is_waiting.load(Ordering::Relaxed) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the worker didn't become idle in time");
    }

    fn in_order(count: i32) -> Vec<Handled> {
        (1..=count).map(|id| (Some(BLOCKED), id)).collect()
    }

    fn key_of(chat: i64) -> DefaultKey {
        default_distribution_function(&message(chat, 1)).unwrap()
    }

    fn first<A, B>(state: &mut (A, B)) -> &mut A {
        &mut state.0
    }

    fn message(chat: i64, id: i32) -> Update {
        parse(&format!(
            r#"{{"update_id": 1, "message": {{"message_id": {id}, "date": 0,
                "chat": {{"id": {chat}, "type": "private", "first_name": "Tester"}},
                "from": {{"id": {chat}, "is_bot": false, "first_name": "Tester"}},
                "text": "hi"}}}}"#
        ))
    }

    fn inline_query() -> Update {
        parse(
            r#"{"update_id": 1, "inline_query": {"id": "1", "query": "", "offset": "",
                "from": {"id": 3, "is_bot": false, "first_name": "Tester"}}}"#,
        )
    }

    fn parse(json: &str) -> Update {
        let update: Update = serde_json::from_str(json).unwrap();
        assert!(!matches!(update.kind, UpdateKind::Error(_)), "{:?}", update.kind);
        update
    }
}
