//! Background downloads on Apple platforms: one background NSURLSession per
//! identifier, owned by `nsurlsessiond`, which keeps transferring while the
//! app is suspended or gone and hands the results to whichever launch of
//! the app next creates a session with the same identifier.
//!
//! Each task carries its job in `taskDescription`, which survives relaunch.
//! Resume data from a failed task is kept on disk per job and used when the
//! job is enqueued again.
//!
//! A task's networks are fixed by its request, so a job is let onto more of
//! them by cancelling its task and resuming it with a changed request.

use std::collections::{HashMap, HashSet};
use std::ffi::c_void;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use block2::{DynBlock, RcBlock};
use http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use objc2::rc::{Retained, autoreleasepool};
use objc2::runtime::{AnyObject, ProtocolObject};
use objc2::{AllocAnyThread, DefinedClass, Message, define_class, msg_send};
use objc2_foundation::{
    NSArray, NSData, NSError, NSHTTPURLResponse, NSMutableArray, NSMutableCopying,
    NSMutableDictionary, NSMutableURLRequest, NSNumber, NSObject, NSObjectProtocol,
    NSPropertyListFormat, NSPropertyListMutabilityOptions, NSPropertyListSerialization, NSString,
    NSURL, NSURLRequest, NSURLResponse, NSURLSession, NSURLSessionConfiguration,
    NSURLSessionDelegate, NSURLSessionDownloadDelegate, NSURLSessionDownloadTask,
    NSURLSessionDownloadTaskResumeData, NSURLSessionTask, NSURLSessionTaskDelegate,
    NSURLSessionTaskState,
};
use serde::{Deserialize, Serialize};
use tokio::sync::oneshot;
use url::Url;

use crate::background::{
    BackgroundHandler, BackgroundJob, FinishedDownload, JobNetwork, JobState, JobStatus,
};
use crate::client::download::DownloadResponse;
use crate::{Error, Result};

/// Session identifier for `Client::download_background` without one.
const DEFAULT_IDENTIFIER: &str = "frakt.background";

/// Job id prefix for `Client::download_background`, whose results only the
/// awaiting future can use.
const CLIENT_JOB_PREFIX: &str = "frakt-client-";

/// What `taskDescription` holds for a task.
#[derive(Serialize, Deserialize)]
struct Descriptor {
    job: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    destination: Option<PathBuf>,
}

fn descriptor(task: &NSURLSessionTask) -> Option<Descriptor> {
    let description = task.taskDescription()?;
    serde_json::from_str(&description.to_string()).ok()
}

type ProgressCallback = Box<dyn Fn(u64, Option<u64>) + Send + Sync>;

/// A `Client::download_background` call waiting for its job.
struct Waiter {
    destination: PathBuf,
    progress: Option<ProgressCallback>,
    error_for_status: bool,
    outcome: Option<Result<DownloadResponse>>,
    done: Option<oneshot::Sender<Result<DownloadResponse>>>,
}

/// State shared by a session's delegate and its owners.
struct SessionState {
    handler: Mutex<Option<Arc<dyn BackgroundHandler>>>,
    waiters: Mutex<HashMap<String, Waiter>>,
    /// Pending tasks by job id, found at startup or enqueued since.
    tasks: Mutex<HashMap<String, Retained<NSURLSessionTask>>>,
    /// Jobs cancelled through `cancel`, whose completion is not reported.
    cancelled: Mutex<HashSet<String>>,
    /// Error statuses seen in didFinishDownloadingToURL, by task identifier,
    /// reported when the task completes.
    error_statuses: Mutex<HashMap<usize, StatusCode>>,
    resume_dir: PathBuf,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl SessionState {
    fn handler(&self) -> Option<Arc<dyn BackgroundHandler>> {
        lock(&self.handler).clone()
    }

    fn job_path(&self, job: &str, kind: &str) -> PathBuf {
        let name: String = job.bytes().map(|b| format!("{:02x}", b)).collect();
        self.resume_dir.join(format!("{}.{}", name, kind))
    }

    fn resume_path(&self, job: &str) -> PathBuf {
        self.job_path(job, "resume")
    }

    /// A file there means the job's task was cancelled only to be started
    /// again for any network. It is on disk because the task's completion
    /// may reach a later launch than the one that cancelled it.
    fn widening_path(&self, job: &str) -> PathBuf {
        self.job_path(job, "any-network")
    }

    fn save_resume_data(&self, job: &str, data: &[u8]) -> bool {
        std::fs::create_dir_all(&self.resume_dir).is_ok()
            && std::fs::write(self.resume_path(job), data).is_ok()
    }

    fn take_resume_data(&self, job: &str) -> Option<Vec<u8>> {
        let path = self.resume_path(job);
        let data = std::fs::read(&path).ok()?;
        let _ = std::fs::remove_file(path);
        Some(data)
    }

    fn drop_resume_data(&self, job: &str) {
        let _ = std::fs::remove_file(self.resume_path(job));
    }

    fn begin_widening(&self, job: &str) -> std::io::Result<()> {
        std::fs::create_dir_all(&self.resume_dir)?;
        std::fs::write(self.widening_path(job), [])
    }

    /// Whether the job was being widened, which it then no longer is.
    fn end_widening(&self, job: &str) -> bool {
        std::fs::remove_file(self.widening_path(job)).is_ok()
    }
}

/// A completion handler from the app delegate.
struct CompletionHandler(RcBlock<dyn Fn()>);

// SAFETY: the block is called once, on the main queue, as UIKit requires;
// moving it to another thread before that only moves the reference.
unsafe impl Send for CompletionHandler {}

/// Completion handlers handed over before their session finished its
/// events, and sessions that finished before their handler arrived.
struct Completions {
    handlers: HashMap<String, CompletionHandler>,
    finished_early: HashSet<String>,
}

static COMPLETIONS: LazyLock<Mutex<Completions>> = LazyLock::new(|| {
    Mutex::new(Completions {
        handlers: HashMap::new(),
        finished_early: HashSet::new(),
    })
});

unsafe extern "C" {
    static _dispatch_main_q: c_void;
    fn dispatch_async_f(
        queue: *const c_void,
        context: *mut c_void,
        work: extern "C" fn(*mut c_void),
    );
}

extern "C" fn call_completion_handler(context: *mut c_void) {
    let handler = unsafe { Box::from_raw(context as *mut CompletionHandler) };
    handler.0.call(());
}

fn call_on_main_queue(handler: CompletionHandler) {
    let context = Box::into_raw(Box::new(handler)) as *mut c_void;
    unsafe {
        dispatch_async_f(
            &raw const _dispatch_main_q,
            context,
            call_completion_handler,
        )
    };
}

pub(crate) fn handle_events_for_background_session(
    identifier: &str,
    completion_handler: &DynBlock<dyn Fn()>,
) {
    let handler = CompletionHandler(completion_handler.copy());
    let mut completions = lock(&COMPLETIONS);
    if completions.finished_early.remove(identifier) {
        drop(completions);
        call_on_main_queue(handler);
    } else {
        completions.handlers.insert(identifier.to_string(), handler);
    }
}

fn session_finished_events(identifier: &str) {
    let mut completions = lock(&COMPLETIONS);
    match completions.handlers.remove(identifier) {
        Some(handler) => {
            drop(completions);
            call_on_main_queue(handler);
        }
        None => {
            completions.finished_early.insert(identifier.to_string());
        }
    }
}

/// Instance variables for the BackgroundDelegate
pub struct BackgroundDelegateIvars {
    identifier: String,
    state: Arc<SessionState>,
}

define_class!(
    /// The delegate of one background session.
    #[unsafe(super = NSObject)]
    #[ivars = BackgroundDelegateIvars]
    pub struct BackgroundDelegate;

    unsafe impl NSObjectProtocol for BackgroundDelegate {}

    unsafe impl NSURLSessionDelegate for BackgroundDelegate {
        #[unsafe(method(URLSessionDidFinishEventsForBackgroundURLSession:))]
        fn URLSessionDidFinishEventsForBackgroundURLSession(&self, _session: &NSURLSession) {
            session_finished_events(&self.ivars().identifier);
        }
    }

    unsafe impl NSURLSessionTaskDelegate for BackgroundDelegate {
        #[unsafe(method(URLSession:task:didCompleteWithError:))]
        fn URLSession_task_didCompleteWithError(
            &self,
            session: &NSURLSession,
            task: &NSURLSessionTask,
            error: Option<&NSError>,
        ) {
            if let Some(descriptor) = descriptor(task) {
                self.completed(session, task, &descriptor.job, error);
            }
        }
    }

    unsafe impl NSURLSessionDownloadDelegate for BackgroundDelegate {
        #[unsafe(method(URLSession:downloadTask:didFinishDownloadingToURL:))]
        fn URLSession_downloadTask_didFinishDownloadingToURL(
            &self,
            _session: &NSURLSession,
            download_task: &NSURLSessionDownloadTask,
            location: &NSURL,
        ) {
            let (Some(descriptor), Some(path)) = (descriptor(download_task), location.path())
            else {
                return;
            };
            self.downloaded(download_task, &descriptor, Path::new(&path.to_string()));
        }

        #[unsafe(method(URLSession:downloadTask:didWriteData:totalBytesWritten:totalBytesExpectedToWrite:))]
        fn URLSession_downloadTask_didWriteData_totalBytesWritten_totalBytesExpectedToWrite(
            &self,
            _session: &NSURLSession,
            download_task: &NSURLSessionDownloadTask,
            _bytes_written: i64,
            total_bytes_written: i64,
            total_bytes_expected_to_write: i64,
        ) {
            let Some(descriptor) = descriptor(download_task) else {
                return;
            };
            let written = total_bytes_written.max(0) as u64;
            let total = u64::try_from(total_bytes_expected_to_write)
                .ok()
                .filter(|&total| total > 0);
            let state = &self.ivars().state;
            if let Some(waiter) = lock(&state.waiters).get(&descriptor.job) {
                if let Some(progress) = &waiter.progress {
                    progress(written, total);
                }
                return;
            }
            if let Some(handler) = state.handler() {
                handler.progress(&descriptor.job, written, total);
            }
        }
    }
);

// SAFETY: the ivars are either behind a Mutex or never change after
// construction, and Objective-C reference counting is atomic.
unsafe impl Send for BackgroundDelegate {}
unsafe impl Sync for BackgroundDelegate {}

impl BackgroundDelegate {
    fn new(identifier: &str, state: Arc<SessionState>) -> Retained<Self> {
        let delegate = Self::alloc().set_ivars(BackgroundDelegateIvars {
            identifier: identifier.to_string(),
            state,
        });
        unsafe { msg_send![super(delegate), init] }
    }

    /// The system deletes `file` when the delegate method returns, so
    /// whoever wants it takes it here.
    fn downloaded(&self, task: &NSURLSessionDownloadTask, descriptor: &Descriptor, file: &Path) {
        let state = &self.ivars().state;
        let (status, headers) = response_head(task.response().as_deref());

        if let Some(waiter) = lock(&state.waiters).get_mut(&descriptor.job) {
            waiter.outcome = Some(if status.is_success() || !waiter.error_for_status {
                take_file(file, &waiter.destination).map(|bytes_downloaded| DownloadResponse {
                    file_path: waiter.destination.clone(),
                    bytes_downloaded,
                    status,
                    headers,
                })
            } else {
                Err(Error::HttpStatus(status))
            });
            return;
        }

        if descriptor.job.starts_with(CLIENT_JOB_PREFIX) {
            return;
        }
        if !status.is_success() {
            lock(&state.error_statuses).insert(task.taskIdentifier(), status);
            return;
        }
        if let Some(handler) = state.handler() {
            handler.finished(FinishedDownload {
                job: &descriptor.job,
                file,
                destination: descriptor.destination.as_deref(),
                status,
                headers: &headers,
            });
        }
    }

    fn completed(
        &self,
        session: &NSURLSession,
        task: &NSURLSessionTask,
        job: &str,
        error: Option<&NSError>,
    ) {
        let state = &self.ivars().state;
        lock(&state.tasks).remove(job);
        let widening = state.end_widening(job);
        let error_status = lock(&state.error_statuses).remove(&task.taskIdentifier());

        if lock(&state.cancelled).remove(job) {
            if let Some(mut waiter) = lock(&state.waiters).remove(job)
                && let Some(done) = waiter.done.take()
            {
                let _ = done.send(Err(Error::Cancelled));
            }
            return;
        }

        let resume_data = error.and_then(resume_data);
        if widening
            && error.is_some()
            && let Some(again) = widened_task(session, task, resume_data.as_deref())
        {
            again.setTaskDescription(task.taskDescription().as_deref());
            lock(&state.tasks).insert(job.to_string(), Retained::into_super(again.clone()));
            again.resume();
            return;
        }

        let resumable = match resume_data {
            Some(data) => state.save_resume_data(job, &data),
            None => false,
        };

        if let Some(mut waiter) = lock(&state.waiters).remove(job) {
            let result = match (error, waiter.outcome.take()) {
                (Some(error), _) => Err(Error::from_ns_error(error)),
                (None, Some(outcome)) => outcome,
                (None, None) => Err(Error::Internal(
                    "Background download finished without a file".to_string(),
                )),
            };
            if let Some(done) = waiter.done.take() {
                let _ = done.send(result);
            }
            return;
        }
        if job.starts_with(CLIENT_JOB_PREFIX) {
            state.drop_resume_data(job);
            return;
        }

        let Some(handler) = state.handler() else {
            return;
        };
        match (error, error_status) {
            (Some(error), _) => handler.failed(job, Error::from_ns_error(error), resumable),
            (None, Some(status)) => handler.failed(job, Error::HttpStatus(status), false),
            (None, None) => state.drop_resume_data(job),
        }
    }
}

fn resume_data(error: &NSError) -> Option<Vec<u8>> {
    let info = error.userInfo();
    let value = info.objectForKey(unsafe { NSURLSessionDownloadTaskResumeData })?;
    let data = value.downcast_ref::<NSData>()?;
    Some(data.to_vec())
}

/// Which networks `request` lets its task use.
fn network_of(request: &NSURLRequest) -> JobNetwork {
    if request.allowsExpensiveNetworkAccess() && request.allowsConstrainedNetworkAccess() {
        JobNetwork::Any
    } else {
        JobNetwork::Unmetered
    }
}

fn set_network(request: &NSMutableURLRequest, network: JobNetwork) {
    let any = network == JobNetwork::Any;
    request.setAllowsExpensiveNetworkAccess(any);
    request.setAllowsConstrainedNetworkAccess(any);
}

/// A task that goes on from `resume_data`, or `None` if it cannot be made
/// to keep to `network`. Resume data holds the interrupted task's request,
/// which decides the new task's networks, and no API changes them, so they
/// are changed in the data. That format is Foundation's own, which is why
/// the task is asked what came of it.
fn resumed_task(
    session: &NSURLSession,
    resume_data: &[u8],
    network: JobNetwork,
) -> Option<Retained<NSURLSessionDownloadTask>> {
    let changed = resume_data_for(resume_data, network);
    let data = NSData::with_bytes(changed.as_deref().unwrap_or(resume_data));
    let task = session.downloadTaskWithResumeData(&data);
    if task
        .originalRequest()
        .is_some_and(|request| network_of(&request) == network)
    {
        return Some(task);
    }
    tracing::warn!("resume data could not be moved to other networks; starting again");
    task.cancel();
    None
}

/// The task that replaces `task`, cancelled to be let onto any network: it
/// goes on from `resume_data`, or else starts the same request again.
fn widened_task(
    session: &NSURLSession,
    task: &NSURLSessionTask,
    resume_data: Option<&[u8]>,
) -> Option<Retained<NSURLSessionDownloadTask>> {
    if let Some(data) = resume_data
        && let Some(task) = resumed_task(session, data, JobNetwork::Any)
    {
        return Some(task);
    }
    let request = task.originalRequest()?.mutableCopy();
    set_network(&request, JobNetwork::Any);
    Some(session.downloadTaskWithRequest(&request))
}

type PropertyList = Retained<AnyObject>;

fn property_list(data: &NSData) -> Option<PropertyList> {
    unsafe {
        NSPropertyListSerialization::propertyListWithData_options_format_error(
            data,
            NSPropertyListMutabilityOptions::MutableContainersAndLeaves,
            std::ptr::null_mut(),
        )
    }
    .ok()
}

fn property_list_data(list: &AnyObject) -> Option<Retained<NSData>> {
    unsafe {
        NSPropertyListSerialization::dataWithPropertyList_format_options_error(
            list,
            NSPropertyListFormat::BinaryFormat_v1_0,
            0,
        )
    }
    .ok()
}

/// The objects of a keyed archive.
fn archived_objects(archive: &AnyObject) -> Option<Retained<NSMutableArray>> {
    archive
        .downcast_ref::<NSMutableDictionary>()?
        .objectForKey(&NSString::from_str("$objects"))?
        .downcast::<NSMutableArray>()
        .ok()
}

/// `resume_data` with the requests in it changed to use `network`, or
/// `None` if they do already or are not where they are looked for.
///
/// It is a keyed archive of a dictionary, which holds two requests, each a
/// keyed archive again. An archived request gives each of its limits as a
/// number: 1 allows the networks, 2 does not, and 0 was never set, which
/// allows them.
fn resume_data_for(resume_data: &[u8], network: JobNetwork) -> Option<Vec<u8>> {
    const LIMITS: [&str; 2] = [
        "allowsExpensiveNetworkAccess",
        "allowsConstrainedNetworkAccess",
    ];
    autoreleasepool(|_| {
        let archive = property_list(&NSData::with_bytes(resume_data))?;
        let objects = archived_objects(&archive)?;
        let data_key = NSString::from_str("NS.data");
        let mut changed = false;
        for index in 0..objects.count() {
            let object = objects.objectAtIndex(index);
            let wrapper = object.downcast_ref::<NSMutableDictionary>();
            let data = match wrapper {
                Some(wrapper) => wrapper
                    .objectForKey(&data_key)
                    .and_then(|data| data.downcast::<NSData>().ok()),
                None => object.downcast_ref::<NSData>().map(|data| data.retain()),
            };
            let Some(request) = data.and_then(|data| property_list(&data)) else {
                continue;
            };
            let Some(fields) = archived_objects(&request) else {
                continue;
            };
            let mut changed_here = false;
            for index in 0..fields.count() {
                let field = fields.objectAtIndex(index);
                let Some(field) = field.downcast_ref::<NSMutableDictionary>() else {
                    continue;
                };
                for limit in LIMITS.map(NSString::from_str) {
                    let Some(value) = field
                        .objectForKey(&limit)
                        .and_then(|value| value.downcast::<NSNumber>().ok())
                    else {
                        continue;
                    };
                    let refused = value.as_i64() == 2;
                    if refused != (network == JobNetwork::Unmetered) {
                        let value = if refused { 1 } else { 2 };
                        unsafe {
                            field.setObject_forKey(
                                &NSNumber::new_i64(value),
                                ProtocolObject::from_ref(&*limit),
                            )
                        };
                        changed_here = true;
                    }
                }
            }
            if changed_here {
                let data = property_list_data(&request)?;
                match wrapper {
                    Some(wrapper) => unsafe {
                        wrapper.setObject_forKey(&data, ProtocolObject::from_ref(&*data_key))
                    },
                    None => objects.replaceObjectAtIndex_withObject(index, &data),
                }
                changed = true;
            }
        }
        if !changed {
            return None;
        }
        Some(property_list_data(&archive)?.to_vec())
    })
}

/// Move the downloaded file to `destination`, returning its size.
fn take_file(file: &Path, destination: &Path) -> Result<u64> {
    if let Some(parent) = destination.parent() {
        std::fs::create_dir_all(parent)?;
    }
    if std::fs::rename(file, destination).is_err() {
        std::fs::copy(file, destination)?;
    }
    Ok(std::fs::metadata(destination)?.len())
}

/// Status and headers of a task's response. CFNetwork decodes header bytes
/// as Latin-1, so each character maps back to the byte it came from.
fn response_head(response: Option<&NSURLResponse>) -> (StatusCode, HeaderMap) {
    let mut headers = HeaderMap::new();
    let Some(http) = response.and_then(|r| r.downcast_ref::<NSHTTPURLResponse>()) else {
        return (StatusCode::OK, headers);
    };
    let status = u16::try_from(http.statusCode())
        .ok()
        .and_then(|code| StatusCode::from_u16(code).ok())
        .unwrap_or(StatusCode::BAD_GATEWAY);
    let fields = http.allHeaderFields();
    let keys = fields.allKeys();
    for index in 0..keys.count() {
        let key = keys.objectAtIndex(index);
        let (Some(name), Some(value)) = (key.downcast_ref::<NSString>(), fields.objectForKey(&key))
        else {
            continue;
        };
        let Some(value) = value.downcast_ref::<NSString>() else {
            continue;
        };
        let mut bytes = Vec::new();
        for c in value.to_string().chars() {
            match u8::try_from(u32::from(c)) {
                Ok(byte) => bytes.push(byte),
                Err(_) => bytes.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes()),
            }
        }
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.to_string().as_bytes()),
            HeaderValue::from_bytes(&bytes),
        ) {
            headers.append(name, value);
        }
    }
    (status, headers)
}

/// A background session, kept for the life of the process: a process must
/// have only one session per identifier.
struct Session {
    session: Retained<NSURLSession>,
    _delegate: Retained<BackgroundDelegate>,
    state: Arc<SessionState>,
}

static SESSIONS: LazyLock<Mutex<HashMap<String, Arc<Session>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn resume_dir(identifier: &str) -> PathBuf {
    // The app's container on iOS; the user's home on macOS.
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default();
    let name: String = identifier
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '.' || c == '-' {
                c
            } else {
                '_'
            }
        })
        .collect();
    home.join("Library/Application Support/frakt/background")
        .join(name)
}

/// The session for `identifier`, created on first use. A `handler` given
/// here replaces the session's; on creation it is in place before the
/// session exists, so events queued from an earlier launch reach it.
fn session_for(
    identifier: &str,
    handler: Option<Arc<dyn BackgroundHandler>>,
) -> Result<Arc<Session>> {
    let mut sessions = lock(&SESSIONS);
    if let Some(session) = sessions.get(identifier) {
        if let Some(handler) = handler {
            *lock(&session.state.handler) = Some(handler);
        }
        return Ok(session.clone());
    }

    let state = Arc::new(SessionState {
        handler: Mutex::new(handler),
        waiters: Mutex::new(HashMap::new()),
        tasks: Mutex::new(HashMap::new()),
        cancelled: Mutex::new(HashSet::new()),
        error_statuses: Mutex::new(HashMap::new()),
        resume_dir: resume_dir(identifier),
    });
    let session = autoreleasepool(|_| {
        let delegate = BackgroundDelegate::new(identifier, state.clone());
        let config = NSURLSessionConfiguration::backgroundSessionConfigurationWithIdentifier(
            &NSString::from_str(identifier),
        );
        config.setSessionSendsLaunchEvents(true);
        let session = unsafe {
            NSURLSession::sessionWithConfiguration_delegate_delegateQueue(
                &config,
                Some(ProtocolObject::from_ref(&*delegate)),
                None,
            )
        };
        Session {
            session,
            _delegate: delegate,
            state,
        }
    });
    let session = Arc::new(session);
    session.adopt_existing_tasks();
    sessions.insert(identifier.to_string(), session.clone());
    Ok(session)
}

/// Run `f` on the session's tasks, as `getAllTasksWithCompletionHandler`
/// reports them on the delegate queue.
fn with_all_tasks(
    session: &NSURLSession,
    f: impl FnOnce(&NSArray<NSURLSessionTask>) + Send + 'static,
) {
    let f = Mutex::new(Some(f));
    let block = RcBlock::new(move |tasks: NonNull<NSArray<NSURLSessionTask>>| {
        if let Some(f) = lock(&f).take() {
            f(unsafe { tasks.as_ref() });
        }
    });
    autoreleasepool(|_| unsafe { session.getAllTasksWithCompletionHandler(&block) });
}

fn is_pending(task: &NSURLSessionTask) -> bool {
    let state = task.state();
    state == NSURLSessionTaskState::Running || state == NSURLSessionTaskState::Suspended
}

/// The bytes `task` has received, and the size it expects if it knows one.
fn received(task: &NSURLSessionTask) -> (u64, Option<u64>) {
    let total = u64::try_from(task.countOfBytesExpectedToReceive())
        .ok()
        .filter(|&total| total > 0);
    (task.countOfBytesReceived().max(0) as u64, total)
}

/// Cancel `task` by producing resume data, which arrives with the
/// cancellation error.
fn cancel_for_resuming(task: &NSURLSessionDownloadTask) {
    let ignore = RcBlock::new(|_: *mut NSData| {});
    unsafe { task.cancelByProducingResumeData(&ignore) };
}

impl Session {
    /// Record tasks left from an earlier launch, so enqueue and cancel know
    /// them. Waits briefly for the delegate queue to answer; called on that
    /// queue (from a handler) it would wait out the timeout instead.
    fn adopt_existing_tasks(&self) {
        let (tx, rx) = std::sync::mpsc::channel();
        let state = self.state.clone();
        with_all_tasks(&self.session, move |tasks| {
            let mut known = lock(&state.tasks);
            for index in 0..tasks.count() {
                let task = tasks.objectAtIndex(index);
                if let (Some(descriptor), true) = (descriptor(&task), is_pending(&task)) {
                    known.insert(descriptor.job, task);
                }
            }
            let _ = tx.send(());
        });
        let _ = rx.recv_timeout(Duration::from_secs(2));
    }

    fn enqueue(&self, job: BackgroundJob) -> Result<()> {
        if lock(&self.state.tasks).contains_key(&job.id) {
            return Err(Error::Internal(format!(
                "Background job {} is already pending",
                job.id
            )));
        }
        let description = serde_json::to_string(&Descriptor {
            job: job.id.clone(),
            destination: job.destination.clone(),
        })
        .map_err(|e| Error::Internal(e.to_string()))?;

        autoreleasepool(|_| {
            // Resume data carries the original request, so a resumed job
            // keeps the URL and headers it was first enqueued with.
            let resumed = self
                .state
                .take_resume_data(&job.id)
                .and_then(|data| resumed_task(&self.session, &data, job.network));
            let task = match resumed {
                Some(task) => task,
                None => {
                    let url = NSURL::URLWithString(&NSString::from_str(job.url.as_str()))
                        .ok_or(Error::InvalidUrl)?;
                    let request = NSMutableURLRequest::requestWithURL(&url);
                    for (name, value) in &job.headers {
                        let value: String =
                            value.as_bytes().iter().map(|&b| char::from(b)).collect();
                        request.addValue_forHTTPHeaderField(
                            &NSString::from_str(&value),
                            &NSString::from_str(name.as_str()),
                        );
                    }
                    if job.network != JobNetwork::Any {
                        set_network(&request, job.network);
                    }
                    self.session.downloadTaskWithRequest(&request)
                }
            };
            task.setTaskDescription(Some(&NSString::from_str(&description)));
            self.state.end_widening(&job.id);
            lock(&self.state.cancelled).remove(&job.id);
            lock(&self.state.tasks).insert(job.id.clone(), Retained::into_super(task.clone()));
            task.resume();
            Ok(())
        })
    }

    fn cancel(&self, job: &str) {
        let task = lock(&self.state.tasks).remove(job);
        if let Some(task) = task {
            lock(&self.state.cancelled).insert(job.to_string());
            autoreleasepool(|_| task.cancel());
        }
        self.state.drop_resume_data(job);
        self.state.end_widening(job);
    }

    /// Cancel the job's task, for its completion to start it again for any
    /// network (see [`SessionState::widening_path`]).
    fn allow_any_network(&self, job: &str) -> Result<()> {
        let Some(task) = lock(&self.state.tasks).get(job).cloned() else {
            return Ok(());
        };
        autoreleasepool(|_| {
            let held = task
                .originalRequest()
                .is_some_and(|request| network_of(&request) != JobNetwork::Any);
            if held && let Some(task) = task.downcast_ref::<NSURLSessionDownloadTask>() {
                self.state.begin_widening(job)?;
                cancel_for_resuming(task);
            }
            Ok(())
        })
    }

    /// Tell `handler` how far each pending job has got.
    fn report_progress(&self, handler: &dyn BackgroundHandler) {
        let tasks: Vec<_> = lock(&self.state.tasks)
            .iter()
            .filter(|(job, _)| !job.starts_with(CLIENT_JOB_PREFIX))
            .map(|(job, task)| (job.clone(), received(task)))
            .collect();
        for (job, (downloaded, total)) in tasks {
            handler.progress(&job, downloaded, total);
        }
    }

    async fn jobs(&self) -> Result<Vec<JobStatus>> {
        let (tx, rx) = oneshot::channel();
        with_all_tasks(&self.session, move |tasks| {
            let mut jobs = Vec::new();
            for index in 0..tasks.count() {
                let task = tasks.objectAtIndex(index);
                let Some(descriptor) = descriptor(&task) else {
                    continue;
                };
                if !is_pending(&task) || descriptor.job.starts_with(CLIENT_JOB_PREFIX) {
                    continue;
                }
                let (downloaded, total) = received(&task);
                jobs.push(JobStatus {
                    id: descriptor.job,
                    state: if task.state() == NSURLSessionTaskState::Running {
                        JobState::Running
                    } else {
                        JobState::Waiting
                    },
                    downloaded,
                    total,
                    network: task
                        .originalRequest()
                        .map_or(JobNetwork::Any, |request| network_of(&request)),
                });
            }
            let _ = tx.send(jobs);
        });
        rx.await
            .map_err(|_| Error::Internal("Background session did not list its tasks".to_string()))
    }
}

pub(crate) struct Downloads {
    session: Arc<Session>,
    handler: Arc<dyn BackgroundHandler>,
}

impl Downloads {
    pub(crate) fn new(identifier: &str, handler: Arc<dyn BackgroundHandler>) -> Result<Self> {
        let session = session_for(identifier, Some(handler.clone()))?;
        session.report_progress(handler.as_ref());
        Ok(Self { session, handler })
    }

    pub(crate) fn enqueue(&self, job: BackgroundJob) -> Result<()> {
        if job.id.starts_with(CLIENT_JOB_PREFIX) {
            return Err(Error::Internal(format!(
                "Job ids starting with {} are reserved",
                CLIENT_JOB_PREFIX
            )));
        }
        self.session.enqueue(job)
    }

    pub(crate) fn cancel(&self, job: &str) -> Result<()> {
        self.session.cancel(job);
        Ok(())
    }

    pub(crate) fn allow_any_network(&self, job: &str) -> Result<()> {
        self.session.allow_any_network(job)
    }

    pub(crate) async fn jobs(&self) -> Result<Vec<JobStatus>> {
        self.session.jobs().await
    }
}

impl Drop for Downloads {
    fn drop(&mut self) {
        let mut handler = lock(&self.session.state.handler);
        if handler
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &self.handler))
        {
            *handler = None;
        }
    }
}

/// Cancel a job's task the way the system does when the user force-quits
/// the app, by producing resume data, so that the job fails resumably.
/// Returns whether the job had a task to cancel.
pub(crate) fn cancel_producing_resume_data(identifier: &str, job: &str) -> bool {
    let Some(session) = lock(&SESSIONS).get(identifier).cloned() else {
        return false;
    };
    let Some(task) = lock(&session.state.tasks).get(job).cloned() else {
        return false;
    };
    let Some(task) = task.downcast_ref::<NSURLSessionDownloadTask>() else {
        return false;
    };
    autoreleasepool(|_| cancel_for_resuming(task));
    true
}

static NEXT_CLIENT_JOB: AtomicU64 = AtomicU64::new(1);

/// `Client::download_background` on Apple platforms: a job on the shared
/// session for `session_identifier`, awaited by this call.
pub(crate) async fn execute_background_download(
    url: Url,
    file_path: PathBuf,
    session_identifier: Option<String>,
    headers: HeaderMap,
    progress_callback: Option<ProgressCallback>,
    error_for_status: bool,
) -> Result<DownloadResponse> {
    let identifier = session_identifier.unwrap_or_else(|| DEFAULT_IDENTIFIER.to_string());
    let session = session_for(&identifier, None)?;
    let job = format!(
        "{}{}-{}",
        CLIENT_JOB_PREFIX,
        std::process::id(),
        NEXT_CLIENT_JOB.fetch_add(1, Ordering::Relaxed)
    );

    let (tx, rx) = oneshot::channel();
    lock(&session.state.waiters).insert(
        job.clone(),
        Waiter {
            destination: file_path,
            progress: progress_callback,
            error_for_status,
            outcome: None,
            done: Some(tx),
        },
    );
    let mut guard = WaiterGuard {
        session: session.clone(),
        job: job.clone(),
        armed: true,
    };
    session.enqueue(BackgroundJob {
        id: job,
        url,
        headers,
        destination: None,
        network: JobNetwork::Any,
    })?;

    let result = rx.await;
    guard.armed = false;
    result.map_err(|_| Error::Internal("Background download was abandoned".to_string()))?
}

/// Forgets the job and cancels its task if the awaiting future is dropped
/// first.
struct WaiterGuard {
    session: Arc<Session>,
    job: String,
    armed: bool,
}

impl Drop for WaiterGuard {
    fn drop(&mut self) {
        if self.armed {
            lock(&self.session.state.waiters).remove(&self.job);
            self.session.cancel(&self.job);
        }
    }
}

#[cfg(test)]
mod tests {
    use objc2::runtime::AnyClass;
    use objc2::sel;

    use super::*;

    fn request(network: Option<JobNetwork>) -> Retained<NSMutableURLRequest> {
        let url = NSURL::URLWithString(&NSString::from_str("http://example.invalid/f")).unwrap();
        let request = NSMutableURLRequest::requestWithURL(&url);
        if let Some(network) = network {
            set_network(&request, network);
        }
        request
    }

    fn archive(object: &AnyObject) -> Retained<NSData> {
        let archiver = AnyClass::get(c"NSKeyedArchiver").unwrap();
        let data: Option<Retained<NSData>> = unsafe {
            msg_send![
                archiver,
                archivedDataWithRootObject: object,
                requiringSecureCoding: false,
                error: std::ptr::null_mut::<*mut NSError>()
            ]
        };
        data.unwrap()
    }

    fn unarchive(data: &NSData, class: &AnyClass) -> Retained<AnyObject> {
        let unarchiver = AnyClass::get(c"NSKeyedUnarchiver").unwrap();
        assert!(
            unarchiver
                .metaclass()
                .responds_to(sel!(unarchiveObjectWithData:))
        );
        let object: Option<Retained<AnyObject>> =
            unsafe { msg_send![unarchiver, unarchiveObjectWithData: data] };
        let object = object.unwrap();
        assert!(unsafe { msg_send![&object, isKindOfClass: class] });
        object
    }

    /// Resume data as Foundation lays it out, for a task with `request`.
    fn resume_data(request: &NSMutableURLRequest) -> Vec<u8> {
        let fields: Retained<NSMutableDictionary> = NSMutableDictionary::new();
        for (key, value) in [
            ("NSURLSessionResumeCurrentRequest", archive(request)),
            ("NSURLSessionResumeOriginalRequest", archive(request)),
            (
                "NSURLSessionResumeEntityTag",
                NSData::with_bytes(b"not a property list"),
            ),
        ] {
            let key = NSString::from_str(key);
            unsafe { fields.setObject_forKey(&value, ProtocolObject::from_ref(&*key)) };
        }
        archive(&fields).to_vec()
    }

    /// The networks each request in `resume_data` may use.
    fn networks(resume_data: &[u8]) -> [JobNetwork; 2] {
        let fields = unarchive(
            &NSData::with_bytes(resume_data),
            AnyClass::get(c"NSDictionary").unwrap(),
        );
        let fields = fields.downcast_ref::<NSMutableDictionary>().unwrap();
        [
            "NSURLSessionResumeCurrentRequest",
            "NSURLSessionResumeOriginalRequest",
        ]
        .map(|key| {
            let data = fields.objectForKey(&NSString::from_str(key)).unwrap();
            let request = unarchive(
                data.downcast_ref::<NSData>().unwrap(),
                AnyClass::get(c"NSURLRequest").unwrap(),
            );
            network_of(request.downcast_ref::<NSURLRequest>().unwrap())
        })
    }

    #[test]
    fn resume_data_moves_to_the_networks_asked_for() {
        let held = resume_data(&request(Some(JobNetwork::Unmetered)));
        assert_eq!(networks(&held), [JobNetwork::Unmetered; 2]);
        let widened = resume_data_for(&held, JobNetwork::Any).unwrap();
        assert_eq!(networks(&widened), [JobNetwork::Any; 2]);

        let unset = resume_data(&request(None));
        let narrowed = resume_data_for(&unset, JobNetwork::Unmetered).unwrap();
        assert_eq!(networks(&narrowed), [JobNetwork::Unmetered; 2]);
    }

    #[test]
    fn resume_data_that_needs_no_change_gets_none() {
        for network in [None, Some(JobNetwork::Any)] {
            let data = resume_data(&request(network));
            assert_eq!(resume_data_for(&data, JobNetwork::Any), None);
        }
        assert_eq!(resume_data_for(b"no archive", JobNetwork::Any), None);
    }
}
