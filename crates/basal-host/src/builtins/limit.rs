//! A limit on how long a built-in waits for the file system.
//!
//! The system may hold a file call for as long as it likes: the server of a
//! network share is gone, or macOS waits until somebody answers its question about
//! access to a folder. Such a call can't be cancelled. So the built-ins do their
//! file work on a helper thread and stop waiting after [`LIMIT`]. The helper ends
//! whenever the system lets it go.
//!
//! That can be hours later, when the caller has long been told that nothing
//! happened. Work that changes something therefore asks its [`Step`] right before
//! the change, and leaves everything as it is if nobody waits any more.

use std::any::Any;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Condvar, LazyLock, Mutex, MutexGuard};
use std::time::Duration;

use super::{Denial, codes, expand_home};

/// How long a call waits for the file system.
const LIMIT: Duration = Duration::from_secs(30);
/// The limit for work that doesn't fail a call when it gets no answer: checking the
/// registered project folders, and removing temporary files, which is tried again.
const SHORT_LIMIT: Duration = Duration::from_secs(2);

/// How many helpers nobody waits for any more one approved folder may have. Beyond
/// this its calls are refused at once, so a dead share costs a few waits and not a
/// thread for every call.
const MAX_LEFT_PER_FOLDER: usize = 4;
/// The same for all folders together.
const MAX_LEFT: usize = 64;

/// The helpers of all built-ins.
pub(crate) static HELPERS: LazyLock<Helpers> =
    LazyLock::new(|| Helpers::new(MAX_LEFT_PER_FOLDER, MAX_LEFT));

pub(crate) fn limit() -> Duration {
    #[cfg(any(test, feature = "test-support"))]
    if let Some(limit) = test_support::limit() {
        return limit;
    }
    LIMIT
}

pub(crate) fn short_limit() -> Duration {
    SHORT_LIMIT.min(limit())
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|p| p.into_inner())
}

/// Where a call does its file work.
#[derive(Debug, Clone)]
pub(crate) struct Place {
    /// The path as the caller wrote it, for the refusal's text.
    path: String,
    /// The approved folder around it, which is what helpers are counted by. The
    /// path itself if it lies in none.
    folder: String,
}

impl Place {
    /// Compares spellings only: asking the file system could already take forever.
    pub(crate) fn new(path: &str, roots: &[String]) -> Self {
        let folder = expand_home(path).and_then(|path| {
            roots
                .iter()
                .find(|root| expand_home(root).is_some_and(|root| path.starts_with(root)))
        });
        Self {
            path: path.to_owned(),
            folder: folder.map_or(path, String::as_str).to_owned(),
        }
    }

    const LIKELY_CAUSE: &str = if cfg!(target_os = "macos") {
        "Look for an unanswered question about access to this folder on the Mac's screen. \
         The drive or network share may also be unreachable."
    } else {
        "The drive or network share may be unreachable."
    };

    /// The refusal of a call that got no answer in time.
    pub(crate) fn late(&self, outcome: &str) -> Denial {
        Denial::new(
            codes::TIMEOUT,
            format!(
                "{}: the system gave no answer within {} seconds. {outcome}{}",
                self.path,
                limit().as_secs(),
                Self::LIKELY_CAUSE
            ),
        )
    }

    fn busy(&self, left: usize) -> Denial {
        Denial::new(
            codes::IO,
            format!(
                "{}: not tried, because {left} earlier file calls still wait for the system. {} \
                 Calls are possible again as soon as one of them ends.",
                self.path,
                Self::LIKELY_CAUSE
            ),
        )
    }
}

/// The one change a piece of work makes, such as replacing a file.
#[derive(Debug, Default)]
pub struct Step {
    phase: Mutex<Phase>,
    #[cfg(any(test, feature = "test-support"))]
    path: String,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Phase {
    /// Not reached yet.
    #[default]
    Ahead,
    /// The system is making the change.
    Begun,
    Done,
    /// The caller left before the change, which therefore never happens.
    Cancelled,
}

impl Step {
    /// To be called right before the change, which may only follow a `true`.
    pub fn begin(&self) -> bool {
        {
            let mut phase = lock(&self.phase);
            if *phase == Phase::Cancelled {
                return false;
            }
            *phase = Phase::Begun;
        }
        #[cfg(any(test, feature = "test-support"))]
        test_support::reach(&test_support::change_of(&self.path));
        true
    }

    pub fn done(&self) {
        *lock(&self.phase) = Phase::Done;
    }

    pub(crate) fn is_cancelled(&self) -> bool {
        *lock(&self.phase) == Phase::Cancelled
    }

    /// Prevents the change if it hasn't begun, and says how far it got.
    pub(crate) fn cancel(&self) -> Phase {
        let mut phase = lock(&self.phase);
        if *phase == Phase::Ahead {
            *phase = Phase::Cancelled;
        }
        *phase
    }
}

enum End<T> {
    Value(T),
    Panic(Box<dyn Any + Send>),
}

struct State<T> {
    end: Option<End<T>>,
    /// Whether the helper is counted as one that nobody waits for.
    left: bool,
}

/// One piece of work on a helper thread.
pub(crate) struct Job<T> {
    state: Mutex<State<T>>,
    ended: Condvar,
    pub(crate) step: Step,
}

/// Starts helpers, and counts those that nobody waits for any more.
#[derive(Clone)]
pub(crate) struct Helpers {
    left: Arc<Mutex<HashMap<String, usize>>>,
    per_folder: usize,
    total: usize,
}

impl Helpers {
    fn new(per_folder: usize, total: usize) -> Self {
        Self {
            left: Arc::default(),
            per_folder,
            total,
        }
    }

    /// Whether no earlier call in this folder still waits for the system. Work that
    /// can do without an answer doesn't ask again while one does.
    pub(crate) fn answers(&self, place: &Place) -> bool {
        !lock(&self.left).contains_key(&place.folder)
    }

    pub(crate) fn start<T: Send + 'static>(
        &self,
        place: &Place,
        work: impl FnOnce(&Step) -> T + Send + 'static,
    ) -> Result<Arc<Job<T>>, Denial> {
        {
            let left = lock(&self.left);
            let here = left.get(&place.folder).copied().unwrap_or(0);
            let all = left.values().sum();
            if here >= self.per_folder {
                return Err(place.busy(here));
            }
            if all >= self.total {
                return Err(place.busy(all));
            }
        }
        let job = Arc::new(Job {
            state: Mutex::new(State {
                end: None,
                left: false,
            }),
            ended: Condvar::new(),
            step: Step {
                phase: Mutex::default(),
                #[cfg(any(test, feature = "test-support"))]
                path: place.path.clone(),
            },
        });
        let (helper, left, place) = (job.clone(), self.left.clone(), place.clone());
        std::thread::Builder::new()
            .name("basal-files".into())
            .spawn(move || {
                #[cfg(any(test, feature = "test-support"))]
                test_support::reach(&place.path);
                let end = match catch_unwind(AssertUnwindSafe(|| work(&helper.step))) {
                    Ok(value) => End::Value(value),
                    Err(panic) => End::Panic(panic),
                };
                let mut state = lock(&helper.state);
                if state.left {
                    let mut left = lock(&left);
                    if let Some(count) = left.get_mut(&place.folder) {
                        *count -= 1;
                        if *count == 0 {
                            left.remove(&place.folder);
                        }
                    }
                }
                state.end = Some(end);
                helper.ended.notify_all();
            })
            .map_err(|e| Denial::new(codes::IO, format!("no thread for a file call: {e}")))?;
        Ok(job)
    }

    /// The job's result, or `None` if it takes longer than `limit`. A panic of the
    /// work continues here.
    pub(crate) fn wait<T>(&self, job: &Job<T>, place: &Place, limit: Duration) -> Option<T> {
        let state = lock(&job.state);
        let (mut state, _) = job
            .ended
            .wait_timeout_while(state, limit, |state| state.end.is_none())
            .unwrap_or_else(|p| p.into_inner());
        match state.end.take() {
            Some(End::Value(value)) => Some(value),
            Some(End::Panic(panic)) => {
                drop(state);
                resume_unwind(panic)
            }
            None => {
                if !state.left {
                    state.left = true;
                    *lock(&self.left).entry(place.folder.clone()).or_default() += 1;
                    tracing::warn!(
                        target: "builtins",
                        folder = %place.folder,
                        "a file call got no answer from the system in time"
                    );
                }
                None
            }
        }
    }
}

/// Runs file work that changes nothing.
pub(crate) fn run<T: Send + 'static>(
    place: &Place,
    work: impl FnOnce() -> Result<T, Denial> + Send + 'static,
) -> Result<T, Denial> {
    let job = HELPERS.start(place, move |_| work())?;
    HELPERS
        .wait(&job, place, limit())
        .unwrap_or_else(|| Err(place.late("")))
}

/// Lets a test hold file work and shorten the limit.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support {
    use super::{Condvar, Duration, Mutex, lock};
    use std::cell::Cell;

    thread_local! {
        static LIMIT: Cell<Option<Duration>> = const { Cell::new(None) };
    }
    static HELD: Mutex<Vec<String>> = Mutex::new(Vec::new());
    static RELEASED: Condvar = Condvar::new();

    pub(super) fn limit() -> Option<Duration> {
        LIMIT.get()
    }

    /// Runs `calls` with another limit for the calls this thread makes.
    pub fn with_limit<T>(limit: Duration, calls: impl FnOnce() -> T) -> T {
        let before = LIMIT.replace(Some(limit));
        let result = calls();
        LIMIT.set(before);
        result
    }

    /// Names the point right before the change that a write to `path` makes.
    pub fn change_of(path: &str) -> String {
        format!("change of {path}")
    }

    /// Holds all file work that reaches `point` until it is dropped. A point is a
    /// path as the caller wrote it, or [`change_of`] one.
    pub struct Held(String);

    pub fn hold(point: &str) -> Held {
        lock(&HELD).push(point.to_owned());
        Held(point.to_owned())
    }

    impl Drop for Held {
        fn drop(&mut self) {
            lock(&HELD).retain(|point| *point != self.0);
            RELEASED.notify_all();
        }
    }

    pub(super) fn reach(point: &str) {
        let held = lock(&HELD);
        drop(
            RELEASED
                .wait_while(held, |held| held.iter().any(|at| at == point))
                .unwrap_or_else(|p| p.into_inner()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    fn place(path: &str, roots: &[&str]) -> Place {
        let roots: Vec<_> = roots.iter().map(|root| (*root).to_owned()).collect();
        Place::new(path, &roots)
    }

    #[test]
    fn helpers_nobody_waits_for_are_bounded_and_counted_down_when_they_end() {
        let helpers = Helpers::new(2, 3);
        let (nas, other) = if cfg!(windows) {
            (r"N:\share", r"D:\other")
        } else {
            ("/mnt/nas", "/srv/other")
        };
        let inside = |root: &str, name: &str| {
            let separator = if cfg!(windows) { '\\' } else { '/' };
            place(&format!("{root}{separator}{name}"), &[nas, other])
        };
        let mut releases = Vec::new();
        let mut hang = |at: &Place| {
            let (release, held) = mpsc::channel::<()>();
            releases.push(release);
            helpers
                .start(at, move |_| held.recv().is_err())
                .inspect(|job| {
                    assert!(helpers.wait(job, at, Duration::from_millis(10)).is_none());
                })
        };
        let first = hang(&inside(nas, "a")).unwrap();
        hang(&inside(nas, "b")).unwrap();
        // Different files of one folder count together.
        let refused = hang(&inside(nas, "c")).err().expect("the folder is full");
        assert_eq!(refused.code, codes::IO);
        assert!(
            refused.message.contains("2 earlier file calls"),
            "{refused:?}"
        );
        // Another folder is still served, up to the bound for all of them.
        hang(&inside(other, "a")).unwrap();
        assert!(hang(&inside(other, "b")).is_err());

        releases.remove(0);
        // The first helper ends, and its result is there for a caller that returns.
        assert_eq!(
            helpers.wait(&first, &inside(nas, "a"), Duration::from_secs(10)),
            Some(true)
        );
        helpers
            .start(&inside(nas, "d"), |_| ())
            .expect("an ended helper makes room");
    }

    #[test]
    fn a_step_begins_only_while_the_caller_waits() {
        let waited_for = Step::default();
        assert!(waited_for.begin());
        assert_eq!(waited_for.cancel(), Phase::Begun);
        waited_for.done();
        assert_eq!(waited_for.cancel(), Phase::Done);

        let left = Step::default();
        assert_eq!(left.cancel(), Phase::Cancelled);
        assert!(!left.begin());
        assert_eq!(left.cancel(), Phase::Cancelled);
    }

    #[test]
    fn a_panic_of_the_work_reaches_the_caller() {
        let at = place("/nowhere", &[]);
        let job = HELPERS.start(&at, |_| panic!("the work failed")).unwrap();
        let caught = catch_unwind(AssertUnwindSafe(|| {
            HELPERS.wait::<()>(&job, &at, Duration::from_secs(10))
        }));
        assert_eq!(
            caught.unwrap_err().downcast_ref::<&str>(),
            Some(&"the work failed")
        );
    }
}
