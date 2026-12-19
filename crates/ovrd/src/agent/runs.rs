//! Run records on a host: one directory per run under the runs directory, named by its number.
//!
//! | File | Written by | Holds |
//! |---|---|---|
//! | `run.json` | agent | the request: initiator, checkout if any, command, start time, snapshot synced |
//! | `lock` | keeper | locked for the keeper's whole life, so a free lock means no keeper |
//! | `watch` | agent | locked shared while a client follows or replays the run, so cleaning leaves it |
//! | `pid` | keeper | the command's process group, once it has started |
//! | `out.*`, `err.*` | keeper | the output log; see [`super::log`] |
//! | `exit.json` | keeper, or agent for a lost run | how the run ended |
//! | `sock` | keeper | the keeper's socket, on Unix |

use std::io;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ovr_proto::lock::Lock;
use ovr_proto::msg::{Exec, RunInfo, RunState};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};

use crate::Error;
use crate::state::write_private;

/// Finished runs are removed this long after they end.
const RETENTION: Duration = Duration::from_hours(7 * 24);

/// A keeper that has not reported its command started after this long is not coming.
const STARTING: Duration = Duration::from_secs(30);

/// What the agent asked the keeper to run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Meta {
    pub initiator: String,
    /// `None` for a run in the host's base directory.
    pub checkout: Option<String>,
    /// Absolute: the checkout directory the command runs in, or below, or the base directory.
    pub dir: PathBuf,
    pub cwd: PathBuf,
    pub exec: Exec,
    /// Seconds since the Unix epoch.
    pub started: u64,
    /// The snapshot checked out by the run's sync: the one it sent, or a newer one already applied. The checkout may
    /// have moved on by the time the command started. `None` for a run without a sync.
    pub synced_snapshot: Option<String>,
}

/// How a run ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Ended {
    Exited { code: i32 },
    Failed { message: String },
    Lost,
}

/// One run's directory.
#[derive(Debug, Clone)]
pub struct Run {
    pub id: u64,
    pub dir: PathBuf,
}

impl Run {
    /// The run in `dir`, a directory named by the run's number.
    ///
    /// # Errors
    ///
    /// Returns an error when `dir` is not named like a run.
    pub fn at(dir: PathBuf) -> Result<Self, Error> {
        let id = dir
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.parse().ok())
            .ok_or_else(|| Error::Invalid(format!("{} is not a run", dir.display())))?;
        Ok(Self { id, dir })
    }

    /// # Errors
    ///
    /// Returns an error when the request cannot be read.
    pub fn meta(&self) -> io::Result<Meta> {
        read(&self.dir.join("run.json"))?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "the run has no request"))
    }

    /// # Errors
    ///
    /// Returns an error when the record exists but cannot be read.
    pub fn ended(&self) -> io::Result<Option<Ended>> {
        read(&self.dir.join("exit.json"))
    }

    /// Records how the run ended.
    ///
    /// # Errors
    ///
    /// Returns an error when the record cannot be written.
    pub fn end(&self, ended: &Ended) -> io::Result<()> {
        write_json(&self.dir.join("exit.json"), ended)
    }

    /// Records that the command started, as process group `group` where there is one.
    ///
    /// # Errors
    ///
    /// Returns an error when the record cannot be written.
    pub fn started(&self, group: Option<u32>) -> io::Result<()> {
        let group = group.map_or_default(|group| group.to_string());
        write_private(&self.dir.join("pid"), group.as_bytes())
    }

    /// Marks the run as watched until the returned lock is dropped, so that cleaning leaves it alone.
    ///
    /// # Errors
    ///
    /// Returns an error when the lock cannot be taken.
    pub async fn watch(&self) -> io::Result<Lock> {
        Lock::shared(self.dir.join("watch")).await
    }

    /// Whether a client is following or replaying the run.
    ///
    /// # Errors
    ///
    /// Returns an error when the lock cannot be checked.
    pub fn watched(&self) -> io::Result<bool> {
        Ok(Lock::try_exclusive(&self.dir.join("watch"))?.is_none())
    }

    #[must_use]
    pub fn lock_path(&self) -> PathBuf {
        self.dir.join("lock")
    }

    /// Where the keeper listens: a socket in the run directory on Unix, a pipe named after it on Windows.
    #[must_use]
    pub fn endpoint(&self) -> PathBuf {
        #[cfg(unix)]
        {
            self.dir.join("sock")
        }
        #[cfg(windows)]
        {
            let key = ovr_proto::fnv1a(self.dir.as_os_str().as_encoded_bytes());
            PathBuf::from(format!(r"\\.\pipe\ovr-run-{key:016x}"))
        }
    }

    /// Whether a keeper still holds the run, perhaps serving its last output after recording the end.
    ///
    /// # Errors
    ///
    /// Returns an error when the lock cannot be checked.
    pub fn kept(&self) -> io::Result<bool> {
        Ok(self.lock_unkept()?.is_none())
    }

    /// The keeper's lock, when no keeper holds it.
    fn lock_unkept(&self) -> io::Result<Option<Lock>> {
        Lock::try_exclusive(&self.lock_path())
    }

    /// The run's state. A run whose keeper is gone without a record is recorded as lost, after killing whatever
    /// is left of its command.
    ///
    /// # Errors
    ///
    /// Returns an error when the run's files cannot be read.
    pub fn state(&self) -> io::Result<RunState> {
        let _lock = match self.check()? {
            Check::Known(state) => return Ok(state),
            Check::Abandoned(lock) => lock,
        };
        #[cfg(unix)]
        if let Some(group) = std::fs::read_to_string(self.dir.join("pid"))
            .ok()
            .and_then(|pid| pid.trim().parse().ok())
        {
            super::process::kill_group(group);
        }
        self.end(&Ended::Lost)?;
        Ok(RunState::Lost)
    }

    /// The run's state as [`Run::state`] sees it, changing nothing: a run whose keeper is gone without a record is
    /// lost, but neither recorded as such nor killed.
    ///
    /// # Errors
    ///
    /// Returns an error when the run's files cannot be read.
    pub fn peek(&self) -> io::Result<RunState> {
        Ok(match self.check()? {
            Check::Known(state) => state,
            Check::Abandoned(_) => RunState::Lost,
        })
    }

    fn check(&self) -> io::Result<Check> {
        if let Some(ended) = self.ended()? {
            return Ok(Check::Known(ended.into()));
        }
        // Holding the lock keeps a keeper that is still starting from starting while this decides.
        let Some(lock) = self.lock_unkept()? else {
            return Ok(Check::Known(RunState::Running));
        };
        // The keeper ends the run before letting go of the lock.
        if let Some(ended) = self.ended()? {
            return Ok(Check::Known(ended.into()));
        }
        if std::fs::read_to_string(self.dir.join("pid")).is_err() && self.age()? < STARTING {
            return Ok(Check::Known(RunState::Running));
        }
        Ok(Check::Abandoned(lock))
    }

    fn age(&self) -> io::Result<Duration> {
        let created = std::fs::metadata(self.dir.join("run.json"))?.modified()?;
        Ok(created.elapsed().unwrap_or_default())
    }
}

/// What [`Run::check`] found: the run's state, or that its keeper is gone without recording an end, with the
/// keeper's lock held so that none starts meanwhile.
enum Check {
    Known(RunState),
    Abandoned(Lock),
}

impl From<Ended> for RunState {
    fn from(ended: Ended) -> Self {
        match ended {
            Ended::Exited { code } => Self::Exited { code },
            Ended::Failed { message } => Self::Failed { message },
            Ended::Lost => Self::Lost,
        }
    }
}

/// The runs directory.
pub struct Store {
    dir: PathBuf,
}

impl Store {
    #[must_use]
    pub fn new(dir: PathBuf) -> Self {
        Self { dir }
    }

    /// Records a new run under the next number, and removes runs that ended long ago.
    ///
    /// # Errors
    ///
    /// Returns an error when the run cannot be recorded.
    pub async fn create(&self, meta: &Meta) -> Result<Run, Error> {
        std::fs::create_dir_all(&self.dir)?;
        let _lock = Lock::exclusive(self.dir.join("lock")).await?;
        let next = self.dir.join("next");
        let id = match std::fs::read_to_string(&next) {
            Ok(text) => text.trim().parse().unwrap_or(1),
            Err(err) if err.kind() == io::ErrorKind::NotFound => 1,
            Err(err) => return Err(err.into()),
        };
        write_private(&next, (id + 1).to_string().as_bytes())?;
        let run = Run {
            id,
            dir: self.dir.join(id.to_string()),
        };
        std::fs::create_dir(&run.dir)?;
        write_json(&run.dir.join("run.json"), meta)?;
        self.collect();
        Ok(run)
    }

    /// # Errors
    ///
    /// Returns an error when there is no such run.
    pub fn open(&self, id: u64) -> Result<Run, Error> {
        let dir = self.dir.join(id.to_string());
        if dir.join("run.json").is_file() {
            Ok(Run { id, dir })
        } else {
            Err(Error::Invalid(format!("there is no run {id}")))
        }
    }

    /// `initiator`'s runs, oldest first.
    ///
    /// # Errors
    ///
    /// Returns an error when the runs directory cannot be read.
    pub fn list(&self, initiator: &str) -> io::Result<Vec<RunInfo>> {
        let mut runs: Vec<RunInfo> = self
            .all()?
            .into_iter()
            .filter_map(|run| {
                let meta = run.meta().ok().filter(|meta| meta.initiator == initiator)?;
                let state = run.state().ok()?;
                Some(RunInfo {
                    run: run.id,
                    checkout: meta.checkout,
                    argv: meta.exec.argv,
                    started: meta.started,
                    state,
                })
            })
            .collect();
        runs.sort_by_key(|info| info.run);
        Ok(runs)
    }

    /// Every run, in no particular order.
    ///
    /// # Errors
    ///
    /// Returns an error when the runs directory cannot be read.
    pub fn all(&self) -> io::Result<Vec<Run>> {
        match std::fs::read_dir(&self.dir) {
            Ok(entries) => Ok(entries
                .filter_map(|entry| Run::at(entry.ok()?.path()).ok())
                .collect()),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(err) => Err(err),
        }
    }

    /// Removes runs that ended more than [`RETENTION`] ago, unless a client is watching them.
    fn collect(&self) {
        let Ok(runs) = self.all() else { return };
        for run in runs {
            let ended =
                std::fs::metadata(run.dir.join("exit.json")).and_then(|meta| meta.modified());
            if ended.is_ok_and(|ended| ended.elapsed().unwrap_or_default() > RETENTION)
                && !run.watched().unwrap_or(true)
                && let Err(err) = std::fs::remove_dir_all(&run.dir)
            {
                tracing::warn!(%err, run = run.id, "cannot remove an old run");
            }
        }
    }
}

/// Seconds since the Unix epoch.
#[must_use]
pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn read<T: DeserializeOwned>(path: &Path) -> io::Result<Option<T>> {
    match std::fs::read(path) {
        Ok(bytes) => serde_json::from_slice(&bytes)
            .map(Some)
            .map_err(|err| io::Error::new(io::ErrorKind::InvalidData, err)),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

fn write_json<T: Serialize>(path: &Path, value: &T) -> io::Result<()> {
    write_private(path, &serde_json::to_vec(value).map_err(io::Error::other)?)
}

#[cfg(all(test, unix))]
mod tests {
    use std::os::unix::process::{CommandExt, ExitStatusExt};

    use super::*;

    fn meta(initiator: &str) -> Meta {
        Meta {
            initiator: initiator.to_owned(),
            checkout: Some("repo-1".to_owned()),
            dir: PathBuf::from("/"),
            cwd: PathBuf::from("/"),
            exec: Exec {
                argv: vec!["sleep".to_owned(), "30".to_owned()],
                cwd: String::new(),
                tty: false,
                stdin: true,
                cols: 80,
                rows: 24,
            },
            started: now(),
            synced_snapshot: None,
        }
    }

    #[tokio::test]
    async fn runs_without_a_keeper_are_lost_and_their_commands_killed() -> Result<(), Error> {
        let dir = tempfile::tempdir()?;
        let store = Store::new(dir.path().to_owned());
        let run = store.create(&meta("me")).await?;
        store.create(&meta("someone else")).await?;
        assert_eq!(
            run.state()?,
            RunState::Running,
            "a keeper may still be starting"
        );

        let mut command = std::process::Command::new("sleep")
            .arg("30")
            .process_group(0)
            .spawn()?;
        run.started(Some(command.id()))?;
        let keeper = Lock::exclusive(run.lock_path()).await?;
        assert_eq!(run.state()?, RunState::Running, "the keeper holds the run");

        drop(keeper);
        assert_eq!(run.state()?, RunState::Lost);
        assert_eq!(command.wait()?.signal(), Some(9), "what was left is killed");
        assert_eq!(run.ended()?, Some(Ended::Lost));

        let listed = store.list("me")?;
        assert_eq!(
            listed
                .iter()
                .map(|info| (info.run, &info.state))
                .collect::<Vec<_>>(),
            [(run.id, &RunState::Lost)]
        );
        Ok(())
    }
}
