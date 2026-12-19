//! Control messages. Each is the JSON payload of one [`FrameKind`](crate::FrameKind).

use serde::{Deserialize, Serialize};

/// `HELLO`: first frame of a new run. `bases` are the snapshots the client believes the host still has, most
/// recently confirmed first; the pack that follows leaves out everything they hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hello {
    /// The host's checkout for this initiator and local repository: `<repo>-<key>`.
    pub checkout: String,
    /// Orders the snapshots of one local repository; a checkout never goes back to a lower one.
    pub seq: u64,
    pub bases: Vec<String>,
    pub snapshot: String,
    /// The initiator starting the run, whose runs `ovr ps` lists.
    pub initiator: String,
}

/// `WELCOME`: the agent's answer to [`Hello`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Welcome {
    /// Every base is present; the speculative thin pack will be applied.
    Ok,
    /// A base is missing. The agent discards everything up to the first `EXEC`; the client follows it with a
    /// pack against `have`, the newest snapshot the checkout applied, or a full pack, and a second `EXEC`.
    Rebase { have: Option<String> },
}

/// `ENTER`: first frame of a stream that starts a run without syncing, in the checkout as the host has it or, when
/// there is none, in the host's base directory. `EXEC` follows at once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Enter {
    /// The initiator starting the run, whose runs `ovr ps` lists.
    pub initiator: String,
    /// This repository's checkout, `<repo>-<key>`, named as for [`Hello`]; `None` outside a repository.
    pub checkout: Option<String>,
}

/// `EXEC`: what to run once the snapshot is checked out, or, after [`Enter`], in the checkout as it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exec {
    /// Argument vector; empty opens a login shell.
    pub argv: Vec<String>,
    /// Directory relative to the checkout root, `/`-separated; ignored for a run in the host's base directory.
    pub cwd: String,
    /// Run under a pseudo-terminal; otherwise stdout and stderr are separate pipes.
    pub tty: bool,
    /// Accept input from clients. False only for detached runs without a terminal.
    pub stdin: bool,
    pub cols: u16,
    pub rows: u16,
}

/// `ATTACH`: first frame of a stream that resumes run `run`, with output from the given offsets onwards.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attach {
    pub run: u64,
    pub out: u64,
    pub err: u64,
}

/// `ATTACHED`: the run's output follows from these offsets, which are later than requested when the log no longer
/// holds the requested ones.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attached {
    pub run: u64,
    pub tty: bool,
    pub out: u64,
    pub err: u64,
}

/// `RUNS`: first frame of a stream that lists `initiator`'s runs; answered by [`RunList`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Runs {
    pub initiator: String,
}

/// `RUN_LIST`: runs on a host, oldest first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunList {
    pub runs: Vec<RunInfo>,
}

/// `CLEAN`: first frame of a stream that removes `initiator`'s checkouts and finished runs, and agents of other
/// versions; answered by [`Cleaned`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Clean {
    pub initiator: String,
}

/// `CLEANED`: what a clean removed, and what it left because it is in use.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cleaned {
    pub checkouts: u64,
    pub runs: u64,
    pub agents: u64,
    /// Bytes freed.
    pub bytes: u64,
    /// Checkouts left in place: syncing, or with a run still running.
    pub kept: Vec<String>,
}

/// What was removed, as in `removed 1 checkout, 2 runs, 0 agents; freed 1.5 GiB`.
impl std::fmt::Display for Cleaned {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let count = |n: u64, what: &str| format!("{n} {what}{}", if n == 1 { "" } else { "s" });
        write!(
            f,
            "removed {}, {}, {}; freed {}",
            count(self.checkouts, "checkout"),
            count(self.runs, "run"),
            count(self.agents, "agent"),
            crate::format_bytes(self.bytes)
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunInfo {
    pub run: u64,
    /// `None` for a run in the host's base directory.
    pub checkout: Option<String>,
    pub argv: Vec<String>,
    /// Seconds since the Unix epoch.
    pub started: u64,
    pub state: RunState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunState {
    Running,
    Exited {
        code: i32,
    },
    /// The command could not be started.
    Failed {
        message: String,
    },
    /// The keeper died without recording how the command ended.
    Lost,
}

/// As `ovr ps` lists it: `running`, `exited 0`, `failed`, or `lost`.
impl std::fmt::Display for RunState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Running => f.write_str("running"),
            Self::Exited { code } => write!(f, "exited {code}"),
            Self::Failed { .. } => f.write_str("failed"),
            Self::Lost => f.write_str("lost"),
        }
    }
}

/// `RESIZE`: the client's terminal changed size.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Resize {
    pub cols: u16,
    pub rows: u16,
}

/// `CONSUMED`: how much input, in total, the command has consumed or the agent has discarded, so the client may send
/// more; or, from a client fetching files, how many `DATA` bytes in total it has written, so the agent may send more.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Consumed {
    pub bytes: u64,
}

/// `GET`: first frame of a stream that copies files and trees from the host. `HAVE` frames follow at once.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Get {
    /// The initiator fetching, whose checkout relative sources are read from.
    pub initiator: String,
    /// This repository's checkout, `<repo>-<key>`, named as for [`Hello`]; `None` outside a repository.
    pub checkout: Option<String>,
    /// Directory relative to the checkout root, `/`-separated, that relative sources start from.
    pub cwd: String,
    /// The sources as given on the command line: host paths or globs.
    pub sources: Vec<String>,
}

/// One file the client already has, in a `HAVE` frame: a JSON list of these, under the frame limit. An empty list
/// ends the manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Have {
    /// Index of the source in [`Get::sources`].
    pub source: u32,
    /// As in [`Entry::path`].
    pub path: String,
    pub size: u64,
    pub mtime_ns: i64,
}

/// `ENTRY`: the next file, directory, or symlink of a source. A file's content follows as `DATA` frames, then an
/// empty `DATA` frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// Index of the source in [`Get::sources`].
    pub source: u32,
    /// `/`-separated and relative to the source itself, or to a glob's literal prefix; empty for the source itself.
    pub path: String,
    #[serde(flatten)]
    pub kind: EntryKind,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum EntryKind {
    File {
        size: u64,
        /// Modification time in nanoseconds since the Unix epoch, which the client stamps on its copy.
        mtime_ns: i64,
        exec: bool,
    },
    Dir,
    Symlink {
        target: String,
    },
}

/// `NOTE`: something of a source the host did not send. A note during a file means the file could not be read to
/// the end: the client discards it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Note {
    /// Index of the source in [`Get::sources`].
    pub source: u32,
    pub message: String,
    /// It could not be read, as opposed to being skipped on purpose; the fetch then exits `1`.
    pub failed: bool,
}

/// `DONE`: the last frame of a fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Done {
    /// Files not sent because the client's copy has the same size and modification time.
    pub unchanged: u64,
}

/// `EXIT`: the command finished; always the last frame of a successful run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exit {
    pub code: i32,
}

/// `ERROR`: the run failed before or around the command; the stream closes after it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Failure {
    pub message: String,
}

/// `REQUEST`: first frame from `ovr` to the local `ovrd`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    /// The client's package version; `ovrd` restarts itself when it differs.
    pub version: String,
    pub op: Op,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    /// Open a stream to `host`'s agent. After [`Response::Opened`] the socket carries it verbatim.
    Open { host: String },
    /// List paired hosts, and trusted and SSH hosts while connected.
    Hosts,
    /// Issue a pairing code, for an address through a tunnel from `tunnel` if given, which is opened first.
    Pair { tunnel: Option<Provider> },
    /// Forget the paired host `host` and close its connection; it is refused when it reconnects.
    Unpair { host: String },
    /// List open tunnels.
    Tunnels,
    /// Close the tunnel from `provider` and delete what `ovrd` created there.
    CloseTunnel { provider: Provider },
    /// Remove agents downloaded for other versions.
    CleanDownloads,
    /// Trust workloads matching `rule`, as in `github:OWNER/REPO`, to dial in without pairing; without one, list the
    /// rules.
    Trust { rule: Option<String> },
    /// Stop trusting workloads matching `rule`.
    Untrust { rule: String },
    /// Report the initiator's state.
    Status,
}

/// `RESPONSE`: the local `ovrd`'s answer to a [`Request`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Response {
    /// `initiator` identifies this initiator to hosts.
    Opened {
        initiator: String,
    },
    /// Sorted by kind, then name.
    Hosts {
        hosts: Vec<HostStatus>,
    },
    /// `token` is `FINGERPRINT-CODE`: this initiator's fingerprint and a pairing code.
    Pair {
        addr: String,
        token: String,
    },
    /// The host was forgotten; `disconnected` when its connection was open and is now closed.
    Unpaired {
        disconnected: bool,
    },
    Tunnels {
        tunnels: Vec<TunnelStatus>,
    },
    TunnelClosed,
    /// How many downloaded agents were removed, and the bytes they held.
    DownloadsCleaned {
        agents: u64,
        bytes: u64,
    },
    /// The trust rules, this initiator's fingerprint, and the address trusted workloads should dial.
    Trust {
        rules: Vec<String>,
        initiator: String,
        addr: String,
    },
    /// The initiator's state, as `ovr status` reports it.
    Status {
        /// This initiator's fingerprint, which hosts pin.
        fingerprint: String,
        /// The address `ovr pair` prints, while listening for dial-in hosts.
        listening: Option<String>,
        tunnels: Vec<TunnelStatus>,
        rules: Vec<String>,
        /// As [`Response::Hosts`] lists them.
        hosts: Vec<HostStatus>,
        /// The data, cache, and state directories, and `ovrd.log`.
        paths: Vec<Location>,
    },
    /// `ovrd` is a different version and is exiting; reconnect to start the matching one.
    Restart,
    Failed {
        message: String,
    },
}

/// A directory or file of `ovr`'s, and the `OVR_*` variable that moved it, if one did.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Location {
    pub name: String,
    pub path: String,
    pub moved_by: Option<String>,
}

impl Location {
    /// `path`, named `name`, which `var` moves when set.
    #[must_use]
    pub fn new(name: &str, path: &std::path::Path, var: &str) -> Self {
        Self {
            name: name.to_owned(),
            path: path.display().to_string(),
            moved_by: crate::paths::overridden(var).map(|_| var.to_owned()),
        }
    }
}

/// The path, then the variable that moved it, as in `/nvme/ovr  (OVR_CHECKOUTS)`.
impl std::fmt::Display for Location {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.path)?;
        match &self.moved_by {
            Some(var) => write!(f, "  ({var})"),
            None => Ok(()),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostStatus {
    pub name: String,
    pub kind: HostKind,
    /// Present while the host is connected.
    pub platform: Option<Platform>,
    /// Seconds since the Unix epoch: when the host connected, or for an offline paired host, when it was last
    /// connected, if since `ovrd` started.
    pub since: Option<u64>,
    /// What a trusted host serves, such as its workflow run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub about: Option<String>,
}

/// How the initiator reaches a host. Ordered as `ovr hosts` lists them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostKind {
    /// Dials in, paired with a code.
    Paired,
    /// Dials in with a token a trust rule admits.
    Trusted,
    /// Reached over SSH.
    Ssh,
}

/// As `ovr hosts` lists it: `paired`, `trusted`, or `ssh`.
impl std::fmt::Display for HostKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Paired => "paired",
            Self::Trusted => "trusted",
            Self::Ssh => "ssh",
        })
    }
}

/// A tunnel provider, whose CLI `ovrd` runs to reach the initiator from networks that cannot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Provider {
    /// Cloudflare quick tunnels, through `cloudflared`.
    Cloudflare,
    /// Microsoft Dev Tunnels, through `devtunnel`.
    Devtunnel,
    /// Tailcat, through `tailcat serve` and `tailcat forward`.
    Tailcat,
}

impl Provider {
    pub const ALL: [Self; 3] = [Self::Cloudflare, Self::Devtunnel, Self::Tailcat];

    /// The name used in commands and addresses, as in `cloudflare:HOSTNAME`.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Cloudflare => "cloudflare",
            Self::Devtunnel => "devtunnel",
            Self::Tailcat => "tailcat",
        }
    }
}

impl std::fmt::Display for Provider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.name())
    }
}

impl std::str::FromStr for Provider {
    type Err = String;

    fn from_str(name: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|provider| provider.name() == name)
            .ok_or_else(|| {
                format!("unknown tunnel provider {name:?}; use cloudflare, devtunnel or tailcat")
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TunnelStatus {
    pub provider: Provider,
    /// The address hosts dial, as in `cloudflare:HOSTNAME`; absent while the tunnel is starting or restarting.
    pub addr: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Platform {
    pub os: String,
    pub arch: String,
}

impl Platform {
    #[must_use]
    pub fn current() -> Self {
        Self {
            os: std::env::consts::OS.to_owned(),
            arch: std::env::consts::ARCH.to_owned(),
        }
    }
}

/// `BANNER`: first frame from a host agent, over SSH or after a dial-in TLS handshake.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Banner {
    pub version: String,
    pub protocol: u32,
    pub hostname: String,
    pub platform: Platform,
}

/// `PAIR`: a host redeeming a pairing code, sent only once the initiator presented the fingerprint the code came
/// with.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pair {
    pub hostname: String,
    pub code: String,
}

/// `FEDERATED`: a host that is not paired asks to serve as a workload its identity provider vouches for. `token`
/// is a JWT issued for the audience `ovr:<initiator fingerprint>`; `label` tells apart hosts of one workload, such
/// as the jobs of a GitHub Actions run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Federated {
    pub provider: String,
    pub token: String,
    pub label: String,
    pub banner: Banner,
}

/// `ACCEPT` in answer to [`Federated`]: the name the initiator gave the host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Accepted {
    pub name: String,
}

/// `PAIR_OK`: the name the initiator paired the host under: its hostname, with a number added while another paired
/// host has that name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PairOk {
    pub name: String,
}
