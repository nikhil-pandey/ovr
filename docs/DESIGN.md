# ovr: run your builds over there

Status: design proposal.

```sh
ovr bigbox -- cargo test -p engine
ovr arm64 -- bazel test //services/...
ovr winbox -- dotnet build -c Release
ovr bigbox                       # interactive shell in the synced checkout
ovr -d bigbox -- cargo bench     # start in the background; attach, follow, or kill it later
ovr get bigbox target/doc out/   # copy files back; unchanged ones are skipped
```

`ovr HOST -- CMD...` runs `CMD` on `HOST` against your **local, uncommitted** working tree, streams the output
back as if it ran locally, and returns the remote exit code. `HOST` is either something `ssh HOST` understands or a
machine that has dialed in to your initiator. There is nothing to configure.

The remote checkout behaves like the local one. Run as many commands against it at once as you would in local
terminals; each new run brings the checkout up to date with your latest edits, under whatever is already running.
A run belongs to the host, not to the connection: when the network, the initiator, or an overloaded host drops the
connection, the command keeps running and `ovr` picks it up again where it left off.

## Problem

Large Bazel, Cargo, and .NET builds saturate a laptop. Most developers have a bigger machine somewhere (cloud VM,
dev box, Linux box under the desk, Windows workstation), but the only easy way to use it is to move the whole
workflow onto it. `ovr` keeps editing local and sends the heavy work elsewhere with one command.

Constraints that shape the design:

- **Hosts are reached one of two ways.** Over SSH when the host accepts it, or by the host dialing **out** to your
  initiator when it does not. Windows workstations, machines behind NAT, locked-down boxes, and CI runners are the
  second kind. Overlay networks such as Tailscale make the initiator reachable from anywhere, and where none reaches,
  `ovrd` can open a tunnel; `ovr` does not care which.
- **Bandwidth may be limited.** Sync sends deltas, never whole trees.
- **Mixed platforms.** macOS, Linux, and Windows on arm64 and x86-64, on either side. You pick a host whose OS and
  architecture match your target; `ovr` does not pick for you.

## Principles

- **No configuration.** No project file and no user file. The only state is what `ssh` already has, the pairing
  and tunnel records created by `ovr pair`, and the trust rules added by `ovr trust`. A few environment variables
  move where files live (see [Files](#files)); none is needed.
- **No environment forwarding.** The remote command sees the remote user's login environment, nothing from the
  initiator. Credentials never leave the machine by accident.
- **Git decides what is sent.** Tracked and untracked files are sent; `.gitignore`d files are never sent. Build
  outputs, `node_modules/`, `.venv/`, secrets in ignored files: none of it leaves the initiator.
- **No checks.** No doctor, no size limits, no policy. If the command fails remotely, you see the same error you
  would see locally.
- **Builds stay warm.** Each host keeps a persistent checkout per repository, so `target/`, `bazel-out`, `bin/`, and
  `obj/` survive between runs and incremental builds stay incremental.
- **Like local.** Concurrent runs share one checkout, edits land under running commands, and a run ends when its
  command does or when you stop it, never because a connection dropped.

## Non-goals

- Distributing one build across machines (Bazel remote execution does that).
- Cross-OS builds; pick a host whose OS matches.
- Host selection, pools, load balancing. You name the host.
- Two-way sync or remote editing. Use your editor's remote mode for that.
- Provisioning machines, SSH keys, networks, or tunnel accounts. Tunnels use a provider CLI you already have.
- Keeping CI jobs alive. A runner serves for as long as its job runs, no longer, unless the job asks the action to
  hold it for a while.

## Two binaries

The **initiator** is the machine you run `ovr` on, usually your laptop; **hosts** are the machines that run the
commands.

| Binary | Where it runs | Job |
|---|---|---|
| `ovr` | initiator | The CLI: every command you type on your own machine. Snapshots the tree and hands the run to the local `ovrd` over a Unix socket (named pipe on Windows). Starts `ovrd serve` on demand if it is not running. |
| `ovrd` | initiator **and** every host | The server. On the initiator it owns connections to hosts and runs jobs through them. On a host it is the agent: kept running over an SSH session, or dialing out to the initiator; it is also every command you type on a host. |

The split is by role: `ovr` is everything you type on your own machine, `ovrd` everything you type on a host. A
command for one role never starts the other role's server.

The CLI knows nothing about transports. The server knows nothing about Git working trees. Hosts of both kinds look
identical above the transport layer.

## Command surface

```
# On your machine, the initiator
ovr [-d|--detach] [-n|--no-sync] HOST [-- CMD...]
                            run CMD on HOST (no CMD: login shell in the synced checkout); --detach: in the
                            background; --no-sync: without syncing, in the checkout as the host has it
ovr hosts                   list every host: paired, and trusted and SSH hosts while connected
ovr ps [HOST]               list runs: running, and finished in the last 7 days
ovr attach HOST [RUN]       reconnect a terminal to a run (default: the latest running), as if started here
ovr logs HOST [RUN]         print a run's output (default: the latest run), following it until the run ends
ovr kill HOST RUN...        kill runs' whole process trees
ovr get HOST SRC... DEST    copy files and trees from HOST to DEST on this machine; see Copying files back
ovr clean [HOST...|--all]   remove yours not in use on HOSTs; without HOST, agents downloaded here for other versions
ovr pair [PROVIDER]         print a one-shot command for a host that must dial in; PROVIDER opens a tunnel first
ovr unpair HOST             forget a paired host and close its connection; runs already there keep going
ovr tunnel                  list open tunnels and the command that points a paired host at each
ovr tunnel close PROVIDER   close a tunnel that `ovr pair` opened
ovr trust [RULE]            trust workloads matching RULE to dial in without pairing; list the rules and how to dial
ovr untrust RULE            stop trusting workloads matching RULE
ovr status                  this initiator's fingerprint, listening address, tunnels, trust rules, hosts, and files

# On a host
ovrd connect ADDR FP-CODE   pair with the initiator at ADDR and keep serving it (printed by `ovr pair`)
ovrd connect [ADDR]         keep serving the initiator it paired with, at ADDR from now on if given
ovrd connect ADDR github:FP in a GitHub Actions job: serve the initiator with fingerprint FP while the job runs
ovrd disconnect             stop serving at login and forget the paired initiator; runs already here keep going
ovrd status                 the paired initiator, whether `ovrd connect` is connected, the login service, and runs
ovrd clean                  remove every initiator's checkouts and finished runs not in use on this machine

# Internal, hidden from help
ovrd serve                  the initiator server; started by `ovr`
ovrd agent                  the agent over SSH; started by the initiator server
ovrd keep DIR               a run's keeper; started by the agent
```

`ovr` and `ovrd` without arguments print their help, and their `--help` and that of most subcommands end with
examples.

- `HOST` is a dialed-in host's name (its hostname, numbered if taken, as shown by `ovr hosts`) or an SSH destination:
  an alias from `~/.ssh/config`, `user@hostname`, or a hostname. Dialed-in names win if both match. Subcommand names
  win over host names; reach a host called `ps` as `user@ps`.
- `--` is required before `CMD`, so it is always clear where `ovr`'s arguments end and the command begins.
  Everything after it is passed through verbatim, including flags (`ovr box -- cargo build --release`). Anything
  else after `HOST` is an error that suggests `--`.
- The remote command runs in the same directory relative to the repository root as your current directory, so
  `cd crates/engine && ovr box -- cargo test` does what you expect.
- `-n` (`--no-sync`) runs without syncing: no snapshot, no pack, no reset, no collection. The command runs in this
  repository's checkout as the host has it, including whatever builds left there and tracked files the next sync
  would restore, so `ovr -n box -- cat Cargo.lock` shows what the build rewrote. It does not lock the checkout
  against syncs from other terminals. When the current directory is not in that checkout, the run fails and says to
  sync first.
- Outside a Git repository there is nothing to sync, so `ovr HOST -- CMD` behaves as with `--no-sync`, and the
  command runs in the host's **base directory**: the host user's home, or the workspace of a [trusted
  workload](#trusted-workloads). A `--no-sync` run whose checkout the host does not have yet runs there too, after a
  warning naming the base directory and, if any, the directory below the repository root that it does not apply there.
- The remote command's exit code is returned unchanged; a command killed by a signal reports `128 + signal`.
  Failures in `ovr` itself exit with `125`, following the `docker run` convention.
- `RUN` is the number the host gives each run, shown by `ovr ps`. `ovr -d` (`--detach`) prints it and exits `0` once
  the command has started. `attach` and `logs` exit with the run's code once it ends, so `ovr logs box 12 && deploy`
  works. Without `RUN`, `logs` takes this initiator's most recently started run on `HOST`, whatever its state, and
  `attach` the most recently started one still running, failing when there is none; either names the run it chose on
  stderr, as in `ovr: run 14 on box`. `kill` takes one or more runs, reports each it cannot kill, carries on, and
  exits `125` if any failed.
- Runs belong to the initiator that started them: `ovr ps` lists only this initiator's runs. Without `HOST` it asks
  every dialed-in host and every SSH host with an open connection, and names on stderr the paired hosts it skipped
  because they are offline, as in `winbox, macmini: offline, not listed`.
- `ovr hosts` lists every host this initiator can name, sorted by kind and then name:

  ```
  NAME                           KIND     STATE    PLATFORM        SINCE
  winbox                         paired   online   windows/x86_64  2h
  macmini                        paired   offline  -               3d
  nikhil-pandey/ovr/ci/123/test  trusted  online   linux/x86_64    4m     CI on main, https://github.com/...
  bigbox                         ssh      online   linux/x86_64    12m
  ```

  `KIND` is `paired`, `trusted`, or `ssh`. Paired hosts are always listed; trusted hosts and SSH hosts only while
  connected, so an SSH host appears once a command has used it and goes when its connection closes; `~/.ssh/config`
  is never read. `SINCE` is how long a host has been connected, or how long ago an offline paired host was last
  connected. `ovrd` keeps that only in memory, so after it restarts an offline host shows `-` until it has connected
  once. A trusted host's row ends with what it serves, as in [Names](#trusted-workloads).
- `ovr clean HOST...` removes this initiator's checkouts and finished runs from each host, and agents of other
  versions uploaded there. Without `HOST` it cleans what this machine keeps as an initiator: agents downloaded for
  other versions. `--all` does both, for every host with an open connection. On a host, `ovrd clean` removes every
  initiator's checkouts and finished runs there, and agents of other versions uploaded to it, without contacting
  or starting an initiator server. See [Cleaning up](#cleaning-up).
- `ovr status` and `ovrd status` report state and check nothing: no probes, no verdicts, exit `0` whatever the
  state. `ovr status` asks the local `ovrd`, starting it as any `ovr` command does, for this initiator's
  fingerprint, the address `ovr pair` would print while it listens, open tunnels, trust rules, how many paired hosts
  are online and how many trusted and SSH hosts are connected, counted from the list `ovr hosts` shows, and its
  directories and `ovrd.log`, marking those an
  `OVR_*` variable moved. `ovrd status` reads only the host's own files, so it never starts an initiator server or
  connects anywhere: the host's name and fingerprint, the paired initiator's address and fingerprint, whether
  `ovrd connect` is running and connected (for how long, or the last failure), whether the login service is
  installed and enabled, `connect.log`, the checkouts directory and its size, and every initiator's runs there.
- `ovr get` exits `0` when everything was fetched, `1` when something could not be, and `125` when `ovr` itself
  fails. See [Copying files back](#copying-files-back).
- `ADDR` is `host:port`, or a tunnel: `cloudflare:HOSTNAME`, `devtunnel:ID`, or `tailcat:ADDRESS`. `PROVIDER` is
  `cloudflare`, `devtunnel`, or `tailcat`. `ovrd connect ADDR FP-CODE --foreground` pairs and serves without
  installing anything at login, for CI runners and other short-lived hosts.

## Architecture

```
 Initiator                                                Hosts
 ┌──────────────────────────────────────────────┐
 │ ovr HOST -- cargo test                       │         ┌───────────────────────────────────────┐
 │   snapshot tree ──► thin pack                │  ssh    │ linux-box                             │
 │   │ unix socket                              │ ───────►│   ssh HOST ovrd agent                 │
 │   ▼                                          │         │   <checkouts>/<owner>/<repo>-<key>/   │
 │ ovrd                                         │         └───────────────────────────────────────┘
 │   ├─ ssh hosts: spawn ssh, upload agent      │
 │   └─ dialed-in hosts: TLS listener :7420     │  TLS    ┌───────────────────────────────────────┐
 │        paired keys, name ─► connection       │ ◄─dials─│ winbox                                │
 │                                              │   out   │   ovrd connect <initiator> FP-CODE    │
 │ one agent protocol over either stream        │         │   <checkouts>\<owner>\<repo>-<key>\   │
 └──────────────────────────────────────────────┘         └───────────────────────────────────────┘
```

Every run is **one stream** to the host's agent: handshake, sync, execution, and terminal I/O travel over it.
Each host has one long-lived connection to its agent, multiplexed into a channel per run: an SSH session that
`ovrd` keeps alive between runs, or the host's own TLS connection for dialed-in hosts. Above that the two are
indistinguishable.

The agent does not own the commands it starts. Each run has its own small **run keeper** process on the host that
holds the command, its terminal, and its output log (see [Runs](#runs)). Streams, connections, and agents can all
come and go; a new agent finds the keepers already running and serves them again.

## Transports

### SSH

`ovrd` runs `ssh -T HOST .cache/ovr/bin/ovrd-<version> agent`, inheriting everything in `~/.ssh/config`: jump
hosts, `ProxyCommand`, keys, certificates, Tailscale SSH. The agent answers with a `BANNER` naming its version and
platform. If the binary is missing, `ovrd` runs `uname -sm`, uploads the matching `ovrd` over SFTP (its own
executable when the platforms match, otherwise the release archive for that target, downloaded once and cached in
the initiator's cache directory), and retries. Nothing is installed by hand, and version skew is impossible: both
ends are always the same build. Output before the banner is reported as a noisy shell startup file.

The agent process is the connection: `ovrd` multiplexes every run to that host over its stdio, and closes it ten
minutes after the last attached run ends or detaches. Closing it, or losing it, does not touch running commands;
their keepers carry on, and the next connection's agent finds them. This needs no `ControlMaster`, so a Windows
initiator gets the same warm path. SSH's `ServerAliveInterval` probes notice a vanished host within a minute.

### Dial-in

For hosts that cannot accept SSH, including every Windows workstation:

```
 initiator$ ovr pair
 run this on the host within 10 minutes:
   ovrd connect 100.64.0.10:7420 2bc272ae...fc000972-7KQX-M4RT

 winbox> ovrd connect 100.64.0.10:7420 2bc272ae...fc000972-7KQX-M4RT
 paired with 100.64.0.10:7420; serving as winbox
```

- `ovrd` on the initiator listens on `:7420` only once something can dial in: from its start when a host is paired,
  a trust rule exists, or a tunnel is open, and otherwise from the first `ovr pair` or `ovr trust RULE`, which fail
  rather than print an address nothing answers when the port cannot be bound. Once listening, it listens until it
  exits; an `ovrd` making way for another version stops listening at once, and the new one waits a few seconds for
  the port.
- Each side has a self-signed Ed25519 certificate; every connection is TLS 1.3 and each side checks the other's
  certificate fingerprint, so **both keys are pinned**. `ovr pair` prints one argument, `FP-CODE`: the initiator's
  fingerprint and a one-shot code. The host runs `ovrd connect ADDR FP-CODE` once: right after the TLS handshake it
  checks that the initiator presents `FP`, and refuses before sending anything if not; only then does it send its
  hostname and the code, and the initiator records the host's fingerprint under the name it answers with. So the code
  goes only to the real initiator: whoever is in the path, a tunnel provider included, sees nothing derived from it to
  guess offline, and like anyone who finds the address can only guess codes online. Codes are single-use and expire
  after ten minutes, and five wrong guesses revoke every outstanding code. The identity and pairing records live in
  the data directory (see [Files](#files)); they are a record, like `known_hosts`, not configuration.
- The port may face the internet through a tunnel, so `ovrd` bounds concurrent handshakes: the TLS handshake and
  the first message's read must finish within 10 seconds, and at most 64 connections across its listeners may be at
  that stage at once; more are closed as soon as they are accepted. Once the first message arrives the slot is free
  again, before admission, and admitted hosts are not limited. This protects `ovrd`'s resources, not availability:
  a flood can keep hosts from connecting until its connections time out, and they retry.
- Both ends send a heartbeat on the connection every 15 seconds and close it after 45 seconds without one, so a
  vanished peer is noticed within a minute even through a tunnel or proxy, where TCP keepalive only probes the
  nearest hop, which stays up.
- After pairing, `ovrd connect` keeps serving: it reconnects when the initiator sleeps or moves networks, and only
  ever accepts jobs from the initiator it paired with. Retries back off from one second to at most two seconds
  between a failed attempt and the next for a `host:port` address, and to at most ten for a tunnel, where each
  attempt restarts the provider's local forwarder. This caps only the retry wait, not recovery time: connection
  attempts retain their 10-second timeout, heartbeat failure detection can take 45 seconds, and the CLI has its
  own reconnect backoff. At info level, only changes in the failure reason are logged; repeated identical failures
  are debug events. Pairing installs it to start at login as
  the logged-in user (Scheduled Task on Windows, a `launchd` agent on macOS, a `systemd --user` unit on Linux),
  never as SYSTEM or root. Restarting or removing the service leaves run keepers alone: `KillMode=process` on
  Linux, a session of their own on macOS, and on Windows leaving the task's Job Object where it allows. The service
  keeps the `PATH` and `OVR_*` directory variables it was
  installed from, so it finds tunnel CLIs wherever the user installed them and its files where the user moved them;
  a Scheduled Task reads the user's persistent environment instead. With `--foreground`, or where no service
  manager is available, it serves in the foreground instead and installs nothing. A Linux host that should serve without a login session needs
  `loginctl enable-linger`.
- `ovrd connect ADDR` without a code moves a paired host to a new address of the same initiator. It needs no code
  because the pinned key, not the address, identifies the initiator: the host accepts the new address only once the
  initiator there presents that key.
- The host is addressable by the name it paired under, which `ovrd connect` prints and `ovrd status` shows: its
  hostname, or while another paired host has that name, the first free of `NAME-2`, `NAME-3`, and so on, as in
  `ovr winbox -- dotnet test`. Pairing the same host again, as known by its key, keeps its name whatever it is
  called now. `ovr hosts` lists it as `paired`, online with its platform and for how long, or offline and when it was
  last seen while `ovrd` has been running.
- While it serves, `ovrd connect` records whether it is connected, since when, and the last failure in
  `connect.json` beside `connect.log`, and removes it when it stops; `ovrd status` shows it, and ignores a record
  left by an `ovrd connect` that no longer holds its lock.
- A host serves one initiator. `ovrd connect ADDR FP-CODE` with another initiator's token replaces the pairing and
  says so: the earlier initiator lists the host as offline until it runs `ovr unpair NAME`, `NAME` being the name
  the host paired under, which the host records and `ovrd status` shows. Pairing or moving while another `ovrd connect`
  serves fails before anything changes, unless the one serving is the login service, which pairing restarts.
- `ovr unpair winbox` forgets the host and closes its connection. Runs already there keep going, but this initiator
  no longer reaches them; the host's `ovrd connect` keeps dialing in and is refused until it is paired again.
- `ovrd disconnect` on the host is the other side: it stops and removes the login service, which stops its
  `ovrd connect`, and forgets the paired initiator, so a later `ovrd connect` must pair again. Run keepers,
  checkouts, and the host's identity stay, and runs keep going: removing the service leaves keepers alone, as
  restarting it does. An `ovrd connect` started in a terminal is left serving, and said to be. The initiator lists
  the host until `ovr unpair` runs there. With nothing installed or paired, it says so and succeeds.
- Reachability is the network's job. On Tailscale, `100.x.y.z` is the initiator's stable address and the WireGuard
  layer already authenticates peers; the pinned keys are defense in depth and also make the design work over any
  other overlay, a plain LAN, or a tunnel.
- Dial-in works for any host, not just Windows. A Linux box behind NAT with no SSH server runs the same command.

### Tunnels

When no network path reaches the initiator, as for a CI runner or a machine on another network without an overlay,
`ovrd` opens one with a tunnel provider's CLI: `cloudflared` for Cloudflare quick tunnels, `devtunnel` for
Microsoft Dev Tunnels, or `tailcat` for Tailcat.

```
 initiator$ ovr pair cloudflare
 run this on the host within 10 minutes:
   ovrd connect cloudflare:quiet-river-delta.trycloudflare.com 2bc272ae...fc000972-7KQX-M4RT

 runner$ ovrd connect cloudflare:quiet-river-delta.trycloudflare.com 2bc272ae...fc000972-7KQX-M4RT --foreground
 paired with cloudflare:quiet-river-delta.trycloudflare.com; serving as runner
```

- **A tunnel only carries bytes.** Pinned mutual TLS runs end to end through it, and a pairing host checks the
  initiator's fingerprint before it sends the code, so the provider sees ciphertext and connection metadata, cannot
  pose as either side, and like whoever finds the public address can do no more than a stranger on the same LAN.
  Tunnels are therefore opened for anonymous access: no provider account, token, or other credential appears in any
  printed command or log, and `ovr` never handles a provider login. The pairing code in the printed command is a
  secret until it is redeemed or expires; `ovrd connect` never echoes it in an error. The initiator needs the
  provider's CLI installed, and for Dev Tunnels logged in; the host needs the CLI installed.
- **The initiator's `ovrd` owns the tunnel.** `ovr pair PROVIDER` opens a tunnel to `:7420` unless one for that
  provider is already open, then prints the host's command with the tunnel's address. From then on `ovrd` restarts
  the provider's CLI when it exits and reopens the tunnel whenever `ovrd` starts, once it holds `:7420`, so the
  tunnel outlives the terminal that asked for it and never forwards to another process on the port. Only `ovr tunnel close PROVIDER` closes it, which also deletes what `ovrd` created at
  the provider; if that deletion fails, the tunnel stays open. Open tunnels are recorded in the data directory as
  soon as they are created at the provider, so none is forgotten.
- **The host's `ovrd connect` owns the forwarder.** Given a tunnel address, it starts the provider's local forwarder
  on a free port, dials through it, and restarts it on every reconnect. The forwarder lives and dies with
  `ovrd connect`, so the one printed command is all a host needs, whether it serves at login or in a CI job.
- **Tailcat.** The initiator generates a private Tailcat key in the ovr data directory and fixes the relay region
  at creation. Its address survives restarts. Closing the tunnel deletes the key. Tailcat serves only the TCP
  dial-in port. Hosts use ephemeral Tailcat keys and a forwarder on an OS-assigned loopback port. Traffic can
  take a direct WireGuard path or use a DERP relay. Both sides need the Tailcat CLI. Neither needs an account.
  ovr disables Tailcat's optional pre-shared key so the printed address contains only public connection details.
  Pairing and pinned TLS authenticate the peers.
- **Addresses.** A Dev Tunnel keeps its ID across restarts, so paired hosts reconnect on their own; it suits hosts
  that stay. Should the provider lose it, as when it expires unused, `ovrd` creates a new one in its place. A Cloudflare quick tunnel gets a new hostname whenever it restarts, for example when the initiator
  reboots; it suits short-lived hosts such as CI runners. `ovr tunnel` shows each tunnel's current address with the
  `ovrd connect ADDR` command that moves a paired host to it.
- **CI runners.** `--foreground` serves for as long as the job runs and installs nothing. When the job ends, its
  runs end with it. A runner that should connect on every run, without a fresh code each time, is a
  [trusted workload](#trusted-workloads) instead.

### Trusted workloads

A pairing code is single-use and expires in ten minutes, and an ephemeral host keeps nothing from one run to the
next, so CI runners would need a fresh code every time. Instead, the initiator can trust a **workload** that an
identity provider vouches for. GitHub Actions is the only provider so far.

```
 initiator$ ovr trust github:nikhil-pandey/ovr
 trusting github:nikhil-pandey/ovr
 ...
   gh variable set OVR_ADDR --repo nikhil-pandey/ovr --body devtunnel:quiet-river-x1y2z3
   gh variable set OVR_INITIATOR --repo nikhil-pandey/ovr --body 2bc272ae...fc000972
```

```yaml
jobs:
  build:
    permissions:
      id-token: write
    steps:
      - if: failure() || runner.debug == '1'
        uses: nikhil-pandey/ovr@vX.Y.Z   # as `ovr trust` prints it
        with:
          addr: ${{ vars.OVR_ADDR }}
          initiator: ${{ vars.OVR_INITIATOR }}
          hold: 30m
```

- **Rules.** `ovr trust github:OWNER/REPO` trusts the jobs of one repository, and `github:OWNER` those of every
  repository of an owner; `ovr untrust` removes a rule. Rules live in `trust.json` in the data directory. Names
  match without regard to case, as on GitHub, and the first token a rule admits records the owner's and
  repository's IDs, so that an account or repository created later under a released name is refused.
- **Tokens.** On every connection, the host asks the runner for a fresh OIDC token whose audience is
  `ovr:<initiator fingerprint>`, and sends it in a `FEDERATED` frame in place of the `BANNER`. The initiator checks
  the RS256 signature against GitHub's published keys (fetched when a token names one it has not seen, at most once
  a minute), then the issuer, audience, expiry, and rules. Tokens for any other audience are refused, so a token
  that unlocks anything else is never accepted, and one issued for this initiator is useless elsewhere. Nothing is
  stored on either side: no pairing record, and on the host no identity, which lives in memory for the process.
- **The fingerprint pins the initiator.** `github:FP` gives the host the initiator's fingerprint, which it checks
  before sending any token, as a paired host does. Neither the fingerprint nor the address is a secret, so the
  workflow carries none; GitHub does not let pull requests from forks request tokens.
- **Names.** A trusted host is named `OWNER/REPO/WORKFLOW/RUN/JOB`, after the repository, the run, and the job's ID in
  the workflow, as in `ovr nikhil-pandey/ovr/ci/57/build -- cargo test`. `WORKFLOW` is the workflow's name,
  lowercased, with a `-` for each run of other characters; `RUN` is the run's number, as GitHub shows it, with
  `.ATTEMPT` added on a re-run, as in `57.2`; all three come from the verified token, while the job's ID comes from
  the runner, and a job without one is refused. So concurrent runs never share names. While another host holds or, for
  two minutes after disconnecting, keeps a name, the next gets `-2`, and so on; a host reconnecting under the same
  identity gets its name back. The jobs of a matrix share an ID, so that numbering follows the order they connect;
  `ovrd connect ADDR github:FP --name NAME` names a host `OWNER/REPO/WORKFLOW/RUN/JOB/NAME` instead, as in
  `nikhil-pandey/ovr/ci/57/build/windows`. The name contains `/`, so it can never be a paired host's or an SSH
  destination's, and `ovr hosts` lists it as `trusted` only while it is connected, with its workflow, branch, and a
  link to the run from the verified token, as in `CI on main, https://github.com/nikhil-pandey/ovr/actions/runs/ID`.
- **In the background.** Without `--foreground`, `ovrd connect ADDR github:FP` starts itself again in the
  background, logging to `connect-github.log` in the log directory, and returns at once. It retries with the usual
  backoff for as long as the job runs; the runner ends it with the job. A missing `id-token: write` permission is
  reported before it starts.
- **The action.** `action.yml` at the repository root installs the `ovrd` release matching its tag (else the latest)
  unless `ovrd` is on `PATH` and, on runners without it, the tunnel CLI the address needs, then runs `ovrd connect`,
  with `--name` from its `name` input, such as `${{ matrix.os }}`. Every failure is a warning, so the action never
  fails a job. With `hold` (`30m`, `1h`, `90s`; a bare number is minutes), its step keeps the job running for that
  long and shows the connection log; without it, the runner serves only while the job's later steps run. Gating the
  step on `failure() || runner.debug == '1'` connects only when a job fails or is re-run with debug logging. To
  reach the runner while the job runs and still keep it afterwards, use the action twice: first without `hold`, and
  as the last step with it, perhaps gated on `failure()`. The second use finds the first's connection, which lasts
  until the job ends, and only holds, so the host keeps its name.

  ```yaml
  jobs:
    build:
      permissions:
        contents: read
        id-token: write
      strategy:
        matrix:
          os: [ubuntu-latest, windows-latest]
      runs-on: ${{ matrix.os }}
      steps:
        - uses: actions/checkout@v7
        # Connect at the start; the runner serves in the background while the next steps run.
        - uses: nikhil-pandey/ovr@vVERSION
          with:
            addr: ${{ vars.OVR_ADDR }}
            initiator: ${{ vars.OVR_INITIATOR }}
            name: ${{ matrix.os }}
        - run: make test
        # At the end, keep the job, and so the runner, for 30 minutes if a step failed.
        - if: failure()
          uses: nikhil-pandey/ovr@vVERSION
          with:
            addr: ${{ vars.OVR_ADDR }}
            initiator: ${{ vars.OVR_INITIATOR }}
            hold: 30m
  ```

  `VERSION` is the release `ovr trust` prints. Keep only the first use to reach the runner while the job runs, or
  only the second, gated on `failure() || runner.debug == '1'` as `ovr trust` suggests, to connect just to debug.
- **The job's tree.** On a trusted GitHub Actions host, runs without a checkout start in the job's
  `GITHUB_WORKSPACE` instead of the home directory, so a held runner is one command from what the job left:
  `ovr OWNER/REPO/ci/57/build -- cat test-results/report.txt` from outside a repository. Paired and SSH hosts use the
  home directory, even when they happen to run on a CI runner.
- **Reaching the initiator.** `ovr trust` prints the open tunnel's address if there is one, the Dev Tunnel first,
  then Tailcat, as both keep their addresses; a Cloudflare quick tunnel gets a new address when it restarts. Repository or
  organization variables let workflows share the address and fingerprint.

Nothing about the initiator-side `ovrd` is tied to a laptop; the same server can run on an always-on VM later
(see Milestones). It usually runs on your laptop because that needs no additional machine.

## Efficiency

The budget for a warm run is: **one network round trip + a few milliseconds + the command itself**. Nothing else is
allowed on the critical path. Every decision below exists to hit that.

### What is sent

- **Trees, not history.** The remote never needs your Git history; it needs the files. A snapshot is a
  **parentless commit** over the working tree, so the first sync sends exactly the working tree (compressed, ~size of
  a source tarball), never the repository's history. A ten-year monorepo costs the same as a fresh one.
- **Thin packs, not bundles.** New objects go out as `git pack-objects --thin --shallow --stdout --revs` with input
  `<snapshot>\n^<base>\n...`, one line for each of up to four bases: the distinct snapshots the host confirmed most
  recently. Snapshots have no parents, so `--shallow` is what makes the bases' trees and blobs count as already
  sent; without it every changed sync would resend the whole tree. Objects in any base are left out, so switching
  branches `A -> B -> A` sends nothing on the return. Thin packs may delta against objects the receiver already has, so editing one line of a 1 MB file sends a few bytes of
  delta, not a recompressed blob. The remote runs `git index-pack --stdin --fix-thin`, which writes a pack directly;
  no loose objects, no `git fetch`, no refs negotiation. The host logs each sync with its checkout, the bytes
  received, and how long receiving and applying took.
- **Nothing when nothing changed.** If the snapshot equals one of the bases, no pack is built and zero bytes of sync
  cross the wire; the exec request goes immediately.
- **Already compressed.** Pack data is zlib-compressed by Git, so SSH compression is disabled and the TLS transport
  does no compression either.
- **`.gitignore` is the filter.** `git add -A` skips ignored files, so `target/`, `bazel-*`, `bin/`, `obj/`,
  `node_modules/` never get hashed, packed, or sent.
- **No pre-packing.** There is nothing to prepare in the background. On a warm run the only new objects are the
  blobs you just edited, and `pack-objects --thin` reuses the deltas and compressed blobs already in your local
  packs for everything else; `git gc --auto` has effectively pre-packed the repository for us. The one large
  transfer, the first sync to a host, is bounded by the working tree itself and cannot be shrunk without seeding
  from `origin`, which would reintroduce remote credentials and configuration. It happens once per host and is
  accepted.

### How the snapshot is built

1. `ovr` keeps its **own index** at `.git/ovr/index`, seeded by copying `.git/index` on first use and kept
   between runs. Your real index is never read again and never written.
2. With `GIT_INDEX_FILE` pointing at it and `core.untrackedCache=true`, run `git add -A`. The index carries stat
   data and the untracked-directory cache from the previous run, so an unchanged file costs one `lstat` and an
   unchanged directory costs one `stat`. Only files whose stat changed are rehashed. Where Git's builtin fsmonitor
   is available (macOS, Windows) and enabled in the repository, `git add` uses it and the walk disappears entirely.
3. `git write-tree`, then `git commit-tree <tree>` with no parent. Nothing touches your branches, `HEAD`, stash, or
   reflog; snapshots are reachable only from `refs/ovr/`, and all but the bases of each host are collected by your
   normal `git gc`.

Concurrent `ovr` invocations in one repository take snapshots one at a time under a lock on `.git/ovr/lock`, which
also numbers them: each snapshot gets the next value of a counter kept beside the index. The number travels with
the snapshot as `seq`, so the host can tell which of two snapshots reflects your later edits however the network
orders them.

### How a run is sequenced

```
 t0  ovr: connect to ovrd socket; ovrd: open/reuse host stream ────────┐  (overlaps the snapshot)
 t0  ovr: snapshot: add -A, write-tree, commit-tree                    │
 t1  HELLO{checkout, seq, bases, snapshot} ────────────────────────────►┼─► agent: WELCOME{ok | rebase{have}}
 t1  PACK frames (speculative, vs bases) ─────────────────────────────►┼─► agent: index-pack as frames arrive
 t2  EXEC{argv, cwd, tty, stdin, cols, rows} ─────────────────────────►┼─► agent: apply, SYNCED, start keeper, ATTACHED{run}
     ◄── OUT/ERR frames ... ◄── EXIT{code} ────────────────────────────┘
```

- **Speculative send.** `ovr` records, per host and checkout, the last four distinct snapshots the host confirmed
  with `SYNCED`, most recent first, as refs `refs/ovr/bases/<host>/<checkout>/<0-3>`, so your local `git gc` cannot
  prune a delta base out from under the next run (losing it would silently degrade to a full-tree send). A
  confirmed snapshot moves to the front, so repeating a run takes no other base's slot, and the least recent falls
  off. It assumes the host still has every base and streams the thin pack immediately after `HELLO` without waiting
  for the reply. The agent answers `WELCOME` as soon as it reads `HELLO`. Without bases (first contact) the pack is
  already full and the answer is `ok`.
- **The host keeps the bases too.** Applying a snapshot makes it the most recent of the checkout's four
  `refs/ovr/kept/<0-3>`, under the apply lock and before `SYNCED`, even when a newer snapshot stays checked out. The
  refs keep the snapshots from collection, so the two sets usually match. They need not, as when a `SYNCED` is
  lost; a mismatch costs a recovery, never a pack against a missing base.
- **Base recovery.** When the host lacks any base, as after a lost `SYNCED` or a deleted checkout, it answers
  `rebase{have}`, naming the newest snapshot the checkout applied (recorded in its `.git/ovr-applied`) if it still
  has it, and discards the speculative pack and its `EXEC`. The client then sends a thin pack against `have`, once
  it has checked that `have` is an object ID of a commit it still has; nothing at all when `have` is this run's
  snapshot; and otherwise, as when the checkout is gone or `git gc` pruned `have` locally, a full pack. Then it
  sends `EXEC` again. After such a sync `ovr` drops the bases it sent and records the snapshot and `have` first,
  keeping only bases that concurrent runs confirmed since. The common case pays zero extra round trips; a stale
  base pays one, and usually a small pack.
  Reading applied state takes the apply lock, so a concurrent reset cannot leave recovery reading a partial record.
  From base validation through applying the received snapshot, each sync holds a shared `.git/ovr-gc.lock`;
  automatic collection takes it exclusively. Concurrent syncs still receive and apply without waiting for each
  other's transfers, and cannot lose an accepted or offered base to automatic collection, even when a concurrent
  sync evicts it from the kept snapshots.
- **A failed sync keeps the bases.** An error before `SYNCED` leaves the initiator's recorded bases alone: the host
  may have applied the snapshot before the reply was lost, and a concurrent run may just have recorded a newer base.
  The next run's `HELLO` lets the host tell. Concurrent runs read and rewrite the bases under a lock per host and checkout in
  the common Git directory's `ovr/bases/`, held only for that, and rewrite them in one ref transaction, so neither
  loses the other's. Cleaning uses the same locks, including when removing another worktree's bases.
- **Without syncing.** `ovr -n`, or any run outside a repository, sends `ENTER{initiator, checkout?}` and `EXEC`
  together, so it costs one round trip and, inside a repository, one `git rev-parse` to name the checkout. The agent
  claims the checkout, if it exists, as `ATTACH` does, and never creates one; its warnings come as `ERR` frames before
  `ATTACHED`, as a sync's do.
- **Pipelined.** `EXEC` follows the pack on the same stream, so the agent starts the command the moment checkout
  finishes without another exchange.
- **Connections outlive runs.** SSH agents stay up for ten minutes; dial-in connections stay up indefinitely. A
  warm run never pays a TCP or TLS handshake, let alone a jump host. Runs, in turn, outlive connections; see
  [Runs](#runs).
- **Overlapped.** Opening the host stream and building the snapshot run concurrently.
- **Failures mid-sync are heard.** An agent that fails while the pack is still arriving, say on a full disk,
  answers `ERROR` and then reads and discards the rest of the stream, and the client listens to the agent while
  it sends. Either side alone keeps a pack larger than the stream's window from stalling forever on a host that
  stopped reading.
- **Nothing to record when nothing changed.** After `SYNCED`, `ovr` rewrites the host's refs only when that changes
  them, so an unchanged tree runs no `git update-ref`.
- **Timed.** The client emits `debug` events for the wall-clock time from starting the run to `ATTACHED` and for
  each phase: opening the host stream, waiting for the snapshot lock, building the snapshot, looking up the bases,
  producing and sending each pack (with its bytes, and whether it was full or cut short by `rebase`), receiving
  `SYNCED`, recording the bases, and receiving `ATTACHED`. Events carry the host, plus the checkout and snapshot
  sequence during sync, and the run number once attached, to match the host's log.
  Phases overlap, so they do not add up to the total, and time until `SYNCED` includes the host's work. The CLI
  installs no subscriber, so its output is unchanged; to see them, run the developer example
  `cargo run --release -p ovr --example timing -- HOST -- CMD... 2> timings.log`, whose stderr mixes the events
  with the command's. Put an `ovrd` of the same version on `PATH` first; the example is built in `examples/`,
  not beside the server binary.

### How the remote applies it

Receiving packs does not take the apply lock. Applying holds a per-checkout lock for the reset and submodule
update, never while a command runs. Commands already running in the checkout keep running while it changes under
them, exactly as they would when you save files locally mid-build. A connection that drops mid-apply does not
interrupt it: the agent lets the sync reach its next read or write, so Git is never killed holding its lock files,
and `.git/ovr-applied` is replaced whole.

1. `git index-pack --stdin --fix-thin` streams the pack straight into `.git/objects/pack/`.
2. `git reset --hard` to the newest snapshot the checkout has seen: this run's, or a higher `seq` already applied
   by a concurrent run, so a run that arrives late never rolls your edits back. Git rewrites only files whose index
   entry or stat data differ, so a one-file edit rewrites one file and its mtime, and everything else keeps its
   timestamps. Cargo, Bazel, and MSBuild see exactly the changed inputs. Deleted files are removed; `.gitignore`d
   outputs are never touched because they are not in either tree. Tracked files the host changed, for example a
   build rewriting a lockfile, are restored even when the snapshot itself is unchanged: the initiator is the source
   of truth.
   When another Git process holds `.git/index.lock`, the reset retries every 100 ms for up to 2 seconds, then fails
   the sync with Git's error and advice to wait for that process or, once none remains, remove the lock. The apply
   lock only coordinates `ovr`'s own syncs, so the agent cannot tell a live writer from an abandoned lock and never
   removes it. Only Git's report that the lock file already exists counts, read with `LC_ALL=C`; other failures to
   create it, such as permissions or a read-only filesystem, fail the sync at once with Git's error.
3. Reflogs are off in the checkout, so a snapshot becomes unreachable once it is neither checked out nor among the
   four kept. After a command whose run synced exits, its keeper runs `git gc --auto` unless a sync or another
   collection holds the object lock. Runs without a sync collect nothing: they leave the checkout alone, and the base
   directory may be any repository of the host user's. Collection stays under that lock until Git finishes, alongside draining clients; a new sync waits
   for an already-running collection before validating its bases.

The remote never runs `git clean`. The reset already removes files that left the snapshot, and anything the build
creates that is not tracked stays, exactly as it would locally.

### The wire

- Frames are `len:u32le, kind:u8, payload`, where `len` covers the kind and payload, read and written with
  `tokio-util`'s length-delimited codec. Control messages (`HELLO`, `ENTER`, `WELCOME`, `EXEC`, `SYNCED`, `RESIZE`,
  `CONSUMED`, `EXIT`, `ATTACH`, `ATTACHED`, `KILL`, `RUNS`, `RUN_LIST`, `CLEAN`, `CLEANED`, `GET`, `HAVE`, `ENTRY`,
  `NOTE`, `DONE`, and `BANNER`/`ACCEPT`/`PAIR` on connection setup) are small JSON.
  Data frames (`PACK`, `OUT`, `ERR`, `IN`, `DATA`) carry raw bytes, up to 64 KiB each, and are what the stream is
  made of.
- One connection to a host carries many runs as independent [yamux](https://github.com/libp2p/rust-yamux) streams
  with per-stream flow control, so a slow terminal on one run never stalls another. On a dial-in connection the
  host opens the first stream for heartbeats, before any run.
- The same frames flow `ovr → ovrd` over the local socket and `ovrd → agent` over SSH or TLS; `ovrd`
  forwards them without parsing the data frames.
- PTY output is read in large chunks and forwarded as-is; no line buffering, no re-encoding. Build output
  throughput is bounded by the transport, which comfortably exceeds any terminal.
- Backpressure never reaches the command: its keeper always drains output into the run's log. An attached client is
  fed live and, when it falls behind, catches up from the log under the stream's flow control. After the command
  exits, output drains until the terminal or pipes have been idle for a second, so a client gets everything while a
  leftover build server holding them open does not hang the run. When `ovr`'s own stdout closes, as in
  `ovr box -- yes | head`, it kills the run, as `SIGPIPE` would locally.
- Input has its own window: the client sends stdin only while less than 1 MiB is unconsumed, and the agent reports
  with `CONSUMED` as the command takes it. The agent therefore always keeps reading frames, and both sides relay
  input and output concurrently, so a command that ignores its input and a terminal that stops reading output never
  hold up Ctrl-C or each other.

### Checkout location

The checkout lives at `<checkouts>/<owner>/<repo>-<key>` (see [Files](#files)), where `<owner>` is the first 16
hex digits of the initiator's fingerprint, `<repo>` is the basename of the local repository root, and `<key>` is a
short hash of the initiator's identity and that root's absolute path. Every run from the same local checkout shares one remote checkout; another initiator, another clone, or another
Git worktree gets its own, so they never overwrite each other. Moving the local repository starts a fresh, cold
checkout. The path is stable, so incremental state (`target/`, Bazel's output base, `obj/`) and
path-keyed caches such as sccache stay valid across runs. Submodules are fetched by the host from their
URLs with the host user's credentials; the checkout has no `origin`, so relative submodule URLs do not resolve, and
a failed update is shown as a warning before the command runs. Git LFS content is not sent.

### Cleaning up

Checkouts stay as a warm cache until removed; finished runs go after seven days. `ovr clean HOST` removes yours from a
host sooner, and `ovrd clean` on a host everyone's. Neither touches what is in use:

- A checkout being synced is claimed: the stream holds a shared lock on `<checkouts>/.locks/<owner>/<name>` from the
  start of a sync or an `ENTER` until its run is recorded and attached. Cleaning takes that lock exclusively without
  waiting, so such a checkout is kept with its runs, and a sync that starts meanwhile waits for the clean.
- A run is kept, with its checkout if it has one, while it is running, while its keeper is still serving the end to
  clients, and while a client follows or replays it: the stream holds a shared lock on the run's `watch` file, which
  cleaning and the seven-day expiry test without waiting.
- A checkout is moved into `<checkouts>/.trash` before it is deleted, so one that cannot be removed whole, such as on
  Windows while a leftover build server holds a file open, stays intact and is reported as in use. Whatever could not
  be deleted from the trash is retried by the next clean.
- Agents uploaded over SSH for other versions are removed from the host's `~/.cache/ovr/bin`. On the initiator,
  `ovr clean` without `HOST` removes agents downloaded for other versions.
- For each host cleaned, `ovr` forgets the bases it recorded for that host in the current repository, so the next
  run sends everything without guessing first, including when some checkouts were kept because they were in use.
  Other repositories find out from the host's `WELCOME`.

Each target prints what it removed, the bytes freed, and each checkout it kept. Identity, pairings, tunnels, and logs
are never removed.

## Copying files back

`ovr get HOST SRC... DEST` brings test reports, crash dumps, generated trees, and host-side logs back from any host,
including dialed-in ones without SSH. It has a stream of its own, so nothing passes through a keeper's log or shows
in `ovr ps`, and it never syncs: run what writes the files first.

- **Like `cp -R`, but stable.** Each `SRC` lands as `DEST/<name of SRC>`, and `DEST` is created if missing. Only a
  single file is renamed: with one `SRC` that turns out to be a file, and a `DEST` that is not a directory and does
  not end in a separator, it is copied *as* `DEST`. A directory never is, unlike with `cp`, so the same command lands
  it in the same place whether `DEST` exists yet or not, and resumes. A nameless `SRC` such as `.` or `~` lands its
  contents in `DEST`. Two sources with the same name, ignoring case on Windows and macOS, or one named `.git`, are
  refused before connecting; a file that several globs match is always sent, and the last source wins.
- **Where `SRC` is.** Any path the host user can read. A relative one starts from this repository's checkout, in the
  same directory as here; outside a repository, or before the first sync, from the base directory, which the host
  then names first, as `-n` does. `~` is the host user's home, expanded by the agent. A source that cannot be read is
  reported with the path it was looked for at, and the rest carry on.
- **Globs.** `*`, `?`, `[...]`, `{a,b}`, and `**` are matched by the agent. Matches keep their path below the glob's
  literal prefix, so `bazel-testlogs/**/test.xml` into `logs/` yields `logs/<package>/<target>/test.xml`. Both `/`
  and `\` separate components and never escape; Windows hosts match without regard to case.
- **What is fetched.** Everything named, `.gitignore`d or not, except `.git` directories. A named `SRC` and a glob's
  prefix follow symlinks, as `cp -RH` does, since Bazel's `bazel-*` are symlinks; inside a tree symlinks are copied
  as symlinks. FIFOs, sockets, and devices are skipped with a note.
- **Output.** A progress line on a terminal, then `fetched 37 files (412 unchanged) to out/, 18.2 MiB sent as 2.1 MiB
  in 0.9 s`. Ctrl-C (exit `130`) or a lost connection stops the copy; files already written are whole, and the same
  command resumes.

```
 ovr ──► GET{initiator, checkout?, cwd, sources} HAVE[...] ... HAVE[] ──► agent: walk the sources
     ◄── ENTRY ◄── DATA ... DATA[] ◄── NOTE ◄── ... ◄── DONE{unchanged}       ──► CONSUMED{bytes} ...
```

- **Only what changed.** While connecting, `ovr` lists what is already where each source lands, and sends it as
  `HAVE` batches right behind `GET`, with no round trip between. The agent skips every file listed with the same size
  and modification time, rsync's quick check; the client stamps each file it writes with the host's time, and NTFS's
  100 ns still matches. Filesystems that keep only seconds, such as FAT, fetch their files again every time rather
  than risk skipping a change made within a second. Everything else is an `ENTRY` with a `/`-separated
  path relative to its source, followed for a file by its content in `DATA` frames and an empty `DATA`. `NOTE`
  reports what was not sent, and during a file means it is discarded.
- **Compression.** All `DATA` is one zstd stream at level 3, flushed after each file, so similar small files compress
  together and compressed ones cost almost nothing. Walking, reading, and compressing run on one blocking thread a few
  frames ahead of the network. `get` takes none of the locks a sync takes.
- **Pacing.** Everything a host sends shares the queues of its one connection, so a bulk transfer would delay every
  run's frames behind it. The agent therefore sends `DATA` only while unacknowledged bytes stay below twice the
  link's bandwidth-delay product, from the best recent delivery rate and the lowest round trip, with a 256 KiB floor;
  the client acknowledges with `CONSUMED` as it writes. That fills the link and keeps at most about one round trip of
  `get`'s data queued in front of anything else.

### Writing safely

A host is not necessarily trustworthy, so every entry is untrusted input:

- **Plain names only.** No empty, `.`, or `..` component and nothing absolute; on a Windows initiator also nothing
  Windows forbids or treats as a device. Names Git would take for `.git` are never written.
- **Never through a symlink.** Every directory below `DEST` is checked with `lstat` and created by `ovr`, so a host
  cannot send `link -> ~` and then `link/.bashrc`, nor make `DEST` itself a symlink. A `DEST` you name may be one.
- **Whole files.** Each file is written under a private temporary name beside its destination, stamped, and renamed
  into place. Existing files and symlinks are replaced, and a file keeps the permissions it had here; a directory in
  the way of a file, or the reverse, fails that entry, and nothing local is deleted. Windows initiators skip symlinks
  with a note.

## Agent

The agent is `ovrd` on the host, whether spawned over SSH or resident via `ovrd connect`. It syncs checkouts, starts
runs, and relays their I/O; the commands themselves belong to [run keepers](#runs).

- **Exec:** argument vector, working directory relative to the checkout (ignored in the base directory), terminal
  size. No shell string, so no
  quoting problems on any OS. On Unix the argument vector is run through the user's login shell
  (`$SHELL -l -c 'exec "$@"'`) so the host's `PATH` and toolchains are the ones the user sees. Nothing from the
  initiator's environment is forwarded; terminal runs get `TERM=xterm-256color`.
- **Terminal:** when `ovr` runs in a terminal, the keeper creates a pseudo-terminal (`openpty` on Unix, ConPTY on
  Windows); otherwise stdout and stderr stay separate pipes, so `ovr box -- cargo metadata | jq` works. Input, resize,
  and interrupt frames flow the other way. Colors, progress bars, and interactive prompts work.
- **Lifetime:** the command runs in its own process group on Unix and in a Job Object on Windows. Ctrl-C, read as
  a key in raw mode or as a signal otherwise, is forwarded as an interrupt: `^C` on the terminal, ahead of pending
  input, `SIGINT` to the process group, or, for a Windows command without a terminal, which has no equivalent
  signal, terminating its Job Object. A second Ctrl-C stops the run: its whole process tree is killed at once and
  `ovr` exits `130`. `ovr kill` does the same from anywhere. Processes a command leaves behind after exiting
  normally, such as build servers, are left alone. ConPTY cannot start a command suspended, so on Windows a
  terminal command is assigned to its job just after starting.
- **Concurrency:** runs in the same checkout run side by side, as in several local terminals. Only applying a
  snapshot is serialised, briefly (see [How the remote applies it](#how-the-remote-applies-it)).

## Runs

A run is owned by its keeper on the host, never by a stream, a connection, or an agent. Losing any of those is a
disconnect, not a stop.

- **Starting a run.** If the connection drops after `EXEC` may have reached the host but before `ovr` receives
  `ATTACHED`, the command may already have started. `ovr` suggests checking `ovr ps HOST` before running it again.
- **Keeper.** Each command is started through a keeper: `ovrd` itself in an internal mode, detached from the agent
  (its own session on Unix, outside the agent's Job Object on Windows where that job allows it), so killing the
  agent or its SSH session leaves it running. The keeper holds the command's process group or Job Object, its
  pseudo-terminal, and the run directory, and serves the run's frames on a socket in that directory (a named pipe
  on Windows). A new agent finds running keepers through their directories. Keepers are a few megabytes, so under
  memory pressure the kernel's OOM killer picks the build over its keeper.
- **Run directory.** `runs/<n>/` in the host's state directory (see [Files](#files)) holds the exec request, the
  checkout (none for a run in the base directory), the snapshot its sync checked out (none for a run without a sync), the initiator identity that started it, the start time, the output
  log (`out`, plus `err` for runs without a terminal), and, once the command ends, its exit code. The snapshot is the
  one the run sent or a newer one a concurrent run had already applied; the agent logs it with the run's number. It
  is diagnostic context only: another sync may change the checkout before the command starts, and the snapshot's
  objects are not retained for replay. Logs keep the last 32 to 64 MiB of each stream; offsets count from the start
  of the run, so a client always knows what it missed. Finished runs are removed after seven days, or by
  `ovr clean HOST` from the initiator or `ovrd clean` on the host.
- **Reconnect.** When a run's stream breaks, `ovr` says so on stderr, reconnects with backoff, and sends
  `ATTACH{run, out, err}` with the byte offsets it already has; the keeper replays the rest and continues live. A
  terminal run gets the current window size. Input typed while disconnected is dropped rather than replayed late.
  Ctrl-C while reconnecting leaves the run alone and exits `125` after printing the `ovr attach` command to resume
  it. The same holds when the initiator sleeps or `ovr` itself is killed: `SIGHUP` and `SIGTERM` disconnect, they do
  not stop, and `ovr ps` finds the run later.
- **Background.** `ovr -d` syncs and starts a run exactly as a foreground run does, prints its number, and exits.
  Without a terminal, `ovr -d` sets `stdin` to false in `EXEC`. The host starts the command with null stdin even
  if `ATTACHED` never arrives, and the keeper ignores later `IN` frames. Foreground runs and all pseudo-terminal
  runs set `stdin` to true so attached clients can send input. There is no detach key: start a run with `-d`, or
  close the terminal running it.
- **Attach and logs.** `ovr attach` resumes a run as if it had been started there: output from where the log
  begins, input, resize, Ctrl-C, and the exit code. Any number of clients may attach; all see the output, input is
  interleaved, and the most recent to attach or resize sets the terminal size. `ovr logs` prints the log and
  follows it until the run ends, without input; Ctrl-C stops following and leaves the run alone. Both take a run
  number, or without one choose from this initiator's runs as `ovr ps HOST` lists them: `logs` the most recently
  started, `attach` the most recently started that is still running.
- **State.** `ovr ps` shows each run's host, number, checkout (`-` for none), command, age, and state: `running`, `exited CODE`,
  or `lost`. A run is lost when its keeper dies without recording an exit; the agent then kills the run's process
  group, and on Windows the Job Object has already ended it.
- **Upgrades.** Run directories are plain files, so `ps` and `logs` work across `ovrd` versions. Attaching needs a
  keeper of the same build; older keepers run to completion and are then listed like any other finished run.

## Windows

Windows works as a host (via dial-in) and as the initiator.

- **Host:** `ovrd connect` installed as a Scheduled Task at logon. Job Objects, ConPTY,
  `core.longpaths=true` set on the checkout. `cargo`, `bazel`, and `dotnet` locate their toolchains themselves;
  `ovr` runs no `vcvars` or setup scripts.
- **Initiator:** `ovrd` listens the same way and the CLI talks to it over a named pipe. The snapshot applies
  `.gitattributes` normalisation, so a Linux host receives the same content a real commit would. The console uses
  raw mode and VT output, and a control handler turns Ctrl-C into an interrupt frame instead of killing `ovr`.

## Build caches

`ovr` does not configure caching, but stable checkout paths and persistent ignored directories make the standard
tools effective: Cargo's `target/`, Bazel's output base, and MSBuild's `obj/` all stay warm on the host. Shared
caches such as sccache or bazel-remote are a per-host concern and work unchanged.

## Security

- Hosts come only from the command line, explicit pairing, and trust rules; `ovrd` never discovers or scans
  anything.
- Tunnels are transport only and anonymous by design: authentication is the pinned mutual TLS inside them, so a
  tunnel's public address is not a secret, and no provider credential is ever printed or logged.
- SSH hosts: authentication and host verification are OpenSSH's, using your existing configuration.
- Dial-in hosts: mutual TLS 1.3 with keys pinned at pairing. The pairing command carries the initiator's
  fingerprint, so a host sends its code only to that initiator, and a man in the middle gets nothing to guess
  offline. A host serves only the initiator it paired with; the initiator accepts only hosts it paired, each under
  its own name. Pairing codes are one-shot, expiring, and rate-limited. Concurrent TLS handshakes and first-message
  reads are capped and time out; a flood through a public tunnel can still delay hosts until it stops. An initiator
  with nothing paired, trusted, or tunnelled opens no port.
- Trusted workloads: the same TLS, with the initiator pinned by the fingerprint the host is given, and the host
  admitted by a provider token for this initiator's audience that a trust rule matches. Anyone who can run a trusted
  workflow can make a host appear, but a host only receives work: a trusted host is named `OWNER/REPO/WORKFLOW/RUN/JOB`,
  never a paired host's name, and runs nothing until you send it something.
- Dial-in agents run as a normal user. Commands run in a checkout or in the host user's base directory.
- No environment is forwarded, so local tokens and keys cannot leak into the remote process.
- `.gitignore`d files never leave the initiator, and neither does Git history: hosts hold only snapshots.
- Commands travel as argument vectors and the SSH agent binary is uploaded over SFTP, so there is no shell
  injection surface.
- Checkouts live under one root per host, one directory per initiator, and can be deleted at any time; the next run
  recreates them.
- A host can write to the initiator's disk only through `ovr get`, only below the `DEST` you name, and only as
  [Writing safely](#writing-safely) allows. On the host, `get` reads what its user can, which any command sent there
  can already do.
- Run directories, logs included, and keeper sockets are private to the host user. `ovr ps` shows only the
  current initiator's runs, but that is a convenience, not a boundary: every run belongs to the host user.

## Files

`ovr` and `ovrd` follow each platform's conventions on the initiator and on hosts:

| | Linux | macOS | Windows |
|---|---|---|---|
| Identity, pairings, tunnels, trust rules, locks | `~/.local/share/ovr` | `~/Library/Application Support/ovr` | `%LOCALAPPDATA%\ovr\data` |
| Downloaded agents | `~/.cache/ovr` | `~/Library/Caches/ovr` | `%LOCALAPPDATA%\ovr\cache` |
| Logs | `~/.local/state/ovr` | `~/Library/Logs/ovr` | `%LOCALAPPDATA%\ovr\data` |
| Runs (hosts) | `~/.local/state/ovr/runs` | `~/Library/Application Support/ovr/runs` | `%LOCALAPPDATA%\ovr\data\runs` |
| Checkouts (hosts) | `~/.local/share/ovr/checkouts` | `~/Library/Application Support/ovr/checkouts` | `%LOCALAPPDATA%\ovr\data\checkouts` |
| Socket | `$XDG_RUNTIME_DIR/ovr`, else logs | `~/Library/Application Support/ovr` | named pipe |

XDG variables are honoured on Linux. On every platform, absolute paths in these variables move a directory; empty
or relative values are ignored:

| Variable | Moves |
|---|---|
| `OVR_DATA_DIR` | identity, pairings, tunnels, trust rules, locks; checkouts and the macOS and Windows socket and runs follow |
| `OVR_CACHE_DIR` | downloaded agents |
| `OVR_STATE_DIR` | logs, and runs at `runs/` beneath it |
| `OVR_CHECKOUTS` | checkouts, for example onto a fast NVMe disk: `OVR_CHECKOUTS=/nvme/ovr` |

They are read where the files are: on a host by its `ovrd`. Set them where that `ovrd` starts: in the shell that runs
`ovrd connect`, which records them in the login service; as user environment variables on Windows; and for SSH hosts
where a non-interactive `ssh HOST env` shows them. `ovr` and the local `ovrd` must see the same values.

Checkouts can be deleted at any time, by hand, with `ovr clean HOST` from the initiator, or with `ovrd clean` on the
host; the next run sends everything again. Some build tools reject paths with spaces, which macOS's default has, and
MSBuild still trips on Windows paths beyond 260 characters; `OVR_CHECKOUTS` moves checkouts to a short path for
those. SSH hosts keep the agent at `~/.cache/ovr/bin/`, resolved by the host's own shell
before `ovrd` runs.

## Implementation

- Rust. Two binaries from one workspace: `ovr` (CLI) and `ovrd` (server, agent, dial-in client).
- Crates: `clap`, `miette`, `tokio` + `tokio-util` (framing), `yamux` (multiplexing), `serde_json`, `rustls` +
  `rcgen` + `ring`, `zstd` and `globset` (`ovr get`), `process-wrap` (process groups, Job Objects), `portable-pty`,
  `crossterm`, `directories`, `nix`
  (signals), `windows-sys` (ConPTY Job Objects, console control). File locks are `std::fs::File::lock`, unlocked
  explicitly before the file is closed: a process another thread is spawning shares the open file until it execs, so
  closing alone could leave the lock held for that long.
- Uses the system `ssh`, `git`, and tunnel CLIs (`cloudflared`, `devtunnel`, `tailcat`); reimplements none of them.
- Prebuilt binaries for macOS, Linux, and Windows on arm64 and x86-64.

## Milestones

1. **Prototype.** A shell script doing snapshot commit, thin pack, `index-pack` + `read-tree` over `ssh -tt` to one
   Linux host, to measure bytes and latency per run.
2. **Core.** `ovr` + `ovrd` on the initiator, agent protocol over SSH with SFTP bootstrap, delta sync, PTY and
   exit-code passthrough on Linux and macOS.
3. **Dial-in.** `ovr pair` / `ovrd connect`, pairing, mutual TLS, reconnect, `ovr hosts`.
4. **Windows.** Windows agent (Job Objects, ConPTY, paths, Scheduled Task install) and Windows initiator.
5. **Tunnels.** `ovr pair PROVIDER` with Cloudflare quick tunnels, Dev Tunnels, and Tailcat, tunnel addresses and
   `--foreground` for `ovrd connect`, and heartbeats on dial-in connections.
6. **Trusted workloads.** `ovr trust` with GitHub Actions OIDC, `ovrd connect ADDR github:FP` in the background,
   and the GitHub action.
7. **Copying files back.** `ovr get` with the quick check, one zstd stream, pacing, and safe writes.
8. **Later, only if needed.** `ovrd` on an always-on VM shared by several people's machines, sending only the new end
   of grown logs, bringing back changes to tracked files, a remembered default host.

## Prior art

- **mainframer, cargo-remote.** Same sync-run pattern, but full-tree `rsync` per run, SSH only, and a Unix remote
  shell. `ovr` differs in Git-native delta sync, `.gitignore`-driven exclusion, dial-in hosts, and Windows.
- **Bazel remote execution, sccache-dist.** True distributed builds that need a worker mesh; complementary.
- **Nix remote builders, `docker buildx` SSH builders.** Same idea, scoped to one build system.
- **CI runners.** Outbound-only agents are the right shape, but not interactive; live output and Ctrl-C are the
  point of `ovr`.
- **Editor remote modes.** Best when working entirely on the remote; `ovr` keeps code and editor local.

## Open questions

- Tools that derive versions from Git history (Nerdbank.GitVersioning, MinVer, Bazel stamping with `git describe`)
  see a single parentless commit on the remote. Accept, or let them opt in to history by sending `HEAD` as the
  snapshot's parent when the remote already has it.
- Whether `ovrd` should also accept a Tailscale `whois` check on dial-in as an additional gate, or whether pinned
  keys alone are enough.
