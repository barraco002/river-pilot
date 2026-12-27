//! Exhaustive table-driven tests for `Arc<HostedSession>` across ALL 10 hosted
//! entry points × 3 ending phases (`Before`, `During`, `JustBeforeFinalWrite`),
//! plus all earlier P0/P1 regression scenarios.

use std::{
    collections::{HashMap, HashSet},
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context, Result, anyhow};
use parking_lot::Mutex;
use river_pilot_harness::tools::{BoxFuture, Host};
use river_pilot_net::{
    Close, Endpoint, Options, SecretKey,
    settings::{Connections, Listen, Lookup, Relays},
};
use serde_json::json;
use tokio::{sync::Notify, time::timeout};

use super::{
    AclRecipient, AudienceKind, AuthDenyReason, DirectoryHost, DirectoryMutationAck, DirectoryPeer,
    DirectoryShare, DirectoryShareMutation, DirectorySnapshotShare, EndpointId,
    ExternalCallerIdentity, ExternalContextKind, ExternalReadThreadQuery, ExternalTeamAuthContext,
    ExternalTeamTransport, ExternalTurnInput, HostedSession, IrohTeamTransport, RecipientKind,
    RemoteRequestRoute, RemoteRoute, SharePermission, ShareTargetKind, TEAM_ALPN,
    TEAM_WIRE_VERSION, TeamDirectory, TeamPeerRecord, TeamPeersConfig, TeamProtocol, TeamRequest,
    TeamResponse, TeamSharingDb, UpsertShareInput, VerifiedAttestation, arm_welcome_gate,
    auth::set_test_external_read_mid_tx_hook,
    iroh_protocol::{deliver_result_idempotent, dispatch_rpc},
    iroh_transport::{
        DeliverOutcome, FlushAttState, HOSTED_PEER_TEST_ADDRS, OutboxPayload, ReplyCaller,
        TRANSPORTS, arm_before_deliver_send_gate, deliver_hosted_outbox_entry,
        sync_hosted_directory_routes_for_session,
    },
    read_frame, rpcs, sync_hosted_session, write_frame,
};
use crate::{
    agent::{EXTERNAL_SCOPE, Prepared, RiverPilotHost, SESSION, record_event},
    app::Core,
    delegation::{Caller, PeerKind},
    model::{Item, ItemKind, ItemState, RuntimeEvent, Status, Workspace},
    phone_endpoint::TeamDialLease,
    records::ThreadView,
    session_tests::core_at,
};

const WAIT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum HostedEntryPoint {
    InboundReadRpcs,
    InboundWarpSend,
    InboundDeliverResult,
    QueuedExternalTurn,
    OutboundPooledRetryRemint,
    OutboundWarpSend,
    HostedTurnWritesSettlement,
    HostedTurnTools,
    OutboundReplyFrames,
    HostedShareSyncMutations,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum EndPhase {
    Before,
    During,
    JustBeforeFinalWrite,
}

const ALL_ENTRY_POINTS: &[HostedEntryPoint] = &[
    HostedEntryPoint::InboundReadRpcs,
    HostedEntryPoint::InboundWarpSend,
    HostedEntryPoint::InboundDeliverResult,
    HostedEntryPoint::QueuedExternalTurn,
    HostedEntryPoint::OutboundPooledRetryRemint,
    HostedEntryPoint::OutboundWarpSend,
    HostedEntryPoint::HostedTurnWritesSettlement,
    HostedEntryPoint::HostedTurnTools,
    HostedEntryPoint::OutboundReplyFrames,
    HostedEntryPoint::HostedShareSyncMutations,
];

const ALL_PHASES: &[EndPhase] = &[
    EndPhase::Before,
    EndPhase::During,
    EndPhase::JustBeforeFinalWrite,
];

/// Compile-time exhaustiveness guard: adding a variant to `HostedEntryPoint`
/// without updating `ALL_ENTRY_POINTS` and the table dispatcher fails to compile.
fn entry_point_name(ep: HostedEntryPoint) -> &'static str {
    match ep {
        HostedEntryPoint::InboundReadRpcs => "inbound_read_rpcs",
        HostedEntryPoint::InboundWarpSend => "inbound_warp_send",
        HostedEntryPoint::InboundDeliverResult => "inbound_deliver_result",
        HostedEntryPoint::QueuedExternalTurn => "queued_external_turn",
        HostedEntryPoint::OutboundPooledRetryRemint => "outbound_pooled_retry_remint",
        HostedEntryPoint::OutboundWarpSend => "outbound_warp_send",
        HostedEntryPoint::HostedTurnWritesSettlement => "hosted_turn_writes_settlement",
        HostedEntryPoint::HostedTurnTools => "hosted_turn_tools",
        HostedEntryPoint::OutboundReplyFrames => "outbound_reply_frames",
        HostedEntryPoint::HostedShareSyncMutations => "hosted_share_sync_mutations",
    }
}

type Gate = (Arc<Notify>, Arc<Notify>);

struct MockHostedDir {
    id: &'static str,
    roots: Mutex<HashSet<PathBuf>>,
    owners: Mutex<HashMap<PathBuf, Option<String>>>,
    hosts_for_owner: Mutex<Vec<DirectoryHost>>,
    mint_token: Mutex<String>,
    mint_calls: AtomicUsize,
    sync_calls: AtomicUsize,
    verify_gate: Mutex<Option<Gate>>,
    mint_gate: Mutex<Option<Gate>>,
    resolve_gate: Mutex<Option<Gate>>,
    sync_gate: Mutex<Option<Gate>>,
    expired_once: Mutex<bool>,
}

impl MockHostedDir {
    fn new(id: &'static str) -> Arc<Self> {
        Arc::new(Self {
            id,
            roots: Mutex::default(),
            owners: Mutex::default(),
            hosts_for_owner: Mutex::default(),
            mint_token: Mutex::new("tok-initial".into()),
            mint_calls: AtomicUsize::new(0),
            sync_calls: AtomicUsize::new(0),
            verify_gate: Mutex::default(),
            mint_gate: Mutex::default(),
            resolve_gate: Mutex::default(),
            sync_gate: Mutex::default(),
            expired_once: Mutex::new(false),
        })
    }

    fn attach(&self, core: &Core, owner: Option<&str>) {
        self.roots.lock().insert(core.state.root.clone());
        self.owners
            .lock()
            .insert(core.state.root.clone(), owner.map(str::to_owned));
    }

    fn set_owner(&self, core: &Core, owner: Option<&str>) {
        self.owners
            .lock()
            .insert(core.state.root.clone(), owner.map(str::to_owned));
    }

    fn detach(&self, core: &Core) {
        self.roots.lock().remove(&core.state.root);
        self.owners.lock().remove(&core.state.root);
    }

    fn arm_gate(slot: &Mutex<Option<Gate>>) -> Gate {
        let g = (Arc::new(Notify::new()), Arc::new(Notify::new()));
        *slot.lock() = Some(g.clone());
        g
    }
}

impl TeamDirectory for MockHostedDir {
    fn id(&self) -> &'static str {
        self.id
    }
    fn is_available(&self, core: &Core) -> bool {
        self.roots.lock().contains(&core.state.root)
            && self
                .owners
                .lock()
                .get(&core.state.root)
                .is_some_and(Option::is_some)
    }
    fn owner_subject(&self, core: &Core) -> Option<Option<String>> {
        self.roots
            .lock()
            .contains(&core.state.root)
            .then(|| self.owners.lock().get(&core.state.root).cloned().flatten())
    }
    fn list_peers<'a>(&'a self, _: &'a Core) -> BoxFuture<'a, Result<Vec<DirectoryPeer>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn list_shares<'a>(&'a self, _: &'a Core) -> BoxFuture<'a, Result<Vec<DirectoryShare>>> {
        Box::pin(async { Ok(Vec::new()) })
    }
    fn resolve_owner_hosts<'a>(
        &'a self,
        _: &'a Core,
        _: &'a str,
        _: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Vec<DirectoryHost>>> {
        let gate = self.resolve_gate.lock().take();
        let hosts = self.hosts_for_owner.lock().clone();
        Box::pin(async move {
            if let Some((hit, go)) = gate {
                hit.notify_one();
                go.notified().await;
            }
            Ok(hosts)
        })
    }
    fn mint_attestation<'a>(
        &'a self,
        _: &'a Core,
        _: EndpointId,
    ) -> BoxFuture<'a, Result<Option<String>>> {
        self.mint_calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.mint_gate.lock().take();
        let tok = self.mint_token.lock().clone();
        Box::pin(async move {
            if let Some((hit, go)) = gate {
                hit.notify_one();
                go.notified().await;
            }
            Ok(Some(tok))
        })
    }
    fn invalidate_attestation(&self, _: &Core, _: EndpointId) {
        *self.mint_token.lock() =
            format!("tok-remint-{}", self.mint_calls.load(Ordering::SeqCst) + 1);
    }
    fn verify_attestation<'a>(
        &'a self,
        _: &'a Core,
        remote: EndpointId,
        token: &'a str,
    ) -> BoxFuture<'a, Result<Option<VerifiedAttestation>>> {
        let gate = self.verify_gate.lock().take();
        let exp_once = {
            let mut f = self.expired_once.lock();
            let v = *f;
            if v {
                *f = false;
            }
            v
        };
        let token = token.to_owned();
        Box::pin(async move {
            if let Some((hit, go)) = gate {
                hit.notify_one();
                go.notified().await;
            }
            if token.is_empty() {
                return Ok(None);
            }
            let exp = if exp_once {
                chrono::Utc::now().timestamp() - 5
            } else {
                chrono::Utc::now().timestamp() + 300
            };
            Ok(Some(VerifiedAttestation {
                caller: ExternalCallerIdentity::hosted_staff(
                    remote.to_string(),
                    "bob@acme.example",
                    "acme.example",
                    Some("acme.example"),
                ),
                exp,
            }))
        })
    }
    fn sync_share_mutation<'a>(
        &'a self,
        _: &'a Core,
        _: DirectoryShareMutation,
    ) -> BoxFuture<'a, Result<Option<DirectoryMutationAck>>> {
        self.sync_calls.fetch_add(1, Ordering::SeqCst);
        let gate = self.sync_gate.lock().take();
        Box::pin(async move {
            if let Some((hit, go)) = gate {
                hit.notify_one();
                go.notified().await;
            }
            Ok(Some(DirectoryMutationAck {
                share_id: Some("srv-ack-1".into()),
                version: Some(7),
                revoked_version: None,
            }))
        })
    }
}

struct MockDirMod(Arc<MockHostedDir>);
impl crate::modules::ExtensionModule for MockDirMod {
    fn id(&self) -> &'static str {
        self.0.id
    }
    fn team_directories(&self) -> Vec<Arc<dyn TeamDirectory>> {
        vec![self.0.clone()]
    }
}

fn loopback_options(key: SecretKey) -> Options {
    Options::new(
        Connections {
            phones: Some(false),
            relays: Relays::None,
            lookup: Some(Lookup::None),
            listen: Listen::Addresses(vec![Ipv4Addr::LOCALHOST.into()]),
            port: 0,
            port_mapping: Some(false),
        },
        key,
    )
}

fn ep_addr_str(ep: &Endpoint) -> String {
    SocketAddr::from((Ipv4Addr::LOCALHOST, ep.port())).to_string()
}

fn make_thread(core: &Core, title: &str) -> Result<String> {
    let id = uuid::Uuid::new_v4().to_string();
    let ws_dir = core.state.root.join("worktrees").join(&id);
    std::fs::create_dir_all(&ws_dir)?;
    let ws = Workspace {
        cwd: ws_dir.to_string_lossy().into_owned(),
        repository: None,
        branch: None,
        head: None,
        dirty: false,
        remote: None,
        observed_at: "2026-12-19T00:00:00Z".into(),
    };
    Ok(core.state.store.lock().create(&id, title, ws)?.id)
}

fn hosted_caller(peer_id: impl Into<String>) -> ExternalCallerIdentity {
    ExternalCallerIdentity::hosted_staff(
        peer_id,
        "bob@acme.example",
        "acme.example",
        Some("acme.example"),
    )
}

fn loopback_transport(core: &Core, ep: &Endpoint) -> Arc<IrohTeamTransport> {
    let dialer = ep.dialer();
    let lease_fn = Arc::new(move || Some(TeamDialLease::standalone(dialer.clone())));
    let c = core.clone();
    let auth = Arc::new(move |id: &EndpointId| {
        super::is_known_peer_in_memory(&c.state.root, &c.state.host, id)
    });
    let tr = IrohTeamTransport::with_lease_options(
        core.state.root.clone(),
        core.state.host.clone(),
        Some(core.clone()),
        lease_fn,
        auth,
        Duration::from_secs(60),
    );
    TRANSPORTS.lock().insert(
        (core.state.root.clone(), core.state.host.clone()),
        tr.clone(),
    );
    tr
}

async fn setup_hosted_core(
    dir: &Arc<MockHostedDir>,
    owner: &str,
) -> Result<(
    tempfile::TempDir,
    Core,
    String,
    String,
    String,
    Arc<HostedSession>,
)> {
    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    dir.attach(&core, Some(owner));
    let tid = make_thread(&core, "Hosted Thread")?;
    let warp_id = core.state.store.lock().create_warp("Hosted Warp")?.id;
    core.state.store.lock().assign_warp_first(&tid, &warp_id)?;
    let brief_id = core.state.store.lock().create_brief(
        &tid,
        json!({ "title": "Hosted Brief", "summary": "Summary", "text": "Body" }),
    )?["id"]
        .as_str()
        .context("brief id")?
        .to_owned();
    let now = chrono::Utc::now().timestamp_millis();
    let _ = super::apply_directory_reconciliation_for_owner(
        &core,
        Some(owner),
        5,
        &[
            DirectorySnapshotShare {
                id: "srv-thread-w".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: tid.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: Vec::new(),
                permission: SharePermission::Write,
                writes_paused: false,
                version: 5,
                created_at_ms: now,
                updated_at_ms: now,
            },
            DirectorySnapshotShare {
                id: "srv-warp-r".into(),
                target_kind: ShareTargetKind::Warp,
                target_id: warp_id,
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: Vec::new(),
                permission: SharePermission::Read,
                writes_paused: false,
                version: 5,
                created_at_ms: now,
                updated_at_ms: now,
            },
        ],
        &[],
    )
    .await?;
    let session = sync_hosted_session(&core).context("hosted session must start live")?;
    Ok((tmp, core, tid, brief_id, "srv-thread-w".into(), session))
}

fn end_via_signout(dir: &Arc<MockHostedDir>, core: &Core) {
    dir.set_owner(core, None);
    let _ = sync_hosted_session(core);
}

/// Runs real concurrent sign-out on another thread while the caller holds `store.lock()`
/// or `lock_share_mutations()`, waiting until Step 1 flips `session.is_live() == false`.
fn spawn_end_via_signout(
    dir: &Arc<MockHostedDir>,
    core: &Core,
    session: &Arc<HostedSession>,
) -> std::thread::JoinHandle<()> {
    let (d, c) = (dir.clone(), core.clone());
    let h = std::thread::spawn(move || end_via_signout(&d, &c));
    while session.is_live() {
        std::thread::sleep(Duration::from_millis(1));
    }
    h
}

fn cleanup_core(dir: &Arc<MockHostedDir>, core: &Core) {
    super::end_hosted_session_for_root(&core.state.root);
    TRANSPORTS
        .lock()
        .remove(&(core.state.root.clone(), core.state.host.clone()));
    dir.detach(core);
}

fn push_test_hook(point: &'static str, key: String, f: impl FnOnce() + Send + 'static) {
    rpcs::TEST_HOOKS.lock().push((point, key, Box::new(f)));
}

async fn run_inbound_read_rpcs(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp, core, tid, brief_id, share_id, session) =
        setup_hosted_core(dir, "sub-alice").await?;
    let caller = hosted_caller("peer-bob");
    match phase {
        EndPhase::Before => {
            end_via_signout(dir, &core);
            assert!(!session.is_live());
            for req in [
                TeamRequest::ListGrants,
                TeamRequest::ListWarpThreads {
                    share_id: "srv-warp-r".into(),
                    min_share_set_version: None,
                },
                TeamRequest::ReadThread {
                    share_id: share_id.clone(),
                    thread_id: tid.clone(),
                    view: ThreadView::Records,
                    before: None,
                    min_share_set_version: None,
                },
                TeamRequest::ReadBrief {
                    share_id: share_id.clone(),
                    brief_id: brief_id.clone(),
                    min_share_set_version: None,
                },
            ] {
                let resp = dispatch_rpc(&core, &caller, Some(&session), req)?;
                assert!(
                    matches!(resp, TeamResponse::Error { ref code, .. } if code == "revoked"),
                    "ended session must refuse read RPC before dispatch: {resp:?}"
                );
            }
            assert_eq!(
                ExternalTeamAuthContext::hosted(&session)
                    .list_grants_for_caller(&core, &caller)?
                    .unwrap_err(),
                AuthDenyReason::PeerNotAdmitted
            );
        }
        EndPhase::During => {
            // (a) Mid-snapshot read hook ends session -> post-snapshot recheck denies.
            let (c2, d2, s_mid) = (core.clone(), dir.clone(), session.clone());
            let _mid_hook = set_test_external_read_mid_tx_hook(
                &core.state.host,
                Box::new(move || {
                    let _ = spawn_end_via_signout(&d2, &c2, &s_mid);
                }),
            );
            let res = ExternalTeamAuthContext::hosted(&session).read_thread(
                &core,
                ExternalReadThreadQuery {
                    caller: &caller,
                    share_id: &share_id,
                    thread_id: &tid,
                    view: ThreadView::Records,
                    before: None,
                    min_share_set_version: None,
                },
            )?;
            assert_eq!(res.unwrap_err(), AuthDenyReason::PeerNotAdmitted);

            // (b) Live QUIC Hello mid-verify_attestation: ending session cancels Hello cleanly.
            dir.set_owner(&core, Some("sub-alice"));
            let s2 = sync_hosted_session(&core).context("re-live session")?;
            let srv_ep = Endpoint::bind(
                loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core)),
            )
            .await?;
            let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
            let (hit, go) = MockHostedDir::arm_gate(&dir.verify_gate);
            let addr = river_pilot_net::EndpointAddr::new(srv_ep.id())
                .with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, srv_ep.port())));
            let dialer = cli_ep.dialer();
            let cli_task = tokio::spawn(async move {
                let conn = timeout(WAIT, dialer.connect(addr, TEAM_ALPN)).await??;
                let (mut tx, mut rx) = conn.open_bi().await?;
                write_frame(
                    &mut tx,
                    &TeamRequest::Hello {
                        version: TEAM_WIRE_VERSION,
                        host_id: Some("peer-h".into()),
                        attestation: Some("tok-live".into()),
                        relays: Vec::new(),
                    },
                )
                .await?;
                let _ = tx.finish();
                let r = read_frame::<_, TeamResponse>(&mut rx).await;
                Ok::<_, anyhow::Error>(r)
            });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core);
            assert!(!s2.is_live());
            go.notify_one();
            let outcome = timeout(WAIT, cli_task).await???;
            assert!(
                !matches!(outcome, Ok(TeamResponse::HelloAck { .. })),
                "ended session during Hello verify must never send HelloAck: {outcome:?}"
            );
            cli_ep.shut(Close::restarting()).await;
            srv_ep.shut(Close::restarting()).await;
        }
        EndPhase::JustBeforeFinalWrite => {
            let srv_ep = Endpoint::bind(
                loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core)),
            )
            .await?;
            let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
            let addr = river_pilot_net::EndpointAddr::new(srv_ep.id())
                .with_ip_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, srv_ep.port())));
            let conn = timeout(WAIT, cli_ep.dialer().connect(addr, TEAM_ALPN)).await??;
            let (mut htx, mut hrx) = conn.open_bi().await?;
            write_frame(
                &mut htx,
                &TeamRequest::Hello {
                    version: TEAM_WIRE_VERSION,
                    host_id: Some("peer-h".into()),
                    attestation: Some("tok-live".into()),
                    relays: Vec::new(),
                },
            )
            .await?;
            let _ = htx.finish();
            assert!(matches!(
                read_frame::<_, TeamResponse>(&mut hrx).await?,
                TeamResponse::HelloAck { .. }
            ));
            let (hit, go) = arm_welcome_gate("before_rpc_write", &core.state.host);
            let (mut tx, mut rx) = conn.open_bi().await?;
            write_frame(&mut tx, &TeamRequest::ListGrants).await?;
            let _ = tx.finish();
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core);
            go.notify_one();
            let read_res = timeout(WAIT, read_frame::<_, TeamResponse>(&mut rx)).await?;
            assert!(
                read_res.is_err(),
                "ending session right before RPC write_frame must close conn without leaking grants: {read_res:?}"
            );
            cli_ep.shut(Close::restarting()).await;
            srv_ep.shut(Close::restarting()).await;
        }
    }
    cleanup_core(dir, &core);
    Ok(())
}

async fn run_inbound_warp_send(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp, core, tid, _, share_id, session) = setup_hosted_core(dir, "sub-alice").await?;
    let caller = hosted_caller("peer-bob");
    let make_req = |eid: &str| TeamRequest::WarpSend {
        share_id: share_id.clone(),
        thread_id: tid.clone(),
        from_thread_id: "remote-caller-thread".into(),
        request_id: eid.into(),
        kind: ExternalContextKind::Request,
        text: "hello hosted".into(),
        min_share_set_version: None,
    };
    match phase {
        EndPhase::Before => {
            end_via_signout(dir, &core);
            let resp = dispatch_rpc(&core, &caller, Some(&session), make_req("ext-before"))?;
            assert!(matches!(resp, TeamResponse::Error { ref code, .. } if code == "revoked"));
        }
        EndPhase::During => {
            // Pause inside lock_share_mutations (before store.lock()) and end session mid-flight.
            let hold = rpcs::lock_share_mutations();
            let (c2, s2, tid2, sh2, caller2) = (
                core.clone(),
                session.clone(),
                tid.clone(),
                share_id.clone(),
                caller.clone(),
            );
            let h = tokio::task::spawn_blocking(move || {
                super::enqueue_hosted_external_turn(
                    &c2,
                    &s2,
                    ExternalTurnInput {
                        caller: &caller2,
                        share_id: &sh2,
                        thread_id: &tid2,
                        external_request_id: "ext-during",
                        kind: ExternalContextKind::Request,
                        text: "blocked mid-flight",
                        min_share_set_version: None,
                    },
                )
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &session);
            drop(hold);
            end_h.join().unwrap();
            let out = timeout(WAIT, h).await???;
            assert_eq!(out.unwrap_err(), AuthDenyReason::PeerNotAdmitted);
        }
        EndPhase::JustBeforeFinalWrite => {
            // Hold store.lock() so enqueue passes pre-check + share lock and blocks right before commit.
            let hold = core.state.store.lock();
            let (c2, s2, tid2, sh2, caller2) = (
                core.clone(),
                session.clone(),
                tid.clone(),
                share_id.clone(),
                caller.clone(),
            );
            let h = tokio::task::spawn_blocking(move || {
                super::enqueue_hosted_external_turn(
                    &c2,
                    &s2,
                    ExternalTurnInput {
                        caller: &caller2,
                        share_id: &sh2,
                        thread_id: &tid2,
                        external_request_id: "ext-before-write",
                        kind: ExternalContextKind::Request,
                        text: "blocked before commit",
                        min_share_set_version: None,
                    },
                )
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &session);
            drop(hold);
            end_h.join().unwrap();
            let out = timeout(WAIT, h).await???;
            assert_eq!(out.unwrap_err(), AuthDenyReason::PeerNotAdmitted);
        }
    }
    let count: i64 = core.state.store.lock().conn.query_row(
        "SELECT count(*) FROM requests WHERE thread_id=?1",
        [&tid],
        |r| r.get(0),
    )?;
    assert_eq!(
        count, 0,
        "no hosted WarpSend request may commit under ended session"
    );
    cleanup_core(dir, &core);
    Ok(())
}

async fn run_inbound_deliver_result(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp, core, tid, _, share_id, session) = setup_hosted_core(dir, "sub-alice").await?;
    let peer_ep = SecretKey::generate().public().to_string();
    let caller = hosted_caller(peer_ep.clone());
    let req_id = format!("deliv-{phase:?}");
    let now = chrono::Utc::now().timestamp_millis();
    TeamSharingDb::open(&core.state.root, &core.state.host)?.upsert_request_route(
        &RemoteRequestRoute {
            request_id: req_id.clone(),
            peer_id: peer_ep,
            caller_thread_id: tid.clone(),
            share_id: share_id.clone(),
            deadline_ms: now + 60_000,
            state: "pending_hosted".into(),
        },
    )?;
    let payload = json!({ "text": "remote answer", "failed": false });
    let resp = match phase {
        EndPhase::Before => {
            end_via_signout(dir, &core);
            deliver_result_idempotent(
                &core,
                &caller,
                Some(&session),
                &req_id,
                &share_id,
                "remote-t",
                payload,
            )?
        }
        EndPhase::During => {
            let hold = rpcs::lock_share_mutations();
            let (c2, s2, caller2, rid2, sh2) = (
                core.clone(),
                session.clone(),
                caller.clone(),
                req_id.clone(),
                share_id.clone(),
            );
            let h = tokio::task::spawn_blocking(move || {
                deliver_result_idempotent(
                    &c2,
                    &caller2,
                    Some(&s2),
                    &rid2,
                    &sh2,
                    "remote-t",
                    payload,
                )
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &session);
            drop(hold);
            end_h.join().unwrap();
            timeout(WAIT, h).await???
        }
        EndPhase::JustBeforeFinalWrite => {
            let (c2, d2, s2) = (core.clone(), dir.clone(), session.clone());
            push_test_hook("before_deliver_result_insert", req_id.clone(), move || {
                let _ = spawn_end_via_signout(&d2, &c2, &s2);
            });
            deliver_result_idempotent(
                &core,
                &caller,
                Some(&session),
                &req_id,
                &share_id,
                "remote-t",
                payload,
            )?
        }
    };
    assert!(
        matches!(resp, TeamResponse::Error { ref code, .. } if code == "revoked"),
        "DeliverResult must reject under ended session ({phase:?}): {resp:?}"
    );
    assert!(
        !core.state.store.lock().has_pending_peers(&tid)?,
        "no PeerEvent may be inserted under ended session ({phase:?})"
    );
    cleanup_core(dir, &core);
    Ok(())
}

async fn run_queued_external_turn(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp, core, tid, _, share_id, s1) = setup_hosted_core(dir, "sub-alice").await?;
    let caller = hosted_caller("peer-bob");
    let ext_caller = Caller::external_team(&caller, &share_id, "ext-queued-old");
    // Seed a queued hosted request bound to s1 (without starting a model turn).
    let q_old = {
        let mut st = core.state.store.lock();
        let (msg, _) = st.enqueue_request(
            &tid,
            "queued under old session".into(),
            Vec::new(),
            Vec::new(),
            ext_caller,
            None,
        )?;
        if let Some(o) = &s1.owner() {
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                rusqlite::params![&msg.id, o],
            )?;
        }
        assert!(super::hosted_may_proceed(&st, &msg.id, &s1)?);
        msg.id
    };
    match phase {
        EndPhase::Before => {
            // End s1 and immediately re-establish a brand-new live session s2 under same account!
            dir.set_owner(&core, None);
            let _ = sync_hosted_session(&core);
            dir.set_owner(&core, Some("sub-alice"));
            let s2 = sync_hosted_session(&core).context("new live session s2")?;
            assert!(!Arc::ptr_eq(&s1, &s2) && !s1.is_live() && s2.is_live());
            let mut st = core.state.store.lock();
            let meta = st
                .external_team_caller_for_request(&tid, &q_old)?
                .context("meta")?;
            assert!(
                super::resolve_hosted_session_for_turn(&core, &st, &meta).is_err(),
                "queued request bound to old session must NEVER resolve under new session s2"
            );
            let cfg = core.state.config.lock().team_sharing;
            assert!(
                !super::authorize_external_team_turn_for_owner(
                    &core.state.root,
                    &cfg,
                    &mut st,
                    &tid,
                    Some(&q_old),
                    Some(Some("sub-alice")),
                )?,
                "authorize_external_team_turn_for_owner must refuse old-session queued request under s2"
            );
        }
        EndPhase::During => {
            // End s1 synchronously committing SQLite cancel BEFORE s2 is installed;
            // q_old is ALREADY canceled in SQLite, while a fresh s2 request resolves cleanly!
            dir.set_owner(&core, None);
            let _ = sync_hosted_session(&core);
            dir.set_owner(&core, Some("sub-alice"));
            let s2 = sync_hosted_session(&core).context("s2")?;
            let q_new = {
                let mut st = core.state.store.lock();
                let (m, _) = st.enqueue_request(
                    &tid,
                    "fresh under s2".into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, &share_id, "ext-queued-new"),
                    None,
                )?;
                if let Some(o) = &s2.owner() {
                    st.conn.execute(
                        "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                        rusqlite::params![&m.id, o],
                    )?;
                }
                assert!(super::hosted_may_proceed(&st, &m.id, &s2)?);
                m.id
            };
            {
                let st = core.state.store.lock();
                let m_old = st
                    .external_team_caller_for_request(&tid, &q_old)?
                    .context("m_old")?;
                let m_new = st
                    .external_team_caller_for_request(&tid, &q_new)?
                    .context("m_new")?;
                assert_eq!(m_old.outcome.as_deref(), Some("canceled"));
                assert_ne!(m_new.outcome.as_deref(), Some("canceled"));
                assert!(super::resolve_hosted_session_for_turn(&core, &st, &m_old).is_err());
                assert!(Arc::ptr_eq(
                    &super::resolve_hosted_session_for_turn(&core, &st, &m_new)
                        .ok()
                        .flatten()
                        .context("s2")?,
                    &s2
                ));
            }
        }
        EndPhase::JustBeforeFinalWrite => {
            // Hold store.lock() while ending s1 -> s2 on another thread, simulating turn admission
            // reaching store.lock() right as the session ends.
            let hold = core.state.store.lock();
            let (c2, tid2, q2) = (core.clone(), tid.clone(), q_old.clone());
            let h = tokio::task::spawn_blocking(move || -> Result<bool> {
                let st = c2.state.store.lock();
                let meta = st
                    .external_team_caller_for_request(&tid2, &q2)?
                    .context("meta")?;
                Ok(super::resolve_hosted_session_for_turn(&c2, &st, &meta)
                    .ok()
                    .flatten()
                    .is_some())
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &s1);
            drop(hold);
            end_h.join().unwrap();
            dir.set_owner(&core, Some("sub-alice"));
            let _ = sync_hosted_session(&core);
            assert!(!timeout(WAIT, h).await???);
        }
    }
    cleanup_core(dir, &core);
    Ok(())
}

async fn run_outbound_pooled_retry_remint(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp_a, core_a, _, _, _, _) = setup_hosted_core(dir, "sub-alice").await?;
    let (_tmp_b, core_b, _, _, _, s_b) = setup_hosted_core(dir, "sub-bob").await?;
    let srv_ep = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core_a)),
    )
    .await?;
    let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let tr_b = loopback_transport(&core_b, &cli_ep);
    let peer_a = TeamPeerRecord {
        peer_id: srv_ep.id().to_string(),
        name: "Alice".into(),
        relays: Vec::new(),
        addrs: vec![ep_addr_str(&srv_ep)],
        added_at_ms: 0,
    };
    let route = RemoteRoute {
        namespace: format!("dir:{}", dir.id),
        object_kind: "thread".into(),
        object_id: "t-remote".into(),
        owner_id: "sub-alice".into(),
        host_id: core_a.state.host.clone(),
        root_share_id: "srv-thread-w".into(),
        version: 5,
        expires_at_ms: i64::MAX,
    };
    match phase {
        EndPhase::Before => {
            let before = dir.mint_calls.load(Ordering::SeqCst);
            end_via_signout(dir, &core_b);
            assert!(
                tr_b.rpc_checked(
                    &peer_a,
                    Some(("tok-1".into(), s_b.clone())),
                    &TeamRequest::ListGrants,
                    false
                )
                .await
                .is_err()
            );
            assert!(tr_b.remint_route_attestation(&route, &s_b).await.is_err());
            assert_eq!(dir.mint_calls.load(Ordering::SeqCst), before);
        }
        EndPhase::During => {
            // Gate mint_attestation during remint; ending s_b must abort immediately via session.cancelled().
            let (hit, go) = MockHostedDir::arm_gate(&dir.mint_gate);
            let tr2 = tr_b.clone();
            let r2 = route.clone();
            let sb2 = s_b.clone();
            let t = tokio::spawn(async move { tr2.remint_route_attestation(&r2, &sb2).await });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core_b);
            let err = timeout(WAIT, t).await??;
            assert!(
                err.is_err(),
                "in-flight remint must abort on session.cancelled()"
            );
            go.notify_one();
        }
        EndPhase::JustBeforeFinalWrite => {
            // Warm a live pooled hosted conn, then gate server right before replying and end s_b:
            // pool evicts the hosted conn and exchange_with_lease fails instead of returning Ok.
            let (resp, _) = tr_b
                .rpc_checked(
                    &peer_a,
                    Some(("tok-live".into(), s_b.clone())),
                    &TeamRequest::ListGrants,
                    false,
                )
                .await?;
            assert!(matches!(resp, TeamResponse::Grants(_)));
            assert_eq!(tr_b.pooled_count(), 1);
            let (hit, go) = arm_welcome_gate("before_rpc_write", &core_a.state.host);
            let (tr2, p2, sb2) = (tr_b.clone(), peer_a.clone(), s_b.clone());
            let t = tokio::spawn(async move {
                tr2.rpc_checked(
                    &p2,
                    Some(("tok-live".into(), sb2)),
                    &TeamRequest::ListGrants,
                    false,
                )
                .await
            });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core_b);
            go.notify_one();
            assert!(timeout(WAIT, t).await??.is_err());
            assert_eq!(
                tr_b.pooled_count(),
                0,
                "ending session must evict pooled hosted conn"
            );
        }
    }
    tr_b.clear();
    cli_ep.shut(Close::restarting()).await;
    srv_ep.shut(Close::restarting()).await;
    cleanup_core(dir, &core_b);
    cleanup_core(dir, &core_a);
    Ok(())
}

async fn run_outbound_warp_send(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp_a, core_a, tid_a, _, sh_a, _) = setup_hosted_core(dir, "sub-alice").await?;
    let (_tmp_b, core_b, tid_b, _, _, _s_b) = setup_hosted_core(dir, "sub-bob").await?;
    let srv_ep = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core_a)),
    )
    .await?;
    let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let tr_b = loopback_transport(&core_b, &cli_ep);
    *dir.hosts_for_owner.lock() = vec![DirectoryHost {
        host_id: core_a.state.host.clone(),
        host_name: "Alice".into(),
        endpoint_id: srv_ep.id().to_string(),
        relays: Vec::new(),
        addrs: vec![ep_addr_str(&srv_ep)],
        applied_version: 5,
        last_seen_at_ms: chrono::Utc::now().timestamp_millis(),
    }];
    let route = RemoteRoute {
        namespace: format!("dir:{}", dir.id),
        object_kind: "thread".into(),
        object_id: tid_a.clone(),
        owner_id: "sub-alice".into(),
        host_id: core_a.state.host.clone(),
        root_share_id: sh_a,
        version: 5,
        expires_at_ms: i64::MAX,
    };
    let req_id = format!("out-ws-{phase:?}");
    let res = match phase {
        EndPhase::Before => {
            end_via_signout(dir, &core_b);
            tr_b.warp_send(&route, &tid_b, &req_id, ExternalContextKind::Request, "hi")
                .await
        }
        EndPhase::During => {
            let (hit, go) = MockHostedDir::arm_gate(&dir.resolve_gate);
            let (tr2, r2, tb2, rid2) = (tr_b.clone(), route.clone(), tid_b.clone(), req_id.clone());
            let t = tokio::spawn(async move {
                tr2.warp_send(&r2, &tb2, &rid2, ExternalContextKind::Request, "hi")
                    .await
            });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core_b);
            let out = timeout(WAIT, t).await??;
            go.notify_one();
            out
        }
        EndPhase::JustBeforeFinalWrite => {
            let (hit, go) = arm_welcome_gate("before_rpc_write", &core_a.state.host);
            let (tr2, r2, tb2, rid2) = (tr_b.clone(), route.clone(), tid_b.clone(), req_id.clone());
            let t = tokio::spawn(async move {
                tr2.warp_send(&r2, &tb2, &rid2, ExternalContextKind::Request, "hi")
                    .await
            });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core_b);
            go.notify_one();
            timeout(WAIT, t).await??
        }
    };
    assert!(
        res.is_err(),
        "outbound warp_send must fail ({phase:?}): {res:?}"
    );
    if matches!(phase, EndPhase::Before | EndPhase::During) {
        assert!(
            TeamSharingDb::open(&core_b.state.root, &core_b.state.host)?
                .get_request_route(&req_id)?
                .is_none(),
            "no pending_hosted route may be written before/during aborted warp_send"
        );
    }
    tr_b.clear();
    cli_ep.shut(Close::restarting()).await;
    srv_ep.shut(Close::restarting()).await;
    cleanup_core(dir, &core_b);
    cleanup_core(dir, &core_a);
    Ok(())
}

fn assistant_item(tid: &str, id: &str, text: &str) -> Item {
    serde_json::from_value(json!({
        "id": id,
        "threadId": tid,
        "kind": ItemKind::Assistant,
        "text": text,
        "state": ItemState::Complete,
        "reply": true
    }))
    .expect("valid assistant item")
}

async fn run_hosted_turn_writes_settlement(
    dir: &Arc<MockHostedDir>,
    phase: EndPhase,
) -> Result<()> {
    let (_tmp, core, tid, _, share_id, session) = setup_hosted_core(dir, "sub-alice").await?;
    let caller = hosted_caller("peer-bob");
    let req_id = {
        let mut st = core.state.store.lock();
        let (m, _) = st.enqueue_request(
            &tid,
            "run hosted turn".into(),
            Vec::new(),
            Vec::new(),
            Caller::external_team(&caller, &share_id, "ext-write-settle"),
            None,
        )?;
        if let Some(o) = &session.owner() {
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                rusqlite::params![&m.id, o],
            )?;
        }
        assert!(super::hosted_may_proceed(&st, &m.id, &session)?);
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![&tid, &m.id],
        )?;
        let mut t = st.thread(&tid)?;
        t.status = Status::Running;
        t.request_id = Some(m.id.clone());
        st.save_thread(&t)?;
        m.id
    };

    let emit_asst = |c: Core, s: Arc<HostedSession>, t: String, iid: String, txt: String| async move {
        let ev = Prepared::new(
            &t,
            RuntimeEvent::Item {
                item: Box::new(assistant_item(&t, &iid, &txt)),
            },
        );
        EXTERNAL_SCOPE
            .scope(
                (true, Some(s)),
                SESSION.scope((t.clone(), 0, None), async move {
                    let st = c.state.store.lock();
                    record_event(&c, st, &t, true, |_| true, ev)
                }),
            )
            .await
    };
    let emit_idle = |c: Core, s: Arc<HostedSession>, t: String| async move {
        let ev = Prepared::new(
            &t,
            RuntimeEvent::Status {
                status: Status::Idle,
                turn: false,
                failed_on: None,
            },
        );
        EXTERNAL_SCOPE
            .scope(
                (true, Some(s)),
                SESSION.scope((t.clone(), 0, None), async move {
                    let st = c.state.store.lock();
                    record_event(&c, st, &t, true, |_| true, ev)
                }),
            )
            .await
    };

    match phase {
        EndPhase::Before => {
            end_via_signout(dir, &core);
            assert!(
                !emit_asst(
                    core.clone(),
                    session.clone(),
                    tid.clone(),
                    "a1".into(),
                    "LEAK".into()
                )
                .await?
            );
            let _ = emit_idle(core.clone(), session.clone(), tid.clone()).await?;
        }
        EndPhase::During => {
            // First item lands while live; end mid-stream; second item dropped + Idle cancels.
            assert!(
                emit_asst(
                    core.clone(),
                    session.clone(),
                    tid.clone(),
                    "a-ok".into(),
                    "LIVE".into()
                )
                .await?
            );
            end_via_signout(dir, &core);
            assert!(
                !emit_asst(
                    core.clone(),
                    session.clone(),
                    tid.clone(),
                    "a-leak".into(),
                    "LEAK".into()
                )
                .await?
            );
            let _ = emit_idle(core.clone(), session.clone(), tid.clone()).await?;
        }
        EndPhase::JustBeforeFinalWrite => {
            // Hold store.lock() while record_event enters scope with live session, end session before lock releases.
            let hold = core.state.store.lock();
            let (c2, s2, t2) = (core.clone(), session.clone(), tid.clone());
            let task = tokio::spawn(async move {
                let wrote = emit_asst(
                    c2.clone(),
                    s2.clone(),
                    t2.clone(),
                    "a-race".into(),
                    "LEAK".into(),
                )
                .await?;
                let _ = emit_idle(c2, s2, t2).await?;
                Ok::<_, anyhow::Error>(wrote)
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &session);
            drop(hold);
            end_h.join().unwrap();
            assert!(!timeout(WAIT, task).await???);
        }
    }
    let st = core.state.store.lock();
    let leaked: i64 = st.conn.query_row(
        "SELECT count(*) FROM items WHERE thread_id=?1 AND json_extract(body,'$.text')='LEAK'",
        [&tid],
        |r| r.get(0),
    )?;
    assert_eq!(
        leaked, 0,
        "no assistant text may commit after session ends ({phase:?})"
    );
    let meta = st
        .external_team_caller_for_request(&tid, &req_id)?
        .context("meta")?;
    assert_eq!(meta.outcome.as_deref(), Some("canceled"));
    let undeliv: i64 = st.conn.query_row(
        "SELECT count(*) FROM requests WHERE thread_id=?1 AND json_extract(body,'$.externalReplyDelivered')=0",
        [&tid],
        |r| r.get(0),
    )?;
    assert_eq!(
        undeliv, 0,
        "ended hosted turn must never settle an outbound reply"
    );
    drop(st);
    cleanup_core(dir, &core);
    Ok(())
}

async fn run_hosted_turn_tools(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp, core, tid, _, share_id, session) = setup_hosted_core(dir, "sub-alice").await?;
    let caller = hosted_caller("peer-bob");
    {
        let mut st = core.state.store.lock();
        let (m, _) = st.enqueue_request(
            &tid,
            "run tool".into(),
            Vec::new(),
            Vec::new(),
            Caller::external_team(&caller, &share_id, "ext-tool"),
            None,
        )?;
        if let Some(o) = &session.owner() {
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                rusqlite::params![&m.id, o],
            )?;
        }
        assert!(super::hosted_may_proceed(&st, &m.id, &session)?);
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![&tid, &m.id],
        )?;
        let mut t = st.thread(&tid)?;
        t.status = Status::Running;
        t.request_id = Some(m.id);
        st.save_thread(&t)?;
    }
    let mut host = RiverPilotHost::new_for_external_team_test(
        core.clone(),
        tid.clone(),
        core.state.root.clone(),
    );
    host.hosted_session = Some(session.clone());
    assert!(host.tool_unavailable("read_file").is_none());
    match phase {
        EndPhase::Before => {
            end_via_signout(dir, &core);
            assert!(host.tool_unavailable("read_file").is_some());
            assert!(host.tool_unavailable_async("read_file").await.is_some());
        }
        EndPhase::During => {
            // Hold store.lock() so tool_unavailable_async starts live and blocks mid-check; end session.
            let hold = core.state.store.lock();
            let host = Arc::new(host);
            let h2 = host.clone();
            let task = tokio::spawn(async move { h2.tool_unavailable_async("read_file").await });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &session);
            drop(hold);
            end_h.join().unwrap();
            assert!(
                timeout(WAIT, task).await??.is_some(),
                "tool_unavailable_async must refuse when session ends mid-check"
            );
        }
        EndPhase::JustBeforeFinalWrite => {
            // Contend on `store.lock()` inside `RiverPilotHost::call` (`read_thread` acquires
            // `store.lock()`), end session while waiting on the lock, then release: host fencing
            // rejects before returning any data, and `write_file` on an ended session writes nothing.
            let target = core.state.root.join("must_not_exist.txt");
            let host = Arc::new(host);
            let hold = core.state.store.lock();
            let h2 = host.clone();
            let read_task =
                tokio::spawn(async move { h2.call("read_thread", json!({}), None).await });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &session);
            drop(hold);
            end_h.join().unwrap();
            assert!(
                timeout(WAIT, read_task).await??.is_err(),
                "RiverPilotHost::call must fail when session ends before commit"
            );
            let err = host
                .call(
                    "write_file",
                    json!({ "path": target.display().to_string(), "content": "LEAK" }),
                    None,
                )
                .await;
            assert!(
                err.is_err(),
                "RiverPilotHost::call must refuse on ended hosted session"
            );
            assert!(!target.exists());
        }
    }
    cleanup_core(dir, &core);
    Ok(())
}

async fn run_outbound_reply_frames(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp_a, core_a, tid_a, _, _, _) = setup_hosted_core(dir, "sub-alice").await?;
    let (_tmp_b, core_b, tid_b, _, sh_b, s_b) = setup_hosted_core(dir, "sub-bob").await?;
    let srv_ep = Endpoint::bind(
        loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core_a)),
    )
    .await?;
    let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let tr_b = loopback_transport(&core_b, &cli_ep);
    let now = chrono::Utc::now().timestamp_millis();
    let req_id = format!("reply-{phase:?}");
    // Seed pending_hosted route on Alice (receiver) expecting reply from Bob.
    TeamSharingDb::open(&core_a.state.root, &core_a.state.host)?.upsert_request_route(
        &RemoteRequestRoute {
            request_id: req_id.clone(),
            peer_id: cli_ep.id().to_string(),
            caller_thread_id: tid_a.clone(),
            share_id: sh_b.clone(),
            deadline_ms: now + 60_000,
            state: "pending_hosted".into(),
        },
    )?;
    // Seed peer address hint on Bob so deliver_hosted_outbox_entry can dial Alice on loopback.
    *dir.hosts_for_owner.lock() = vec![DirectoryHost {
        host_id: core_a.state.host.clone(),
        host_name: "Alice".into(),
        endpoint_id: srv_ep.id().to_string(),
        relays: Vec::new(),
        addrs: vec![ep_addr_str(&srv_ep)],
        applied_version: 5,
        last_seen_at_ms: now,
    }];
    HOSTED_PEER_TEST_ADDRS.lock().insert(
        (core_b.state.root.clone(), srv_ep.id()),
        vec![ep_addr_str(&srv_ep)],
    );
    // Seed real request row on Bob with persisted `$.hostedOwner` so `outbox_may_proceed`
    // validates provenance via `requests.body` (zero test-only bypass!).
    let local_rid = {
        let mut st = core_b.state.store.lock();
        st.enqueue_request_with(
            &tid_b,
            "outbound reply fixture".into(),
            Vec::new(),
            Vec::new(),
            Caller::external_team(&hosted_caller(srv_ep.id().to_string()), &sh_b, &req_id),
            None,
            crate::queue::EnqueueFields {
                hosted_owner: s_b.owner().map(str::to_owned),
                ..Default::default()
            },
        )?
        .0
        .id
    };
    let msg = OutboxPayload {
        local_id: local_rid,
        ext_id: req_id.clone(),
        share_id: sh_b.clone(),
        thread_id: tid_b.clone(),
        caller: ReplyCaller {
            email: Some("bob@acme.example".into()),
            company_domain: Some("acme.example".into()),
            verified_org: true,
        },
        payload: json!({ "text": "secret reply", "failed": false }),
    };
    let mut flush_att = FlushAttState::default();
    let outcome = match phase {
        EndPhase::Before => {
            let before = dir.mint_calls.load(Ordering::SeqCst);
            end_via_signout(dir, &core_b);
            let o = deliver_hosted_outbox_entry(
                &core_b,
                &tr_b,
                &s_b,
                Some(cli_ep.id()),
                &mut flush_att,
                &srv_ep.id().to_string(),
                msg,
            )
            .await;
            assert_eq!(dir.mint_calls.load(Ordering::SeqCst), before);
            o
        }
        EndPhase::During => {
            let (hit, go) = MockHostedDir::arm_gate(&dir.mint_gate);
            let (c2, t2, s2, ep_id, srv_id) = (
                core_b.clone(),
                tr_b.clone(),
                s_b.clone(),
                cli_ep.id(),
                srv_ep.id().to_string(),
            );
            let task = tokio::spawn(async move {
                let mut fa = FlushAttState::default();
                deliver_hosted_outbox_entry(&c2, &t2, &s2, Some(ep_id), &mut fa, &srv_id, msg).await
            });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core_b);
            let o = timeout(WAIT, task).await??;
            go.notify_one();
            o
        }
        EndPhase::JustBeforeFinalWrite => {
            let (hit, go) = arm_before_deliver_send_gate(&core_b.state.host);
            let (c2, t2, s2, ep_id, srv_id) = (
                core_b.clone(),
                tr_b.clone(),
                s_b.clone(),
                cli_ep.id(),
                srv_ep.id().to_string(),
            );
            let task = tokio::spawn(async move {
                let mut fa = FlushAttState::default();
                deliver_hosted_outbox_entry(&c2, &t2, &s2, Some(ep_id), &mut fa, &srv_id, msg).await
            });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core_b);
            go.notify_one();
            timeout(WAIT, task).await??
        }
    };
    assert_eq!(
        outcome,
        DeliverOutcome::TransientError,
        "ended hosted session must not send outbound reply frame ({phase:?})"
    );
    assert!(
        !core_a.state.store.lock().has_pending_peers(&tid_a)?,
        "teammate must receive ZERO reply PeerEvents ({phase:?})"
    );
    HOSTED_PEER_TEST_ADDRS
        .lock()
        .remove(&(core_b.state.root.clone(), srv_ep.id()));
    tr_b.clear();
    cli_ep.shut(Close::restarting()).await;
    srv_ep.shut(Close::restarting()).await;
    cleanup_core(dir, &core_b);
    cleanup_core(dir, &core_a);
    Ok(())
}

async fn run_hosted_share_sync_mutations(dir: &Arc<MockHostedDir>, phase: EndPhase) -> Result<()> {
    let (_tmp, core, tid, _, _, session) = setup_hosted_core(dir, "sub-alice").await?;
    // Seed a pending local directory share mutation on `tid` stamped for `sub-alice`.
    {
        let mut db = TeamSharingDb::open(&core.state.root, &core.state.host)?
            .with_hosted_owner(Some(Some("sub-alice".into())));
        let _ = db.upsert_share(UpsertShareInput {
            id: Some("local-mut-1".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Read,
            writes_paused: false,
            acl: Vec::new(),
        })?;
    }
    let dir_share = DirectoryShare {
        share_id: "srv-remote-1".into(),
        target_kind: ShareTargetKind::Thread,
        target_id: "remote-t-1".into(),
        owner_id: "sub-bob".into(),
        host_ids: vec!["h-bob".into()],
        audience_kind: Some(AudienceKind::Org),
        permission: SharePermission::Read,
        title: "Bob Thread".into(),
        summary: None,
        version: 1,
    };
    match phase {
        EndPhase::Before => {
            let before = dir.sync_calls.load(Ordering::SeqCst);
            end_via_signout(dir, &core);
            assert!(
                rpcs::sync_target_pending(&core, &session, ShareTargetKind::Thread, &tid)
                    .await
                    .is_err()
            );
            assert_eq!(dir.sync_calls.load(Ordering::SeqCst), before);
            assert!(
                sync_hosted_directory_routes_for_session(
                    &core.state.root,
                    &core.state.host,
                    &session,
                    format!("dir:{}", dir.id),
                    Some(Some("sub-alice".into())),
                    &[dir_share],
                )
                .await
                .is_err()
            );
        }
        EndPhase::During => {
            let (hit, go) = MockHostedDir::arm_gate(&dir.sync_gate);
            let (c2, s2, tid2) = (core.clone(), session.clone(), tid.clone());
            let task = tokio::spawn(async move {
                rpcs::sync_target_pending(&c2, &s2, ShareTargetKind::Thread, &tid2).await
            });
            timeout(WAIT, hit.notified()).await?;
            end_via_signout(dir, &core);
            assert!(timeout(WAIT, task).await??.is_err());
            go.notify_one();
        }
        EndPhase::JustBeforeFinalWrite => {
            let (c2, d2, s_ack) = (core.clone(), dir.clone(), session.clone());
            push_test_hook("before_directory_ack_commit", tid.clone(), move || {
                let _ = spawn_end_via_signout(&d2, &c2, &s_ack);
            });
            assert!(
                rpcs::sync_target_pending(&core, &session, ShareTargetKind::Thread, &tid)
                    .await
                    .is_err()
            );
            // Re-establish a fresh live session `s2` to exercise the real post-lock fence inside
            // `sync_hosted_directory_routes_for_session` under `lock_share_mutations()`.
            dir.set_owner(&core, Some("sub-alice"));
            let s2 = sync_hosted_session(&core).context("fresh s2 for route commit race")?;
            let hold = rpcs::lock_share_mutations();
            let (root2, host2, s2_cl, ns) = (
                core.state.root.clone(),
                core.state.host.clone(),
                s2.clone(),
                format!("dir:{}", dir.id),
            );
            let rt_task = tokio::spawn(async move {
                sync_hosted_directory_routes_for_session(
                    &root2,
                    &host2,
                    &s2_cl,
                    ns,
                    Some(Some("sub-alice".into())),
                    &[dir_share],
                )
                .await
            });
            tokio::time::sleep(Duration::from_millis(25)).await;
            let end_h = spawn_end_via_signout(dir, &core, &s2);
            drop(hold);
            end_h.join().unwrap();
            assert!(timeout(WAIT, rt_task).await??.is_err());

            // Also exercise the real directory snapshot commit path (`apply_directory_reconciliation_for_session`)
            // ending its session right inside `(lock_share_mutations(), store.lock())`!
            dir.set_owner(&core, Some("sub-alice"));
            let s3 = sync_hosted_session(&core).context("fresh s3 for snapshot commit race")?;
            let (c3, d3, s3_cl) = (core.clone(), dir.clone(), s3.clone());
            push_test_hook(
                "before_directory_snapshot_commit",
                core.state.host.clone(),
                move || {
                    let _ = spawn_end_via_signout(&d3, &c3, &s3_cl);
                },
            );
            let now = chrono::Utc::now().timestamp_millis();
            assert!(
                s3.run(super::apply_directory_reconciliation_for_owner(
                    &core,
                    Some("sub-alice"),
                    99,
                    &[DirectorySnapshotShare {
                        id: "srv-must-not-commit".into(),
                        target_kind: ShareTargetKind::Thread,
                        target_id: tid.clone(),
                        host_ids: vec![core.state.host.clone()],
                        audience_kind: AudienceKind::Org,
                        emails: Vec::new(),
                        permission: SharePermission::Write,
                        writes_paused: false,
                        version: 99,
                        created_at_ms: now,
                        updated_at_ms: now,
                    }],
                    &[],
                ))
                .await
                .is_err(),
                "ending session inside snapshot commit locks must refuse apply_directory_reconciliation"
            );
            let snap_db = TeamSharingDb::open(&core.state.root, &core.state.host)?;
            assert_eq!(snap_db.applied_version()?, 5);
            assert!(snap_db.get_share("srv-must-not-commit")?.is_none());
        }
    }
    let db = TeamSharingDb::open(&core.state.root, &core.state.host)?;
    assert!(
        !db.list_pending_directory_sync()?.is_empty(),
        "aborted directory mutation must NOT be ACKed ({phase:?})"
    );
    assert!(
        db.list_remote_routes(&format!("dir:{}", dir.id))?
            .is_empty(),
        "aborted route sync must NOT write remote routes ({phase:?})"
    );
    cleanup_core(dir, &core);
    Ok(())
}

async fn run_cell(
    dir: &Arc<MockHostedDir>,
    entry: HostedEntryPoint,
    phase: EndPhase,
) -> Result<()> {
    match entry {
        HostedEntryPoint::InboundReadRpcs => run_inbound_read_rpcs(dir, phase).await,
        HostedEntryPoint::InboundWarpSend => run_inbound_warp_send(dir, phase).await,
        HostedEntryPoint::InboundDeliverResult => run_inbound_deliver_result(dir, phase).await,
        HostedEntryPoint::QueuedExternalTurn => run_queued_external_turn(dir, phase).await,
        HostedEntryPoint::OutboundPooledRetryRemint => {
            run_outbound_pooled_retry_remint(dir, phase).await
        }
        HostedEntryPoint::OutboundWarpSend => run_outbound_warp_send(dir, phase).await,
        HostedEntryPoint::HostedTurnWritesSettlement => {
            run_hosted_turn_writes_settlement(dir, phase).await
        }
        HostedEntryPoint::HostedTurnTools => run_hosted_turn_tools(dir, phase).await,
        HostedEntryPoint::OutboundReplyFrames => run_outbound_reply_frames(dir, phase).await,
        HostedEntryPoint::HostedShareSyncMutations => {
            run_hosted_share_sync_mutations(dir, phase).await
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hosted_session_exhaustive_entry_point_matrix() -> Result<()> {
    let dir = MockHostedDir::new("hosted-session-matrix-test");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));
    let mut covered = HashSet::new();
    for &entry in ALL_ENTRY_POINTS {
        for &phase in ALL_PHASES {
            timeout(Duration::from_secs(20), run_cell(&dir, entry, phase))
                .await
                .with_context(|| {
                    format!(
                        "hosted matrix timed out for {} at {:?}",
                        entry_point_name(entry),
                        phase
                    )
                })?
                .with_context(|| {
                    format!(
                        "hosted matrix failed for {} at {:?}",
                        entry_point_name(entry),
                        phase
                    )
                })?;
            covered.insert((entry, phase));
        }
    }
    assert_eq!(covered.len(), ALL_ENTRY_POINTS.len() * ALL_PHASES.len());
    assert_eq!(covered.len(), 30);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hosted_session_p0_p1_regressions() -> Result<()> {
    let dir = MockHostedDir::new("hosted-session-p0-p1-test");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));

    // 1. Concurrent app.rs / phones::configure transition race: single HOSTED_SESSION_LOCK
    //    guarantees ZERO stale overwrites and every superseded session is dead.
    {
        let (_tmp, core, _, _, _, s0) = setup_hosted_core(&dir, "sub-alice").await?;
        let seen: Arc<Mutex<Vec<Arc<HostedSession>>>> = Arc::new(Mutex::new(vec![s0]));
        let mut handles = Vec::new();
        for i in 0..8usize {
            let (c, d, log) = (core.clone(), dir.clone(), seen.clone());
            handles.push(std::thread::spawn(move || {
                for step in 0..25usize {
                    let owner = match (i + step) % 3 {
                        0 => Some("sub-alice"),
                        1 => Some("sub-carol"),
                        _ => None,
                    };
                    d.set_owner(&c, owner);
                    if let Some(s) = sync_hosted_session(&c) {
                        log.lock().push(s);
                    }
                }
            }));
        }
        for h in handles {
            h.join()
                .map_err(|_| anyhow!("concurrent sync thread panicked"))?;
        }
        dir.set_owner(&core, Some("sub-final"));
        let final_s = sync_hosted_session(&core).context("final live session")?;
        assert!(final_s.is_live());
        let refreshed_s = sync_hosted_session(&core).context("same-owner refresh")?;
        assert!(Arc::ptr_eq(&final_s, &refreshed_s));
        for old in seen.lock().iter() {
            if !Arc::ptr_eq(old, &final_s) {
                assert!(!old.is_live(), "superseded hosted session must be dead");
            }
        }
        cleanup_core(&dir, &core);
    }

    // 2. Pre-canceled running turn stop (`outcome = 'canceled'` while thread.status = 'running')
    //    is STILL caught by HOSTED_REQ_SQL and added to running_external!
    {
        let (_tmp, core, tid, _, share_id, s1) = setup_hosted_core(&dir, "sub-alice").await?;
        let caller = hosted_caller("peer-bob");
        let rid = {
            let mut st = core.state.store.lock();
            let (m, _) = st.enqueue_request(
                &tid,
                "pre-canceled running".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, &share_id, "ext-precanceled"),
                None,
            )?;
            let mut t = st.thread(&tid)?;
            t.status = Status::Running;
            t.request_id = Some(m.id.clone());
            st.save_thread(&t)?;
            assert!(st.cancel_external_team_request_by_id(&tid, &m.id)?);
            m.id
        };
        s1.end_for_test();
        let rev = {
            let mut st = core.state.store.lock();
            rpcs::cancel_hosted_reqs_for_session(&mut st, &s1)?
        };
        assert!(
            rev.running_external
                .iter()
                .any(|(t, r)| t == &tid && r == &rid),
            "HOSTED_REQ_SQL must catch pre-canceled running hosted turn: {:?}",
            rev.running_external
        );
        cleanup_core(&dir, &core);
    }

    // 3. Provider-side local visibility & Path A no-persisted-notice contract:
    //    disable -> re-enable cancels old turn (`outcome = 'canceled'`), leaves non-persistent
    //    thread queue unpaused (`queue_paused == false`), persists ZERO cancel notices across
    //    sessions/accounts, and lets the teammate resend cleanly under the new session!
    {
        let (_tmp, core, tid, _, share_id, s1) = setup_hosted_core(&dir, "sub-alice").await?;
        let peer_ep = SecretKey::generate().public().to_string();
        let caller = hosted_caller(peer_ep.clone());
        let q1 = {
            let mut st = core.state.store.lock();
            let (m, _) = st.enqueue_request(
                &tid,
                "rapid toggle turn".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, &share_id, "ext-rapid-1"),
                None,
            )?;
            if let Some(o) = &s1.owner() {
                st.conn.execute(
                    "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                    rusqlite::params![&m.id, o],
                )?;
            }
            assert!(super::hosted_may_proceed(&st, &m.id, &s1)?);
            m.id
        };
        core.state
            .config
            .lock()
            .team_sharing
            .hosted_directory_enabled = false;
        assert!(sync_hosted_session(&core).is_none());
        core.state
            .config
            .lock()
            .team_sharing
            .hosted_directory_enabled = true;
        let s2 = sync_hosted_session(&core).context("re-enabled same-owner session")?;
        assert!(!Arc::ptr_eq(&s1, &s2));
        let out = core
            .state
            .store
            .lock()
            .external_team_caller_for_request(&tid, &q1)?
            .and_then(|m| m.outcome);
        assert_eq!(
            out.as_deref(),
            Some("canceled"),
            "s1 turn must ALREADY be canceled synchronously before s2 starts"
        );
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            TeamSharingDb::open(&core.state.root, &core.state.host)?
                .due_replies(i64::MAX)?
                .is_empty(),
            "Path A: ended session MUST NEVER enqueue or hand off cancel notices to a new session"
        );
        assert!(
            !core.state.store.lock().thread(&tid)?.queue_paused,
            "non-persistent thread queue must NOT be left paused after hosted cancellation"
        );
        // Failed DeliverResult sent through a live session still arrives as PeerKind::Failure.
        let now = chrono::Utc::now().timestamp_millis();
        TeamSharingDb::open(&core.state.root, &core.state.host)?
            .upsert_hosted_request_route_durable(
                &RemoteRequestRoute {
                    request_id: "ext-fail-notice".into(),
                    peer_id: peer_ep.clone(),
                    caller_thread_id: tid.clone(),
                    share_id: share_id.clone(),
                    deadline_ms: now + 60_000,
                    state: "pending_hosted".into(),
                },
                s2.owner(),
            )?;
        let deliv_resp = deliver_result_idempotent(
            &core,
            &caller,
            Some(&s2),
            "ext-fail-notice",
            &share_id,
            "remote-t",
            json!({ "text": "Turn failed", "failed": true }),
        )?;
        assert!(matches!(deliv_resp, TeamResponse::ResultDelivered));
        let (evs, _) = core.state.store.lock().take_peers(&tid, None)?;
        assert!(
            evs.iter().any(|e| e.kind == PeerKind::Failure),
            "failed=true DeliverResult must arrive as PeerKind::Failure: {evs:?}"
        );
        // Resend under s2 succeeds cleanly!
        let q2 = super::enqueue_hosted_external_turn(
            &core,
            &s2,
            ExternalTurnInput {
                caller: &caller,
                share_id: &share_id,
                thread_id: &tid,
                external_request_id: "ext-rapid-resend",
                kind: ExternalContextKind::Request,
                text: "resent cleanly",
                min_share_set_version: None,
            },
        )?
        .expect("resend under s2 must succeed");
        assert!(super::hosted_may_proceed(
            &core.state.store.lock(),
            &q2,
            &s2
        )?);
        cleanup_core(&dir, &core);
    }

    // 4. Same-account refresh preserves pooled conn & inbound line; manual OSS P2P stays
    //    100% unaffected when hosted session ends!
    {
        let (_tmp_a, core_a, _tid_a, _, _, s_a) = setup_hosted_core(&dir, "sub-alice").await?;
        let tid_oss = make_thread(&core_a, "Manual OSS Thread")?;
        let (_tmp_b, core_b, _, _, _, s_b) = setup_hosted_core(&dir, "sub-bob").await?;
        let srv_ep = Endpoint::bind(
            loopback_options(SecretKey::generate()).protocol(TeamProtocol::for_core(&core_a)),
        )
        .await?;
        let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
        let tr_b = loopback_transport(&core_b, &cli_ep);
        let now = chrono::Utc::now().timestamp_millis();
        let oss_share_id = {
            let mut p_a = TeamPeersConfig::default();
            p_a.upsert(
                cli_ep.id(),
                "Bob",
                Vec::new(),
                vec![ep_addr_str(&cli_ep)],
                now,
            )?;
            p_a.save(&core_a.state.root, &core_a.state.host)?;
            let mut p_b = TeamPeersConfig::default();
            p_b.upsert(
                srv_ep.id(),
                "Alice",
                Vec::new(),
                vec![ep_addr_str(&srv_ep)],
                now,
            )?;
            p_b.save(&core_b.state.root, &core_b.state.host)?;
            TeamSharingDb::open(&core_a.state.root, &core_a.state.host)?
                .upsert_share(UpsertShareInput {
                    id: Some("oss-share-1".into()),
                    target_kind: ShareTargetKind::Thread,
                    target_id: tid_oss.clone(),
                    host_ids: vec![core_a.state.host.clone()],
                    audience_kind: AudienceKind::Peers,
                    permission: SharePermission::Write,
                    writes_paused: false,
                    acl: vec![AclRecipient {
                        kind: RecipientKind::Peer,
                        id: cli_ep.id().to_string(),
                    }],
                })?
                .id
        };
        let peer_a = TeamPeerRecord {
            peer_id: srv_ep.id().to_string(),
            name: "Alice".into(),
            relays: Vec::new(),
            addrs: vec![ep_addr_str(&srv_ep)],
            added_at_ms: now,
        };
        let (r_oss, _) = tr_b
            .rpc_checked(&peer_a, None, &TeamRequest::ListGrants, false)
            .await?;
        assert!(matches!(r_oss, TeamResponse::Grants(_)));
        let (r_hosted, _) = tr_b
            .rpc_checked(
                &peer_a,
                Some(("tok-live".into(), s_b.clone())),
                &TeamRequest::ListGrants,
                false,
            )
            .await?;
        assert!(matches!(r_hosted, TeamResponse::Grants(_)));
        assert_eq!(tr_b.pooled_count(), 2);

        assert!(Arc::ptr_eq(
            &s_a,
            &sync_hosted_session(&core_a).context("same a")?
        ));
        assert!(Arc::ptr_eq(
            &s_b,
            &sync_hosted_session(&core_b).context("same b")?
        ));
        assert_eq!(tr_b.pooled_count(), 2);

        end_via_signout(&dir, &core_b);
        end_via_signout(&dir, &core_a);
        assert_eq!(
            tr_b.pooled_count(),
            1,
            "only hosted conn evicted; OSS conn preserved"
        );
        let (r_oss_after, retried) = tr_b
            .rpc_checked(&peer_a, None, &TeamRequest::ListGrants, false)
            .await?;
        assert!(matches!(r_oss_after, TeamResponse::Grants(_)));
        assert!(
            !retried,
            "manual OSS pooled connection must stay open without reconnect"
        );

        let oss_caller = ExternalCallerIdentity::peer(cli_ep.id().to_string());
        assert!(
            super::enqueue_external_turn(
                &core_a,
                ExternalTurnInput {
                    caller: &oss_caller,
                    share_id: &oss_share_id,
                    thread_id: &tid_oss,
                    external_request_id: "oss-ext-still-ok",
                    kind: ExternalContextKind::Request,
                    text: "oss works",
                    min_share_set_version: None,
                },
            )?
            .is_ok()
        );
        TeamSharingDb::open(&core_a.state.root, &core_a.state.host)?.upsert_request_route(
            &RemoteRequestRoute {
                request_id: "oss-deliv-ok".into(),
                peer_id: cli_ep.id().to_string(),
                caller_thread_id: tid_oss.clone(),
                share_id: oss_share_id.clone(),
                deadline_ms: now + 60_000,
                state: "pending".into(),
            },
        )?;
        let oss_deliv = deliver_result_idempotent(
            &core_a,
            &oss_caller,
            None,
            "oss-deliv-ok",
            &oss_share_id,
            "remote-oss-t",
            json!({ "text": "oss ok", "failed": false }),
        )?;
        assert!(matches!(oss_deliv, TeamResponse::ResultDelivered));

        tr_b.clear();
        cli_ep.shut(Close::restarting()).await;
        srv_ep.shut(Close::restarting()).await;
        cleanup_core(&dir, &core_b);
        cleanup_core(&dir, &core_a);
    }

    // 5. Persisted pre-restart queued hosted request survives normal restart (`ended_any == false`),
    //    `clear_outbound_pool` does not end session, and BOTH gateway outage (`complete_outage`)
    //    and quota failure (`Status::Failed`) preserve live `HostedSession` binding for `Resume`!
    {
        let tmp = tempfile::tempdir()?;
        let core = core_at(tmp.path())?;
        core.state
            .config
            .lock()
            .team_sharing
            .hosted_directory_enabled = true;
        dir.attach(&core, Some("sub-alice"));
        let tid = make_thread(&core, "Restart Persisted Queued")?;
        let now = chrono::Utc::now().timestamp_millis();
        let _ = super::apply_directory_reconciliation_for_owner(
            &core,
            Some("sub-alice"),
            5,
            &[DirectorySnapshotShare {
                id: "srv-restart-w".into(),
                target_kind: ShareTargetKind::Thread,
                target_id: tid.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                emails: Vec::new(),
                permission: SharePermission::Write,
                writes_paused: false,
                version: 5,
                created_at_ms: now,
                updated_at_ms: now,
            }],
            &[],
        )
        .await?;
        let caller = hosted_caller("peer-bob");
        let persisted_id = {
            let mut st = core.state.store.lock();
            st.enqueue_request_with(
                &tid,
                "queued before restart".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, "srv-restart-w", "ext-pre-restart"),
                None,
                crate::queue::EnqueueFields {
                    hosted_owner: Some("sub-alice".into()),
                    ..Default::default()
                },
            )?
            .0
            .id
        };
        let s0 = sync_hosted_session(&core).context("startup session s0")?;
        {
            let mut st = core.state.store.lock();
            let meta = st
                .external_team_caller_for_request(&tid, &persisted_id)?
                .context("persisted meta")?;
            let resolved = super::resolve_hosted_session_for_turn(&core, &st, &meta)
                .expect("pre-restart persisted queued request must succeed on unchanged startup session")
                .context("bound to s0")?;
            assert!(Arc::ptr_eq(&resolved, &s0));
            let cfg = core.state.config.lock().team_sharing;
            assert!(super::authorize_external_team_turn_for_owner(
                &core.state.root,
                &cfg,
                &mut st,
                &tid,
                Some(&persisted_id),
                Some(Some("sub-alice")),
            )?);
        }

        super::iroh_transport::clear_outbound_pool(&core.state.root);
        assert!(
            s0.is_live(),
            "clear_outbound_pool must not end HostedSession"
        );
        assert!(super::hosted_may_proceed(
            &core.state.store.lock(),
            &persisted_id,
            &s0
        )?);

        // End s0 -> start s1 (`ended_any == true`): prove outage & quota failure keep s1's binding!
        end_via_signout(&dir, &core);
        dir.set_owner(&core, Some("sub-alice"));
        let s1 = sync_hosted_session(&core).context("s1")?;
        let r1 = {
            let mut st = core.state.store.lock();
            let (m, _) = st.enqueue_request(
                &tid,
                "live under s1".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, "srv-restart-w", "ext-outage-s1"),
                None,
            )?;
            if let Some(o) = &s1.owner() {
                st.conn.execute(
                    "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                    rusqlite::params![&m.id, o],
                )?;
            }
            assert!(super::hosted_may_proceed(&st, &m.id, &s1)?);
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid, &m.id],
            )?;
            let mut th = st.thread(&tid)?;
            th.status = Status::Running;
            th.request_id = Some(m.id.clone());
            st.save_thread(&th)?;
            st.event(&json!({
                "kind": "status",
                "threadId": tid,
                "status": "failed",
                "failedOn": crate::model::FailedOn::Gateway {
                    base_url: "https://gw.test".into(),
                    since: "2026-12-19T00:00:00Z".into(),
                    attempts: 3,
                },
                "turn": false
            }))?;
            m.id
        };
        assert!(
            super::hosted_may_proceed(&core.state.store.lock(), &r1, &s1)?,
            "recoverable outage settlement must remain deliverable under live HostedSession"
        );
        {
            let mut st = core.state.store.lock();
            let cfg = core.state.config.lock().team_sharing;
            assert!(
                super::authorize_external_team_thread_resume_for_owner(
                    &core.state.root,
                    &cfg,
                    &mut st,
                    &tid,
                    Some(Some("sub-alice")),
                )?,
                "outage-interrupted live hosted turn must authorize resume after ended_any==true"
            );
            let (res_msg, _) = st.enqueue_resume(&tid, uuid::Uuid::new_v4().to_string())?;
            assert!(super::hosted_may_proceed(&st, &res_msg.id, &s1)?);
            let meta = st
                .external_team_caller_for_request(&tid, &res_msg.id)?
                .context("resume meta")?;
            assert!(Arc::ptr_eq(
                &super::resolve_hosted_session_for_turn(&core, &st, &meta)
                    .ok()
                    .flatten()
                    .context("s1")?,
                &s1
            ));
        }
        // Status::Failed (persistent-thread quota failure) preserves s1's binding too!
        let r_quota = {
            let mut st = core.state.store.lock();
            let (m, _) = st.enqueue_request(
                &tid,
                "quota failed under s1".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, "srv-restart-w", "ext-quota-s1"),
                None,
            )?;
            if let Some(o) = &s1.owner() {
                st.conn.execute(
                    "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                    rusqlite::params![&m.id, o],
                )?;
            }
            assert!(super::hosted_may_proceed(&st, &m.id, &s1)?);
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid, &m.id],
            )?;
            let mut th = st.thread(&tid)?;
            th.status = Status::Running;
            th.request_id = Some(m.id.clone());
            st.save_thread(&th)?;
            st.event(&json!({
                "kind": "status",
                "threadId": tid,
                "status": "failed",
                "turn": false
            }))?;
            m.id
        };
        assert!(
            super::hosted_may_proceed(&core.state.store.lock(), &r_quota, &s1)?,
            "Status::Failed (quota/recoverable failure) must stay resumable under live HostedSession"
        );
        // Once s1 ends, enqueue_hosted_followup MUST refuse without inserting any row!
        end_via_signout(&dir, &core);
        {
            let mut st = core.state.store.lock();
            let c_dead = Caller::external_team(&caller, "srv-restart-w", "ext-dead-inherit");
            let res = super::enqueue_hosted_followup(
                &mut st,
                &tid,
                Some(&r1),
                "must refuse inherit".into(),
                Vec::new(),
                Vec::new(),
                c_dead,
                None,
                Default::default(),
            )?;
            assert!(
                res.is_none(),
                "dead-session follow-up must be refused without creating a row"
            );
        }
        cleanup_core(&dir, &core);
    }

    // 6. Consumer-only host `pending_hosted` route owner rejects cross-account DeliverResult,
    //    `session_for` / `Agent::send` post-admission refusal cancels cleanly with ZERO
    //    `running_turns` leak, AND `FlushAttState` caches failed mint attempts once per flush!
    {
        let (_tmp, core) = crate::session_tests::core()?;
        let ws_dir = tempfile::tempdir()?;
        core.state
            .config
            .lock()
            .team_sharing
            .hosted_directory_enabled = true;
        dir.attach(&core, Some("sub-alice"));
        let tid = {
            let id = uuid::Uuid::new_v4().to_string();
            let ws = Workspace {
                cwd: ws_dir.path().to_string_lossy().into_owned(),
                repository: None,
                branch: None,
                head: None,
                dirty: false,
                remote: None,
                observed_at: "2026-12-19T00:00:00Z".into(),
            };
            core.state
                .store
                .lock()
                .create(&id, "Consumer Thread", ws)?
                .id
        };
        let s_alice = sync_hosted_session(&core).context("s_alice")?;
        let peer_bob = SecretKey::generate().public().to_string();
        let now = chrono::Utc::now().timestamp_millis();
        TeamSharingDb::open(&core.state.root, &core.state.host)?
            .upsert_hosted_request_route_durable(
                &RemoteRequestRoute {
                    request_id: "consumer-req-1".into(),
                    peer_id: peer_bob.clone(),
                    caller_thread_id: tid.clone(),
                    share_id: "bob-share-1".into(),
                    deadline_ms: now + 60_000,
                    state: "pending_hosted".into(),
                },
                s_alice.owner(),
            )?;
        dir.set_owner(&core, Some("sub-carol"));
        let s_carol = sync_hosted_session(&core).context("s_carol")?;
        assert!(s_carol.is_live() && !s_alice.is_live());
        let bob_caller = hosted_caller(peer_bob);
        let resp = deliver_result_idempotent(
            &core,
            &bob_caller,
            Some(&s_carol),
            "consumer-req-1",
            "bob-share-1",
            "bob-t",
            json!({ "text": "confidential reply for alice", "failed": false }),
        )?;
        assert!(
            matches!(resp, TeamResponse::Error { ref code, .. } if code == "revoked"),
            "Carol's live HostedSession MUST NOT accept Alice's pending_hosted DeliverResult: {resp:?}"
        );
        assert!(!core.state.store.lock().has_pending_peers(&tid)?);

        let q_act = {
            let mut st = core.state.store.lock();
            let (m, _) = st.enqueue_request(
                &tid,
                "active hosted".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&bob_caller, "bob-share-1", "ext-post-admit"),
                None,
            )?;
            if let Some(o) = &s_carol.owner() {
                st.conn.execute(
                    "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                    rusqlite::params![&m.id, o],
                )?;
            }
            assert!(super::hosted_may_proceed(&st, &m.id, &s_carol)?);
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid, &m.id],
            )?;
            m.id
        };
        end_via_signout(&dir, &core);
        let th = core.state.store.lock().thread(&tid)?;
        let ep = core.state.agent.kill_epoch(&tid);
        let Err(err) = core
            .state
            .agent
            .session_for(&core, &th, Some(ep), Some(&q_act))
        else {
            panic!("ended hosted session must return ExternalTurnRefused");
        };
        assert!(err.is::<crate::agent::ExternalTurnRefused>());
        let meta = core
            .state
            .store
            .lock()
            .external_team_caller_for_request(&tid, &q_act)?
            .context("meta")?;
        assert_eq!(meta.outcome.as_deref(), Some("canceled"));

        // Post-admission refusal in Agent::send does NOT leak running_turns!
        dir.set_owner(&core, Some("sub-carol"));
        let s_leak = sync_hosted_session(&core).context("s_leak")?;
        let q_leak = {
            let mut st = core.state.store.lock();
            let (m, _) = st.enqueue_request(
                &tid,
                "post-admit race".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&bob_caller, "bob-share-1", "ext-admit-leak"),
                None,
            )?;
            if let Some(o) = &s_leak.owner() {
                st.conn.execute(
                    "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                    rusqlite::params![&m.id, o],
                )?;
            }
            assert!(super::hosted_may_proceed(&st, &m.id, &s_leak)?);
            m.id
        };
        let th2 = core.state.store.lock().thread(&tid)?;
        let ep2 = core.state.agent.kill_epoch(&tid);
        let s_leak_cl = s_leak.clone();
        push_test_hook("after_session_for", tid.clone(), move || {
            s_leak_cl.end_for_test();
        });
        let send_err = core
            .state
            .agent
            .send(
                &core,
                &th2,
                crate::agent::Turn {
                    id: q_leak.clone(),
                    prompt: "post-admit race".into(),
                    attachments: Vec::new(),
                    skills: Vec::new(),
                    fold_if_silent: false,
                },
                ep2,
            )
            .expect_err("Agent::send must refuse dead hosted session right after session_for");
        assert!(
            send_err.is::<crate::agent::ExternalTurnRefused>(),
            "expected ExternalTurnRefused, got: {send_err:#}"
        );
        assert_eq!(
            crate::agent::running_turns(&core)?,
            0,
            "post-admission refusal must NOT leak an admitted count"
        );

        // FlushAttState failed-mint caching: N hosted outbox entries hit mint_attestation ONCE!
        {
            dir.set_owner(&core, Some("sub-carol"));
            let s_mint = sync_hosted_session(&core).context("s_mint")?;
            let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
            let tr = loopback_transport(&core, &cli_ep);
            let prev_tok = std::mem::take(&mut *dir.mint_token.lock());
            let before_calls = dir.mint_calls.load(Ordering::SeqCst);
            let mut flush_att = FlushAttState::default();
            let target_id = SecretKey::generate().public().to_string();
            for req_id in ["m1", "m2", "m3"] {
                let local_id = {
                    let mut st = core.state.store.lock();
                    st.enqueue_request_with(
                        &tid,
                        req_id.into(),
                        Vec::new(),
                        Vec::new(),
                        Caller::external_team(&hosted_caller(&target_id), "sh", req_id),
                        None,
                        crate::queue::EnqueueFields {
                            hosted_owner: s_mint.owner().map(str::to_owned),
                            ..Default::default()
                        },
                    )?
                    .0
                    .id
                };
                let o = deliver_hosted_outbox_entry(
                    &core,
                    &tr,
                    &s_mint,
                    Some(cli_ep.id()),
                    &mut flush_att,
                    &target_id,
                    OutboxPayload {
                        local_id,
                        ext_id: req_id.into(),
                        share_id: "sh".into(),
                        thread_id: tid.clone(),
                        caller: ReplyCaller {
                            email: Some("bob@acme.example".into()),
                            company_domain: Some("acme.example".into()),
                            verified_org: true,
                        },
                        payload: json!({ "text": "x", "failed": false }),
                    },
                )
                .await;
                assert_eq!(o, DeliverOutcome::TransientError);
            }
            *dir.mint_token.lock() = prev_tok;
            assert_eq!(
                dir.mint_calls.load(Ordering::SeqCst) - before_calls,
                1,
                "failed attestation mint must be cached for the rest of the flush"
            );
            tr.clear();
            cli_ep.shut(Close::restarting()).await;
        }
        cleanup_core(&dir, &core);
    }

    Ok(())
}

/// Condition #1 (Mandatory fail-on-`599f945a547` proof):
/// Alice's hosted turn is canceled on an UNBOUND host (`directory_owner` unset — both via
/// `record_locked` racing ahead AND via `cancel_hosted_reqs_for_session`), then Bob signs in
/// next. Under `599f945a547`, `hostedCancelNoticePending=1` carried no owner so Bob's
/// `transfer_hosted_cancel_notices_to_outbox` saw `owner_matches_db == true` (unbound!) and
/// enqueued Alice's canceled request into `team_reply_outbox` and sent it under Bob's attestation.
/// Under Path A, ZERO data about Alice's request is persisted or ever leaves under Bob!
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alice_cancel_on_unbound_host_never_leaks_to_bob() -> Result<()> {
    let dir = MockHostedDir::new("hosted-session-alice-to-bob-test");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));

    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    // Unbound host: `directory_owner` is NOT set in `team-sharing.sqlite`!
    dir.attach(&core, Some("sub-alice"));
    let tid = make_thread(&core, "Alice Unbound Thread")?;
    let share_id = {
        let mut db = TeamSharingDb::open(&core.state.root, &core.state.host)?
            .with_hosted_owner(Some(Some("sub-alice".into())));
        let sh = db.upsert_share(UpsertShareInput {
            id: Some("alice-unbound-share".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: Vec::new(),
        })?;
        assert!(
            db.directory_owner_block_reason(Some("sub-bob"))?.is_none(),
            "host must be unbound (directory_owner unset) to reproduce 599f945a547 theft"
        );
        sh.id
    };

    let s_alice = sync_hosted_session(&core).context("Alice hosted session")?;
    let peer_caller_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let alice_caller = hosted_caller(peer_caller_ep.id().to_string());
    let (q_rl, q_bg) = {
        let mut st = core.state.store.lock();
        let (m1, _) = st.enqueue_request(
            &tid,
            "alice running turn canceled via record_locked".into(),
            Vec::new(),
            Vec::new(),
            Caller::external_team(&alice_caller, &share_id, "ext-alice-secret-rl"),
            None,
        )?;
        if let Some(o) = &s_alice.owner() {
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                rusqlite::params![&m1.id, o],
            )?;
        }
        assert!(super::hosted_may_proceed(&st, &m1.id, &s_alice)?);
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![&tid, &m1.id],
        )?;
        let mut th = st.thread(&tid)?;
        th.status = Status::Running;
        th.request_id = Some(m1.id.clone());
        st.save_thread(&th)?;
        let (m2, _) = st.enqueue_request(
            &tid,
            "alice queued turn canceled via bg task".into(),
            Vec::new(),
            Vec::new(),
            Caller::external_team(&alice_caller, &share_id, "ext-alice-secret-bg"),
            None,
        )?;
        if let Some(o) = &s_alice.owner() {
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.hostedOwner',?2) WHERE id=?1",
                rusqlite::params![&m2.id, o],
            )?;
        }
        assert!(super::hosted_may_proceed(&st, &m2.id, &s_alice)?);
        (m1.id, m2.id)
    };

    // Hold store.lock() while sign-out runs on another thread so `record_locked` cancels `q_rl`
    // first under dead `s_alice` (exact 599f945a547 trigger!), then Step 2 cancels `q_bg`!
    let ev_idle = Prepared::new(
        &tid,
        RuntimeEvent::Status {
            status: Status::Idle,
            turn: false,
            failed_on: None,
        },
    );
    let (c_cl, s_cl, t_cl, d_cl) = (core.clone(), s_alice.clone(), tid.clone(), dir.clone());
    let end_h = EXTERNAL_SCOPE
        .scope(
            (true, Some(s_cl.clone())),
            SESSION.scope((t_cl.clone(), 0, None), async move {
                let st = c_cl.state.store.lock();
                let end_h = spawn_end_via_signout(&d_cl, &c_cl, &s_cl);
                let _ = record_event(&c_cl, st, &t_cl, true, |_| true, ev_idle);
                end_h
            }),
        )
        .await;
    end_h.join().unwrap();

    // Wait for background cancellation of `q_bg` to finish as well.
    let dl = tokio::time::Instant::now() + WAIT;
    loop {
        let (o1, o2) = {
            let st = core.state.store.lock();
            (
                st.external_team_caller_for_request(&tid, &q_rl)?
                    .and_then(|m| m.outcome),
                st.external_team_caller_for_request(&tid, &q_bg)?
                    .and_then(|m| m.outcome),
            )
        };
        if o1.as_deref() == Some("canceled") && o2.as_deref() == Some("canceled") {
            break;
        }
        assert!(tokio::time::Instant::now() < dl, "Alice turns not canceled");
        tokio::time::sleep(Duration::from_millis(15)).await;
    }

    // Bob signs in next on the SAME unbound host!
    let before_mints = dir.mint_calls.load(Ordering::SeqCst);
    dir.set_owner(&core, Some("sub-bob"));
    let s_bob = sync_hosted_session(&core).context("Bob hosted session")?;
    assert!(s_bob.is_live() && s_bob.owner() == Some("sub-bob"));
    tokio::time::sleep(Duration::from_millis(80)).await;

    // 1. ZERO persisted cancel notices in team_meta or team_reply_outbox!
    let db = TeamSharingDb::open(&core.state.root, &core.state.host)?;
    assert!(
        db.due_replies(i64::MAX)?.is_empty(),
        "Bob's sign-in MUST NOT enqueue Alice's canceled turns into team_reply_outbox"
    );
    drop(db);
    // 2. ZERO `hostedCancelNoticePending` flags in threads.sqlite!
    let pending_flags: i64 = core.state.store.lock().conn.query_row(
        "SELECT count(*) FROM requests WHERE json_extract(body, '$.hostedCancelNoticePending') IS NOT NULL",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(pending_flags, 0);
    // 3. Flushing reply outbox under Bob's live session delivers ZERO frames & mints ZERO attestations!
    let bob_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let tr_bob = loopback_transport(&core, &bob_ep);
    let sent = super::iroh_transport::flush_reply_outbox_with(&core, &tr_bob).await?;
    assert_eq!(sent, 0, "Nothing about Alice's request may leave under Bob");
    assert_eq!(
        dir.mint_calls.load(Ordering::SeqCst),
        before_mints,
        "Bob must not even mint an attestation for Alice's canceled requests"
    );

    tr_bob.clear();
    bob_ep.shut(Close::restarting()).await;
    peer_caller_ep.shut(Close::restarting()).await;
    cleanup_core(&dir, &core);
    Ok(())
}

/// Condition #2 (Caller-side Option A):
/// When no `DeliverResult` arrives before `deadline_ms` (provider signed out, switched accounts,
/// disabled sharing, or crashed), `HOSTED_FENCE_REAPER` / `reconcile_hosted_outbound_fence`:
/// 1. Posts a visible `PeerEvent` (`id = "team-reply-expired:{req_id}"`, `kind = PeerKind::Failure`,
///    `from = "external:{peer_id}"`, plain framed message) BEFORE deleting each expired route,
///    emits it, and wakes `caller_thread_id`;
/// 2. Leaves any genuine pre-expiry reply (`state = 'delivered'`, `"team-reply:{req_id}"`) untouched;
/// 3. Rejects late post-expiry `DeliverResult` cleanly and schedules reaping;
/// 4. Cleans up expired routes for deleted or hard-purged caller threads and lowers `v10` (`uv=2`);
/// 5. Schedules reaping on restart (`sync_share_fence`) even if `deadline_ms` passed while offline!
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_expired_pending_hosted_route_posts_visible_failure_and_wakes_caller() -> Result<()>
{
    let dir = MockHostedDir::new("hosted-session-caller-expiry-test");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));

    let (_tmp, core, tid_caller, _, share_id, s_bob) = setup_hosted_core(&dir, "sub-bob").await?;
    let tid_deleted = make_thread(&core, "Deleted Caller Thread")?;
    core.state.store.lock().delete_thread(&tid_deleted)?;

    let peer_alice = SecretKey::generate().public().to_string();
    let alice_caller = hosted_caller(peer_alice.clone());
    let now = chrono::Utc::now().timestamp_millis();

    // Seed: (a) expiring route, (b) genuine route answered before expiry, (c) late-reply expired route,
    //       (d) deleted-thread expired route, (e) purged/nonexistent-thread expired route.
    {
        let _g = rpcs::lock_share_mutations();
        super::set_hosted_outbound_fence_durable(&mut core.state.store.lock(), true)?;
        let mut db = TeamSharingDb::open(&core.state.root, &core.state.host)?;
        for (req_id, caller_tid, dl_ms) in [
            ("req-expire-1", tid_caller.as_str(), now + 120),
            ("req-genuine-1", tid_caller.as_str(), now + 60_000),
            ("req-late-1", tid_caller.as_str(), now - 1_000),
            ("req-deleted-1", tid_deleted.as_str(), now - 1_000),
            ("req-purged-1", "nonexistent-purged-thread", now - 1_000),
        ] {
            db.upsert_hosted_request_route_durable(
                &RemoteRequestRoute {
                    request_id: req_id.into(),
                    peer_id: peer_alice.clone(),
                    caller_thread_id: caller_tid.into(),
                    share_id: share_id.clone(),
                    deadline_ms: dl_ms,
                    state: "pending_hosted".into(),
                },
                s_bob.owner(),
            )?;
        }
    }

    // (b) Genuine reply arrives BEFORE expiry -> delivered cleanly with `"team-reply:req-genuine-1"`.
    let genuine_resp = deliver_result_idempotent(
        &core,
        &alice_caller,
        Some(&s_bob),
        "req-genuine-1",
        &share_id,
        "alice-t",
        json!({ "text": "genuine answer before expiry", "failed": false }),
    )?;
    assert!(matches!(genuine_resp, TeamResponse::ResultDelivered));

    // (c) Late reply arrives AFTER expiry -> rejected cleanly AND schedules reaper!
    let late_resp = deliver_result_idempotent(
        &core,
        &alice_caller,
        Some(&s_bob),
        "req-late-1",
        &share_id,
        "alice-t",
        json!({ "text": "too late", "failed": false }),
    )?;
    assert!(
        matches!(late_resp, TeamResponse::Error { ref code, .. } if code == "not_found"),
        "expired route must reject late DeliverResult: {late_resp:?}"
    );

    // Wait for HOSTED_FENCE_REAPER to expire all 4 pending_hosted routes and lower uv=10 -> uv=2!
    let dl = tokio::time::Instant::now() + WAIT;
    loop {
        let db = TeamSharingDb::open(&core.state.root, &core.state.host)?;
        let uv: i64 = core
            .state
            .store
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        let remaining_exp = db.get_request_route("req-expire-1")?.is_some()
            || db.get_request_route("req-late-1")?.is_some()
            || db.get_request_route("req-deleted-1")?.is_some()
            || db.get_request_route("req-purged-1")?.is_some();
        if !remaining_exp && uv < 10 {
            assert!(
                db.hosted_request_route_owner("req-expire-1")?.is_none(),
                "route owner metadata must be cleaned up with expired route"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < dl,
            "reaper did not expire routes and lower fence (uv={uv}, remaining={remaining_exp})"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Verify caller thread's transcript items contain exact visible failure events AND genuine reply!
    let page = core.state.store.lock().transcript_page(&tid_caller, None)?;
    let items_json = serde_json::to_string(&page)?;
    assert!(
        items_json.contains("team-reply-expired:req-expire-1"),
        "caller thread must show visible expiry event for req-expire-1: {items_json}"
    );
    assert!(
        items_json.contains("team-reply-expired:req-late-1"),
        "caller thread must show visible expiry event for req-late-1: {items_json}"
    );
    assert!(
        items_json.contains("team-reply:req-genuine-1"),
        "genuine pre-expiry reply must remain untouched: {items_json}"
    );
    assert!(
        !items_json.contains("team-reply-expired:req-genuine-1"),
        "genuine delivered route must NEVER get an expiry failure event: {items_json}"
    );
    assert!(
        items_json.contains("never replied") && items_json.contains("send it again"),
        "expiry failure event must tell caller the teammate never replied and can resend: {items_json}"
    );

    // Inspect exact PeerEvent metadata on the peer_inbox / items rows (`PeerKind::Failure`, `external:{peer}`).
    let (exp_kind, exp_from): (String, String) = core.state.store.lock().conn.query_row(
        "SELECT json_extract(body, '$.peer.kind'), json_extract(body, '$.from') FROM items WHERE thread_id=?1 AND id='team-reply-expired:req-expire-1'",
        [&tid_caller],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    assert_eq!(exp_kind, "failure");
    assert_eq!(exp_from, format!("external:{peer_alice}"));

    // A late DeliverResult arriving AFTER the reaper deleted `req-expire-1` is cleanly rejected!
    let after_reap = deliver_result_idempotent(
        &core,
        &alice_caller,
        Some(&s_bob),
        "req-expire-1",
        &share_id,
        "alice-t",
        json!({ "text": "after reaper", "failed": false }),
    )?;
    assert!(
        matches!(after_reap, TeamResponse::Error { ref code, .. } if code == "not_found"),
        "late reply after reaper must be rejected: {after_reap:?}"
    );

    // (e) Startup / `sync_share_fence` with an already-expired route (deadline passed offline)
    //     MUST STILL schedule the reaper and deliver `team-reply-expired:req-offline-exp`!
    {
        let _g = rpcs::lock_share_mutations();
        TeamSharingDb::open(&core.state.root, &core.state.host)?
            .upsert_hosted_request_route_durable(
                &RemoteRequestRoute {
                    request_id: "req-offline-exp".into(),
                    peer_id: peer_alice.clone(),
                    caller_thread_id: tid_caller.clone(),
                    share_id: share_id.clone(),
                    deadline_ms: now - 5_000,
                    state: "pending_hosted".into(),
                },
                s_bob.owner(),
            )?;
    }
    rpcs::sync_share_fence(&core)?;
    let dl2 = tokio::time::Instant::now() + WAIT;
    loop {
        let done = TeamSharingDb::open(&core.state.root, &core.state.host)?
            .get_request_route("req-offline-exp")?
            .is_none();
        if done {
            break;
        }
        assert!(
            tokio::time::Instant::now() < dl2,
            "sync_share_fence must reap already-expired pending_hosted routes after offline restart"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let page2 = core.state.store.lock().transcript_page(&tid_caller, None)?;
    assert!(
        serde_json::to_string(&page2)?.contains("team-reply-expired:req-offline-exp"),
        "offline-expired route must still post visible failure event on restart"
    );

    cleanup_core(&dir, &core);
    Ok(())
}

/// Regression for PR review P1 #1:
/// A hosted `Status::Failed` turn settles and enqueues a reply in `team_reply_outbox` while
/// Alice's session is live. When Alice signs out / disables sharing, session cancellation marks
/// the request `outcome = 'canceled'` AND removes its outbox entry; even an entry already loaded
/// in memory by an in-flight flush (or a completed Alice reply on an unbound host) is permanently
/// rejected under both Alice's replacement session and Bob's session with ZERO bytes sent!
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn canceled_failed_hosted_reply_never_delivers_under_replacement_session() -> Result<()> {
    let dir = MockHostedDir::new("hosted-session-pr-review-p1-outbox");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));

    let tmp = tempfile::tempdir()?;
    let core = core_at(tmp.path())?;
    core.state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    // Unbound host so Bob signing in next would NOT be blocked by `directory_owner`.
    dir.attach(&core, Some("sub-alice"));
    let tid = make_thread(&core, "Alice Failed Turn Outbox")?;
    let share_id = TeamSharingDb::open(&core.state.root, &core.state.host)?
        .with_hosted_owner(Some(Some("sub-alice".into())))
        .upsert_share(UpsertShareInput {
            id: Some("alice-fail-outbox-share".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: tid.clone(),
            host_ids: vec![core.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: Vec::new(),
        })?
        .id;

    let s_alice = sync_hosted_session(&core).context("s_alice")?;
    let peer_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let tr = loopback_transport(&core, &cli_ep);
    let caller = hosted_caller(peer_ep.id().to_string());

    // 1. Admit hosted turns via real `enqueue_hosted_external_turn` (stamps `$.hostedOwner="sub-alice"`
    //    atomically on `requests.body`), then settle `r_fail` (`Status::Failed`) & `r_replied` (`Status::Idle`).
    let admit_and_settle = |ext_id: &str, status: &str, s: &Arc<HostedSession>| -> Result<String> {
        let rid = super::enqueue_hosted_external_turn(
            &core,
            s,
            ExternalTurnInput {
                caller: &caller,
                share_id: &share_id,
                thread_id: &tid,
                external_request_id: ext_id,
                kind: ExternalContextKind::Request,
                text: ext_id,
                min_share_set_version: None,
            },
        )?
        .expect("admitted hosted turn");
        let mut st = core.state.store.lock();
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![&tid, &rid],
        )?;
        let mut th = st.thread(&tid)?;
        th.status = Status::Running;
        th.request_id = Some(rid.clone());
        st.save_thread(&th)?;
        st.event(&json!({
            "kind": "status",
            "threadId": tid,
            "status": status,
            "turn": false
        }))?;
        Ok(rid)
    };
    let r_fail = admit_and_settle("ext-fail-before-cancel", "failed", &s_alice)?;
    let r_replied = admit_and_settle("ext-replied-before-switch", "idle", &s_alice)?;
    let due_init =
        TeamSharingDb::open(&core.state.root, &core.state.host)?.due_replies(i64::MAX)?;
    assert_eq!(
        due_init.len(),
        2,
        "both settled replies should start in team_reply_outbox"
    );

    // (3) Rollback cleanliness: `team_reply_outbox.payload_json` carries NO `hostedOwner`
    //     (persisted `requests.body.$.hostedOwner` is the single source of truth; pre-change
    //     readers on rollback cannot leak account subjects on the wire!).
    let rep_row = due_init
        .iter()
        .find(|e| e.request_id == r_replied)
        .context("r_replied outbox row")?;
    assert!(
        !rep_row.payload_json.contains("hostedOwner"),
        "team_reply_outbox.payload_json MUST NOT store hostedOwner (rollback leak): {}",
        rep_row.payload_json
    );
    assert_eq!(
        core.state
            .store
            .lock()
            .request_hosted_state(&r_replied)?
            .and_then(|(o, _)| o)
            .as_deref(),
        Some("sub-alice"),
        "requests.body.$.hostedOwner must be the sole provenance store"
    );
    let preloaded_replied =
        super::iroh_transport::parse_outbox_payload(&rep_row.request_id, &rep_row.payload_json)
            .context("parse outbox payload")?;
    assert!(
        preloaded_replied.payload.get("hostedOwner").is_none(),
        "DeliverResult wire payload must never carry hostedOwner: {}",
        preloaded_replied.payload
    );

    // 2. Synchronous end-session commit inside swap + pre-SQLite cancel window + Swap test +
    //    Loaded-before-cancel test:
    //    Verify `before_cancel_hosted_sqlite` sees no live replacement session installed yet
    //    while SQLite WAL reader still sees pre-commit outcome; once `end_via_signout` returns,
    //    BOTH `r_fail` (canceled) AND `r_replied` (`externalReplyDelivered=true`) are ALREADY
    //    committed in SQLite BEFORE `s_alice_2` is installed!
    let mut flush_att = FlushAttState::default();
    let before_mints = dir.mint_calls.load(Ordering::SeqCst);
    let hook_seen = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook_seen_cl = hook_seen.clone();
    let (core_h, tid_h, r_fail_h) = (core.clone(), tid.clone(), r_fail.clone());
    push_test_hook(
        "before_cancel_hosted_sqlite",
        core.state.root.to_string_lossy().into_owned(),
        move || {
            assert!(
                !super::hosted_root_may_proceed(&core_h.state.root, |s| s.is_live()
                    && s.owner() == Some("sub-alice")),
                "no live hosted session may exist while cancel_reqs_sql has not yet committed SQLite"
            );
            let pre_commit_out = core_h
                .state
                .reader
                .lock()
                .external_team_caller_for_request(&tid_h, &r_fail_h)
                .ok()
                .flatten()
                .and_then(|m| m.outcome);
            assert_ne!(
                pre_commit_out.as_deref(),
                Some("canceled"),
                "SQLite WAL reader must still see pre-commit outcome inside before_cancel_hosted_sqlite"
            );
            hook_seen_cl.store(true, Ordering::SeqCst);
        },
    );
    end_via_signout(&dir, &core);
    assert!(
        hook_seen.load(Ordering::SeqCst),
        "before_cancel_hosted_sqlite hook must have fired synchronously inside sync_hosted_session"
    );
    // Synchronously committed BEFORE `s_alice_2` can even be installed!
    assert_eq!(
        core.state
            .store
            .lock()
            .external_team_caller_for_request(&tid, &r_fail)?
            .and_then(|m| m.outcome)
            .as_deref(),
        Some("canceled")
    );
    assert!(
        !core
            .state
            .store
            .lock()
            .external_reply_deliverable(&tid, &r_replied)?,
        "s1's settled-but-undelivered reply must already be marked externalReplyDelivered=true synchronously"
    );

    // Re-sign in as Alice (`s_alice_2`):
    dir.set_owner(&core, Some("sub-alice"));
    let s_alice_2 = sync_hosted_session(&core).context("s_alice_2")?;

    // (2) Loaded-before-cancel test: `preloaded_replied` (`r_replied`, `outcome="replied"`,
    //     loaded into memory BEFORE `s_alice` ended) MUST return `PermanentReject` under `s_alice_2`
    //     because `outbox_may_proceed` checks persisted `externalReplyDelivered = 0`!
    let preloaded_replied_outcome = deliver_hosted_outbox_entry(
        &core,
        &tr,
        &s_alice_2,
        Some(cli_ep.id()),
        &mut flush_att,
        &peer_ep.id().to_string(),
        preloaded_replied,
    )
    .await;
    assert_eq!(
        preloaded_replied_outcome,
        DeliverOutcome::PermanentReject,
        "settled reply loaded before session-end cancel MUST stay blocked under s2"
    );
    assert_eq!(dir.mint_calls.load(Ordering::SeqCst), before_mints);

    // Preloaded canceled `r_fail` also PermanentRejects under `s_alice_2`!
    let preloaded_fail_outcome = deliver_hosted_outbox_entry(
        &core,
        &tr,
        &s_alice_2,
        Some(cli_ep.id()),
        &mut flush_att,
        &peer_ep.id().to_string(),
        OutboxPayload {
            local_id: r_fail.clone(),
            ext_id: "ext-fail-before-cancel".into(),
            share_id: share_id.clone(),
            thread_id: tid.clone(),
            caller: ReplyCaller {
                email: Some("bob@acme.example".into()),
                company_domain: Some("acme.example".into()),
                verified_org: true,
            },
            payload: json!({ "text": "preloaded canceled payload", "failed": true }),
        },
    )
    .await;
    assert_eq!(preloaded_fail_outcome, DeliverOutcome::PermanentReject);
    assert_eq!(dir.mint_calls.load(Ordering::SeqCst), before_mints);

    // (1) Swap test: `s_alice_2` settles a brand-new reply `r_s2_new` right after `s_alice` ended ->
    //     `r_s2_new` stays deliverable & in `team_reply_outbox` (while `s_alice`'s `r_replied` &
    //     `r_fail` are purged and never delivered!).
    let r_s2_new = admit_and_settle("ext-s2-fresh-reply", "idle", &s_alice_2)?;
    let dl = tokio::time::Instant::now() + WAIT;
    loop {
        let due_now =
            TeamSharingDb::open(&core.state.root, &core.state.host)?.due_replies(i64::MAX)?;
        if !due_now
            .iter()
            .any(|e| e.request_id == r_fail || e.request_id == r_replied)
        {
            assert!(
                due_now.iter().any(|e| e.request_id == r_s2_new),
                "s2's fresh reply must NOT be wiped by s1's cleanup"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < dl,
            "s1 outbox entries were not purged"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        core.state
            .store
            .lock()
            .external_reply_deliverable(&tid, &r_s2_new)?,
        "s2's fresh reply must remain deliverable in threads.sqlite"
    );
    let s2_new_row = TeamSharingDb::open(&core.state.root, &core.state.host)?
        .due_replies(i64::MAX)?
        .into_iter()
        .find(|e| e.request_id == r_s2_new)
        .context("r_s2_new outbox row")?;
    let s2_parsed =
        super::iroh_transport::parse_outbox_payload(&r_s2_new, &s2_new_row.payload_json)
            .context("parse s2_new")?;
    let s2_outcome = deliver_hosted_outbox_entry(
        &core,
        &tr,
        &s_alice_2,
        Some(cli_ep.id()),
        &mut flush_att,
        &peer_ep.id().to_string(),
        s2_parsed,
    )
    .await;
    assert_ne!(
        s2_outcome,
        DeliverOutcome::PermanentReject,
        "s2's fresh reply must pass provenance and attempt delivery (not PermanentReject)"
    );

    // Ownerless request row (`$.hostedOwner = None`) under signed-in `s_alice_2` MUST PermanentReject!
    let r_ownerless = {
        let mut st = core.state.store.lock();
        st.enqueue_request_with(
            &tid,
            "ownerless".into(),
            Vec::new(),
            Vec::new(),
            Caller::external_team(&caller, &share_id, "ext-ownerless-outbox"),
            None,
            crate::queue::EnqueueFields::default(),
        )?
        .0
        .id
    };
    let missing_owner_outcome = deliver_hosted_outbox_entry(
        &core,
        &tr,
        &s_alice_2,
        Some(cli_ep.id()),
        &mut flush_att,
        &peer_ep.id().to_string(),
        OutboxPayload {
            local_id: r_ownerless,
            ext_id: "ext-ownerless-outbox".into(),
            share_id: share_id.clone(),
            thread_id: tid.clone(),
            caller: ReplyCaller {
                email: Some("bob@acme.example".into()),
                company_domain: Some("acme.example".into()),
                verified_org: true,
            },
            payload: json!({ "text": "ownerless payload", "failed": false }),
        },
    )
    .await;
    assert_eq!(
        missing_owner_outcome,
        DeliverOutcome::PermanentReject,
        "hosted outbox entry missing $.hostedOwner must PermanentReject under a signed-in session"
    );

    // (a) Reply settled during sign-out / account switch (originating `s_alice_2` died while
    //     `store.lock()` held for settlement): MUST NOT enqueue into outbox, MUST NOT leave
    //     `externalReplyDelivered = 0`, and MUST NOT resurrect on reconcile/restart!
    let r_switch_settle = {
        let mut st = core.state.store.lock();
        let rid = st
            .enqueue_request_with(
                &tid,
                "settle during switch".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, &share_id, "ext-settle-during-switch"),
                None,
                crate::queue::EnqueueFields {
                    hosted_owner: Some("sub-alice".into()),
                    ..Default::default()
                },
            )?
            .0
            .id;
        assert!(super::hosted_may_proceed(&st, &rid, &s_alice_2)?);
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![&tid, &rid],
        )?;
        let mut th = st.thread(&tid)?;
        th.status = Status::Running;
        th.request_id = Some(rid.clone());
        st.save_thread(&th)?;
        let end_h = spawn_end_via_signout(&dir, &core, &s_alice_2);
        st.event(&json!({
            "kind": "status",
            "threadId": tid,
            "status": "idle",
            "turn": false
        }))?;
        drop(st);
        end_h.join().unwrap();
        rid
    };
    assert!(
        !TeamSharingDb::open(&core.state.root, &core.state.host)?
            .due_replies(i64::MAX)?
            .iter()
            .any(|e| e.request_id == r_switch_settle),
        "reply settled after originating HostedSession died must NOT be enqueued"
    );
    assert!(
        !core
            .state
            .store
            .lock()
            .undelivered_external_replies()?
            .iter()
            .any(|u| u.local_request_id == r_switch_settle),
        "dead-session settlement must NOT leave externalReplyDelivered=0 to resurrect on restart"
    );

    // (b) Crash recovery (`reconcile`) after a plain daemon restart preserves originating
    //     `$.hostedOwner = "sub-alice"` on an unbound host: Bob PermanentRejects with ZERO mints!
    let (_tmp_rec, core_rec) = crate::session_tests::core()?;
    core_rec
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled = true;
    dir.attach(&core_rec, Some("sub-alice"));
    let tid_rec = make_thread(&core_rec, "Crash Recovery Owner")?;
    let sh_rec = TeamSharingDb::open(&core_rec.state.root, &core_rec.state.host)?
        .with_hosted_owner(Some(Some("sub-alice".into())))
        .upsert_share(UpsertShareInput {
            id: Some("alice-rec-share".into()),
            target_kind: ShareTargetKind::Thread,
            target_id: tid_rec.clone(),
            host_ids: vec![core_rec.state.host.clone()],
            audience_kind: AudienceKind::Org,
            permission: SharePermission::Write,
            writes_paused: false,
            acl: Vec::new(),
        })?
        .id;
    let s_rec_alice = sync_hosted_session(&core_rec).context("s_rec_alice")?;
    let r_rec = super::enqueue_hosted_external_turn(
        &core_rec,
        &s_rec_alice,
        ExternalTurnInput {
            caller: &caller,
            share_id: &sh_rec,
            thread_id: &tid_rec,
            external_request_id: "ext-crash-rec",
            kind: ExternalContextKind::Request,
            text: "crash recovery",
            min_share_set_version: None,
        },
    )?
    .expect("admitted r_rec");
    {
        let mut st = core_rec.state.store.lock();
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![&tid_rec, &r_rec],
        )?;
        let mut th = st.thread(&tid_rec)?;
        th.status = Status::Running;
        th.request_id = Some(r_rec.clone());
        st.save_thread(&th)?;
        st.event(&json!({
            "kind": "status",
            "threadId": tid_rec,
            "status": "idle",
            "turn": false
        }))?;
    }
    // Simulate crash losing `team_reply_outbox` row + daemon restart where Bob signs in next!
    TeamSharingDb::open(&core_rec.state.root, &core_rec.state.host)?.ack_reply(&r_rec)?;
    super::simulate_restart_clear_hosted_root(&core_rec.state.root);
    super::iroh_transport::invalidate_reconcile(&core_rec.state.root);
    dir.set_owner(&core_rec, Some("sub-bob"));
    let s_rec_bob = sync_hosted_session(&core_rec).context("s_rec_bob")?;
    assert_eq!(s_rec_bob.owner(), Some("sub-bob"));
    assert_eq!(
        core_rec
            .state
            .store
            .lock()
            .request_hosted_state(&r_rec)?
            .and_then(|(o, _)| o)
            .as_deref(),
        Some("sub-alice"),
        "crash recovery must preserve originating hostedOwner in requests.body"
    );
    let tr_rec = loopback_transport(&core_rec, &cli_ep);
    let before_mints_rec = dir.mint_calls.load(Ordering::SeqCst);
    let sent = super::iroh_transport::flush_reply_outbox_with(&core_rec, &tr_rec).await?;
    assert_eq!(
        sent, 0,
        "Bob must never transmit Alice's crash-recovered outbox reply"
    );
    assert_eq!(dir.mint_calls.load(Ordering::SeqCst), before_mints_rec);
    assert!(
        TeamSharingDb::open(&core_rec.state.root, &core_rec.state.host)?
            .due_replies(i64::MAX)?
            .is_empty(),
        "cross-account rejected outbox row must be cleared from outbox"
    );
    tr_rec.clear();
    cleanup_core(&dir, &core_rec);

    tr.clear();
    cli_ep.shut(Close::restarting()).await;
    peer_ep.shut(Close::restarting()).await;
    cleanup_core(&dir, &core);
    Ok(())
}

/// Exhaustive enum-checked 5-exit × 5-case table-driven provenance matrix proving that
/// EVERY hosted exit (`Bind`, `Inherit`, `StartupResolve`, `SettleAndEnqueue`, `Send`)
/// enforces the single `$.hostedOwner` provenance rule (`hosted_may_proceed`) across all
/// 5 cases: OwnerMatches, OwnerDiffers, OwnerMissing, SessionEnded, and DaemonRestartRow.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ProvenanceExit {
    Bind,
    Inherit,
    StartupResolve,
    SettleAndEnqueue,
    Send,
}
impl ProvenanceExit {
    const ALL: [Self; 5] = [
        Self::Bind,
        Self::Inherit,
        Self::StartupResolve,
        Self::SettleAndEnqueue,
        Self::Send,
    ];
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum ProvenanceCase {
    OwnerMatches,
    OwnerDiffers,
    OwnerMissing,
    SessionEnded,
    DaemonRestartRow,
}
impl ProvenanceCase {
    const ALL: [Self; 5] = [
        Self::OwnerMatches,
        Self::OwnerDiffers,
        Self::OwnerMissing,
        Self::SessionEnded,
        Self::DaemonRestartRow,
    ];
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hosted_provenance_five_exit_matrix() -> Result<()> {
    let dir = MockHostedDir::new("hosted-provenance-5x5-matrix");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));
    let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let peer_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
    let mut covered = HashSet::new();

    for &exit in &ProvenanceExit::ALL {
        for &case in &ProvenanceCase::ALL {
            let (_tmp, core, tid, _, share_id, s_alice) =
                setup_hosted_core(&dir, "sub-alice").await?;
            let caller = hosted_caller(peer_ep.id().to_string());
            let seed_row = |st: &mut crate::store::Store,
                            ext_id: &str,
                            owner: Option<&str>|
             -> Result<String> {
                Ok(st
                    .enqueue_request_with(
                        &tid,
                        format!("req-{ext_id}"),
                        Vec::new(),
                        Vec::new(),
                        Caller::external_team(&caller, &share_id, ext_id),
                        None,
                        crate::queue::EnqueueFields {
                            hosted_owner: owner.map(str::to_owned),
                            ..Default::default()
                        },
                    )?
                    .0
                    .id)
            };
            let (persisted_owner, target_session): (Option<&str>, Arc<HostedSession>) = match case {
                ProvenanceCase::OwnerMatches => (Some("sub-alice"), s_alice.clone()),
                ProvenanceCase::OwnerDiffers => {
                    super::simulate_restart_clear_hosted_root(&core.state.root);
                    dir.set_owner(&core, Some("sub-bob"));
                    let s_bob = sync_hosted_session(&core).context("s_bob")?;
                    (Some("sub-alice"), s_bob)
                }
                ProvenanceCase::OwnerMissing => (None, s_alice.clone()),
                ProvenanceCase::SessionEnded => {
                    end_via_signout(&dir, &core);
                    (Some("sub-alice"), s_alice.clone())
                }
                ProvenanceCase::DaemonRestartRow => {
                    super::simulate_restart_clear_hosted_root(&core.state.root);
                    let s_restarted = sync_hosted_session(&core).context("s_restarted")?;
                    (Some("sub-alice"), s_restarted)
                }
            };
            let expect_allow = matches!(
                case,
                ProvenanceCase::OwnerMatches | ProvenanceCase::DaemonRestartRow
            );

            match exit {
                ProvenanceExit::Bind => {
                    let mut st = core.state.store.lock();
                    let rid = seed_row(&mut st, "bind", persisted_owner)?;
                    let ok = super::hosted_may_proceed(&st, &rid, &target_session)?;
                    assert_eq!(ok, expect_allow, "Bind/{case:?}");
                }
                ProvenanceExit::Inherit => {
                    let mut st = core.state.store.lock();
                    let prev_id = seed_row(&mut st, "inh-prev", persisted_owner)?;
                    if case == ProvenanceCase::OwnerMatches {
                        assert!(super::hosted_may_proceed(&st, &prev_id, &target_session)?);
                    }
                    let inh_caller = Caller::external_team(&caller, &share_id, "ext-inh-new");
                    let created = super::enqueue_hosted_followup(
                        &mut st,
                        &tid,
                        Some(&prev_id),
                        "inh-new".into(),
                        Vec::new(),
                        Vec::new(),
                        inh_caller,
                        None,
                        Default::default(),
                    )?
                    .map(|(m, _)| m.id);
                    assert_eq!(created.is_some(), expect_allow, "Inherit/{case:?}");
                    if let Some(new_id) = created {
                        assert_eq!(
                            st.request_hosted_state(&new_id)?
                                .and_then(|(o, _)| o)
                                .as_deref(),
                            Some("sub-alice"),
                            "Inherit/{case:?} must atomically stamp prev owner"
                        );
                    }
                }
                ProvenanceExit::StartupResolve => {
                    let mut st = core.state.store.lock();
                    let rid = seed_row(&mut st, "resolve", persisted_owner)?;
                    let meta = st
                        .external_team_caller_for_request(&tid, &rid)?
                        .context("meta")?;
                    let res = super::resolve_hosted_session_for_turn(&core, &st, &meta);
                    assert_eq!(res.is_ok(), expect_allow, "StartupResolve/{case:?}");
                }
                ProvenanceExit::SettleAndEnqueue => {
                    let rid = {
                        let mut st = core.state.store.lock();
                        let rid = seed_row(&mut st, "settle", persisted_owner)?;
                        if case == ProvenanceCase::OwnerMatches {
                            assert!(super::hosted_may_proceed(&st, &rid, &target_session)?);
                        }
                        st.conn.execute(
                            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                            rusqlite::params![&tid, &rid],
                        )?;
                        let mut th = st.thread(&tid)?;
                        th.status = Status::Running;
                        th.request_id = Some(rid.clone());
                        st.save_thread(&th)?;
                        st.event(&json!({
                            "kind": "status",
                            "threadId": tid,
                            "status": "idle",
                            "turn": false
                        }))?;
                        rid
                    };
                    let in_outbox = TeamSharingDb::open(&core.state.root, &core.state.host)?
                        .due_replies(i64::MAX)?
                        .iter()
                        .any(|e| e.request_id == rid);
                    assert_eq!(in_outbox, expect_allow, "SettleAndEnqueue/{case:?}");
                    let in_undeliv = core
                        .state
                        .store
                        .lock()
                        .undelivered_external_replies()?
                        .iter()
                        .any(|u| u.local_request_id == rid);
                    assert_eq!(
                        in_undeliv, expect_allow,
                        "SettleAndEnqueue/{case:?} undelivered_external_replies"
                    );
                }
                ProvenanceExit::Send => {
                    let rid = {
                        let mut st = core.state.store.lock();
                        seed_row(&mut st, "send", persisted_owner)?
                    };
                    let tr = loopback_transport(&core, &cli_ep);
                    let mut flush_att = FlushAttState::default();
                    let out = deliver_hosted_outbox_entry(
                        &core,
                        &tr,
                        &target_session,
                        Some(cli_ep.id()),
                        &mut flush_att,
                        &peer_ep.id().to_string(),
                        OutboxPayload {
                            local_id: rid,
                            ext_id: "ext-send".into(),
                            share_id: share_id.clone(),
                            thread_id: tid.clone(),
                            caller: ReplyCaller {
                                email: Some("bob@acme.example".into()),
                                company_domain: Some("acme.example".into()),
                                verified_org: true,
                            },
                            payload: json!({ "text": "x", "failed": false }),
                        },
                    )
                    .await;
                    tr.clear();
                    match case {
                        // Allowed cases pass provenance and hit loopback dial TransientError (not PermanentReject).
                        ProvenanceCase::OwnerMatches | ProvenanceCase::DaemonRestartRow => {
                            assert_ne!(out, DeliverOutcome::PermanentReject, "Send/{case:?}");
                        }
                        ProvenanceCase::OwnerDiffers | ProvenanceCase::OwnerMissing => {
                            assert_eq!(out, DeliverOutcome::PermanentReject, "Send/{case:?}");
                        }
                        ProvenanceCase::SessionEnded => {
                            assert_eq!(out, DeliverOutcome::TransientError, "Send/{case:?}");
                        }
                    }
                }
            }
            cleanup_core(&dir, &core);
            covered.insert((exit, case));
        }
    }
    assert_eq!(
        covered.len(),
        ProvenanceExit::ALL.len() * ProvenanceCase::ALL.len()
    );
    assert_eq!(covered.len(), 25);
    cli_ep.shut(Close::restarting()).await;
    peer_ep.shut(Close::restarting()).await;
    Ok(())
}

/// Focused regressions for P1 #1 (ONE-transaction session end prevents dead-session
/// `replied`/`retired` resurrection & `uv=10` pin), P1 #2 (signed-out restart inherit
/// preserves owner without false reject & cross-account restart inherit cancels without
/// owner laundering), and live cancel/retire settlements with zero in-memory request map.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dead_session_settle_restart_inherit_and_bounded_requests_regressions() -> Result<()> {
    let dir = MockHostedDir::new("hosted-p1-p2-consolidation-regressions");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));

    // --- P1 #1: Dead-session `replied` & `retired` settlement + commit-to-enqueue race ---
    {
        let (_tmp, core, tid, _, share_id, s_alice) = setup_hosted_core(&dir, "sub-alice").await?;
        let peer = SecretKey::generate().public().to_string();
        let caller = hosted_caller(peer);
        // Seed a `replied` request settled right BEFORE `s_alice` ended (commit-to-enqueue race:
        // simulate `externalReplyDelivered = 0` still sitting in `threads.sqlite` when `s_alice` ends).
        let r_live_race = super::enqueue_hosted_external_turn(
            &core,
            &s_alice,
            ExternalTurnInput {
                caller: &caller,
                share_id: &share_id,
                thread_id: &tid,
                external_request_id: "ext-p1-race-replied",
                kind: ExternalContextKind::Request,
                text: "race replied",
                min_share_set_version: None,
            },
        )?
        .expect("admitted");
        {
            let mut st = core.state.store.lock();
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid, &r_live_race],
            )?;
            let mut th = st.thread(&tid)?;
            th.status = Status::Running;
            th.request_id = Some(r_live_race.clone());
            st.save_thread(&th)?;
            st.event(&json!({
                "kind": "status",
                "threadId": tid,
                "status": "idle",
                "turn": false
            }))?;
        }
        // Also seed a queued request retired AFTER `s_alice` ended (before bg cancel runs).
        let r_dead_retire = {
            let mut st = core.state.store.lock();
            let rid = st
                .enqueue_request_with(
                    &tid,
                    "dead retired".into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, &share_id, "ext-p1-dead-retired"),
                    None,
                    crate::queue::EnqueueFields {
                        hosted_owner: Some("sub-alice".into()),
                        ..Default::default()
                    },
                )?
                .0
                .id;
            assert!(super::hosted_may_proceed(&st, &rid, &s_alice)?);
            rid
        };
        // Hold store.lock() while sign-out runs on another thread so `settle_retired_requests`
        // runs under dead `s_alice` before Step 2 commits ONE-tx session end!
        let end_h = {
            let mut st = core.state.store.lock();
            let end_h = spawn_end_via_signout(&dir, &core, &s_alice);
            st.settle_retired_requests(&tid)?;
            assert!(
                !st.undelivered_external_replies()?
                    .iter()
                    .any(|u| u.local_request_id == r_dead_retire),
                "dead-session retired settlement must not leave externalReplyDelivered=0"
            );
            end_h
        };
        end_h.join().unwrap();
        // ONE-tx session end synchronously cleared `r_live_race` too & lowered uv < 10!
        assert!(
            core.state
                .store
                .lock()
                .undelivered_external_replies()?
                .is_empty()
        );
        let uv: i64 = core
            .state
            .store
            .lock()
            .conn
            .query_row("PRAGMA user_version", [], |r| r.get(0))?;
        assert!(uv < 10, "ONE-tx session end must lower uv < 10 (got {uv})");
        let dl = tokio::time::Instant::now() + WAIT;
        while !TeamSharingDb::open(&core.state.root, &core.state.host)?
            .due_replies(i64::MAX)?
            .is_empty()
        {
            assert!(tokio::time::Instant::now() < dl, "outbox not purged");
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        // Re-signing in as Alice & reconciling MUST NOT resurrect either reply!
        dir.set_owner(&core, Some("sub-alice"));
        let _s_alice_2 = sync_hosted_session(&core).context("s_alice_2")?;
        super::iroh_transport::invalidate_reconcile(&core.state.root);
        let cli_ep = Endpoint::bind(loopback_options(SecretKey::generate())).await?;
        let tr = loopback_transport(&core, &cli_ep);
        assert_eq!(
            super::iroh_transport::flush_reply_outbox_with(&core, &tr).await?,
            0
        );
        assert!(
            TeamSharingDb::open(&core.state.root, &core.state.host)?
                .due_replies(i64::MAX)?
                .is_empty()
        );
        tr.clear();
        cli_ep.shut(Close::restarting()).await;
        cleanup_core(&dir, &core);
    }

    // --- P1 #2: Restart inherit (signed-out preserves Alice's owner; Bob cancels!) ---
    {
        let (_tmp, core, tid, _, share_id, s_alice) = setup_hosted_core(&dir, "sub-alice").await?;
        let caller = hosted_caller(SecretKey::generate().public().to_string());
        {
            let mut st = core.state.store.lock();
            let rid = st
                .enqueue_request_with(
                    &tid,
                    "interrupted before restart".into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, &share_id, "ext-p1-2-restart"),
                    None,
                    crate::queue::EnqueueFields {
                        hosted_owner: Some("sub-alice".into()),
                        ..Default::default()
                    },
                )?
                .0
                .id;
            assert!(super::hosted_may_proceed(&st, &rid, &s_alice)?);
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid, &rid],
            )?;
            let mut th = st.thread(&tid)?;
            th.status = Status::Running;
            th.request_id = Some(rid);
            st.save_thread(&th)?;
            st.event(&json!({
                "kind": "status",
                "threadId": tid,
                "status": "disconnected",
                "turn": false
            }))?;
        }

        // Case 2a: Daemon restarts while Alice is temporarily signed out (`current = None`, `ended_any = false`).
        super::simulate_restart_clear_hosted_root(&core.state.root);
        dir.set_owner(&core, None);
        assert!(sync_hosted_session(&core).is_none());
        let r2_signed_out = {
            let mut st = core.state.store.lock();
            let (m, _) = st.enqueue_resume(&tid, uuid::Uuid::new_v4().to_string())?;
            assert_eq!(
                st.request_hosted_state(&m.id)?
                    .and_then(|(o, _)| o)
                    .as_deref(),
                Some("sub-alice"),
                "signed-out restart inherit must atomically stamp $.hostedOwner='sub-alice' onto follow-up"
            );
            m.id
        };
        // Alice signs back in -> `r2_signed_out` resolves cleanly under Alice (no false reject!).
        dir.set_owner(&core, Some("sub-alice"));
        let s_alice_back = sync_hosted_session(&core).context("s_alice_back")?;
        {
            let st = core.state.store.lock();
            let meta = st
                .external_team_caller_for_request(&tid, &r2_signed_out)?
                .context("r2 meta")?;
            let resolved = super::resolve_hosted_session_for_turn(&core, &st, &meta)
                .ok()
                .flatten()
                .context("Alice must resolve her own signed-out-inherited follow-up")?;
            assert!(Arc::ptr_eq(&resolved, &s_alice_back));
        }

        // Case 2b: Daemon restarts and Bob signs in on an unbound host -> MUST cancel, NEVER launder!
        let tid_2b = make_thread(&core, "Restart Cross Account 2b")?;
        {
            let mut db = TeamSharingDb::open(&core.state.root, &core.state.host)?
                .with_hosted_owner(Some(Some("sub-alice".into())));
            db.upsert_share(UpsertShareInput {
                id: Some("alice-2b-share".into()),
                target_kind: ShareTargetKind::Thread,
                target_id: tid_2b.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                permission: SharePermission::Write,
                writes_paused: false,
                acl: Vec::new(),
            })?;
        }
        let r1_b = {
            let mut st = core.state.store.lock();
            let rid = st
                .enqueue_request_with(
                    &tid_2b,
                    "interrupted 2b".into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, "alice-2b-share", "ext-p1-2b-restart"),
                    None,
                    crate::queue::EnqueueFields {
                        hosted_owner: Some("sub-alice".into()),
                        ..Default::default()
                    },
                )?
                .0
                .id;
            assert!(super::hosted_may_proceed(&st, &rid, &s_alice_back)?);
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid_2b, &rid],
            )?;
            let mut th = st.thread(&tid_2b)?;
            th.status = Status::Running;
            th.request_id = Some(rid.clone());
            st.save_thread(&th)?;
            st.event(&json!({
                "kind": "status",
                "threadId": tid_2b,
                "status": "disconnected",
                "turn": false
            }))?;
            rid
        };
        super::simulate_restart_clear_hosted_root(&core.state.root);
        dir.set_owner(&core, Some("sub-bob"));
        let _s_bob = sync_hosted_session(&core).context("s_bob")?;
        {
            let mut st = core.state.store.lock();
            let before_cnt: i64 = st.conn.query_row(
                "SELECT count(*) FROM requests WHERE thread_id=?1",
                [&tid_2b],
                |r| r.get(0),
            )?;
            let err = st
                .enqueue_resume(&tid_2b, uuid::Uuid::new_v4().to_string())
                .expect_err(
                    "Bob MUST NOT inherit or launder Alice's interrupted request after restart",
                );
            assert!(err.to_string().contains("no longer authorized"), "{err:#}");
            let after_cnt: i64 = st.conn.query_row(
                "SELECT count(*) FROM requests WHERE thread_id=?1",
                [&tid_2b],
                |r| r.get(0),
            )?;
            assert_eq!(
                before_cnt, after_cnt,
                "refused cross-account inherit must never insert or launder a follow-up row (prev={r1_b})"
            );
        }
        cleanup_core(&dir, &core);
    }

    // --- Live cancel/retire/Message settlements commit cleanly with zero in-memory request map ---
    {
        let (_tmp, core, tid, _, share_id, s_alice) = setup_hosted_core(&dir, "sub-alice").await?;
        let caller = hosted_caller(SecretKey::generate().public().to_string());
        let mk = |ext: &str| -> Result<String> {
            let mut st = core.state.store.lock();
            let rid = st
                .enqueue_request_with(
                    &tid,
                    ext.into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, &share_id, ext),
                    None,
                    crate::queue::EnqueueFields {
                        hosted_owner: Some("sub-alice".into()),
                        ..Default::default()
                    },
                )?
                .0
                .id;
            assert!(super::hosted_may_proceed(&st, &rid, &s_alice)?);
            Ok(rid)
        };
        let r_del = mk("ext-bound-del")?;
        core.state.store.lock().delete_queued(&tid, &r_del)?;
        assert!(!super::hosted_may_proceed(
            &core.state.store.lock(),
            &r_del,
            &s_alice
        )?);

        let r_flag = mk("ext-bound-flag")?;
        assert!(
            core.state
                .store
                .lock()
                .cancel_external_team_requests_for_thread(&tid)?
                >= 1
        );
        assert!(!super::hosted_may_proceed(
            &core.state.store.lock(),
            &r_flag,
            &s_alice
        )?);

        let r_ret = mk("ext-bound-ret")?;
        core.state.store.lock().settle_retired_requests(&tid)?;
        assert!(
            TeamSharingDb::open(&core.state.root, &core.state.host)?
                .due_replies(i64::MAX)?
                .iter()
                .any(|e| e.request_id == r_ret)
        );
        cleanup_core(&dir, &core);
    }

    Ok(())
}

/// Regression for `agent.rs:1420` store-lock deadlock: when a hosted session ends between
/// `Agent::wake_peer` admission (`AFTER_PEER_ADMISSION`) and `Agent::session` creation,
/// handling `ExternalTurnRefused` MUST drop `core.state.store.lock()` before calling
/// `warps::emit_thread` (which re-locks `core.state.store.lock()`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_wake_refused_external_turn_does_not_deadlock_store_lock() -> Result<()> {
    let dir = MockHostedDir::new("hosted-wake-peer-deadlock-guard");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));
    let (_tmp, core, tid, _, share_id, s_alice) = setup_hosted_core(&dir, "sub-alice").await?;
    let caller = hosted_caller(SecretKey::generate().public().to_string());
    let child_tid = make_thread(&core, "Child Peer Sender")?;
    let rid = {
        let mut st = core.state.store.lock();
        let rid = st
            .enqueue_request_with(
                &tid,
                "active external turn awaiting peer".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, &share_id, "ext-wake-deadlock"),
                None,
                crate::queue::EnqueueFields {
                    hosted_owner: Some("sub-alice".into()),
                    ..Default::default()
                },
            )?
            .0
            .id;
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![&tid, &rid],
        )?;
        let mut th = st.thread(&tid)?;
        th.status = Status::Delegating;
        th.request_id = Some(rid.clone());
        st.save_thread(&th)?;
        st.insert_peer_event(
            &tid,
            &child_tid,
            &crate::delegation::PeerEvent {
                id: "ev-wake-deadlock".into(),
                from: child_tid.clone(),
                request_id: Some(rid.clone()),
                kind: crate::delegation::PeerKind::Message,
                text: "peer wake event".into(),
                at: "2026-12-26T00:00:00Z".into(),
                part: None,
                parts: None,
                delegate: false,
                review: false,
                pr_status: None,
            },
        )?;
        rid
    };
    let (tx, rx) = tokio::sync::oneshot::channel();
    let (c_wake, c_hook, d_hook, tid_wake) = (core.clone(), core.clone(), dir.clone(), tid.clone());
    std::thread::spawn(move || {
        crate::agent::AFTER_PEER_ADMISSION.with(|slot| {
            *slot.borrow_mut() = Some(Box::new(move || {
                // End Alice's hosted session AFTER `admit_turn` succeeds and BEFORE `Agent::session` runs!
                end_via_signout(&d_hook, &c_hook);
            }));
        });
        let _ = tx.send(c_wake.state.agent.wake_peer(&c_wake, &tid_wake));
    });
    timeout(Duration::from_secs(3), rx).await.context(
        "Agent::wake_peer deadlocked store.lock() on ExternalTurnRefused -> emit_thread!",
    )???;
    assert!(!s_alice.is_live());
    assert_eq!(
        core.state
            .store
            .lock()
            .external_team_caller_for_request(&tid, &rid)?
            .and_then(|m| m.outcome)
            .as_deref(),
        Some("canceled")
    );
    cleanup_core(&dir, &core);
    Ok(())
}

/// Regressions for:
/// 1. `sleep.rs:416` (`enqueue_reminder_with` -> `wake_requests_due` -> `check_due` -> `queue::advance`)
///    inherits `$.hostedOwner` for live same-account recovery and cancels on cross-account switch;
/// 2. `hosted_session.rs:323` signed-out restart inherit MUST NOT resurrect a `canceled` hosted request;
/// 3. `hosted_root_may_proceed` fails closed when a hosted core boots signed out (`Ok((true, None))`);
/// 4. `hosted_may_proceed` fails closed on a missing/purged `requests` row even when `s.owner() == None`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_recovery_signed_out_canceled_inherit_and_missing_row_regressions() -> Result<()>
{
    let dir = MockHostedDir::new("hosted-scheduler-canceled-missing-regressions");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));

    // 1. Real scheduler recovery path (`wake_requests_due` -> `check_due` -> `queue::advance`)
    {
        let (_tmp, core, tid, _, share_id, s_alice) = setup_hosted_core(&dir, "sub-alice").await?;
        let caller = hosted_caller(SecretKey::generate().public().to_string());
        let r1 = {
            let mut st = core.state.store.lock();
            st.set_persistent(&tid, Some(crate::model::Persistence::new(3600)))?;
            let rid = st
                .enqueue_request_with(
                    &tid,
                    "persistent hosted turn".into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, &share_id, "ext-sched-rec"),
                    None,
                    crate::queue::EnqueueFields {
                        hosted_owner: Some("sub-alice".into()),
                        ..Default::default()
                    },
                )?
                .0
                .id;
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid, &rid],
            )?;
            let mut th = st.thread(&tid)?;
            th.status = Status::Running;
            th.request_id = Some(rid.clone());
            st.save_thread(&th)?;
            st.event(&json!({
                "kind": "status",
                "threadId": tid,
                "status": "disconnected",
                "turn": false
            }))?;
            // Ensure sleep deadline is due in the past so `wake_requests_due` fires immediately!
            let mut th = st.thread(&tid)?;
            th.sleep = Some(crate::model::ThreadSleep {
                until: "2020-01-01T00:00:00Z".into(),
                reminder: String::new(),
                pending: false,
                tick: true,
                failures: 0,
                interval_secs: Some(3600),
            });
            st.save_thread(&th)?;
            rid
        };
        let woke = core
            .state
            .store
            .lock()
            .wake_requests_due("2026-12-26T00:00:00Z")?;
        let (_, rec_msg) = woke.iter().find(|(t, _)| t.id == tid).context(
            "wake_requests_due must create recovery request for disconnected hosted thread",
        )?;
        assert_ne!(rec_msg.id, r1);
        assert_eq!(
            core.state.store.lock().request_hosted_state(&rec_msg.id)?,
            Some((Some("sub-alice".into()), false)),
            "enqueue_reminder_with must inherit $.hostedOwner='sub-alice' for same-account scheduler recovery"
        );
        assert!(super::hosted_may_proceed(
            &core.state.store.lock(),
            &rec_msg.id,
            &s_alice
        )?);
        // Exercise `sleep::check_due` -> `queue::advance` too without panicking or canceling valid owner!
        crate::sleep::check_due(&core);

        // Cross-account switch after restart: `wake_requests_due` must CANCEL the recovery request!
        let tid_bob = make_thread(&core, "Scheduler Cross Account")?;
        {
            let mut db = TeamSharingDb::open(&core.state.root, &core.state.host)?
                .with_hosted_owner(Some(Some("sub-alice".into())));
            db.upsert_share(UpsertShareInput {
                id: Some("alice-sched-bob".into()),
                target_kind: ShareTargetKind::Thread,
                target_id: tid_bob.clone(),
                host_ids: vec![core.state.host.clone()],
                audience_kind: AudienceKind::Org,
                permission: SharePermission::Write,
                writes_paused: false,
                acl: Vec::new(),
            })?;
            let mut st = core.state.store.lock();
            st.set_persistent(&tid_bob, Some(crate::model::Persistence::new(3600)))?;
            let rid = st
                .enqueue_request_with(
                    &tid_bob,
                    "alice persistent turn".into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, "alice-sched-bob", "ext-sched-bob"),
                    None,
                    crate::queue::EnqueueFields {
                        hosted_owner: Some("sub-alice".into()),
                        ..Default::default()
                    },
                )?
                .0
                .id;
            st.conn.execute(
                "DELETE FROM queued_messages WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid_bob, &rid],
            )?;
            st.conn.execute(
                "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
                rusqlite::params![&tid_bob, &rid],
            )?;
            let mut th = st.thread(&tid_bob)?;
            th.status = Status::Running;
            th.request_id = Some(rid.clone());
            st.save_thread(&th)?;
            st.event(&json!({
                "kind": "status",
                "threadId": tid_bob,
                "status": "disconnected",
                "turn": false
            }))?;
            let mut th = st.thread(&tid_bob)?;
            th.sleep = Some(crate::model::ThreadSleep {
                until: "2020-01-01T00:00:00Z".into(),
                reminder: String::new(),
                pending: false,
                tick: true,
                failures: 0,
                interval_secs: Some(3600),
            });
            st.save_thread(&th)?;
        }
        super::simulate_restart_clear_hosted_root(&core.state.root);
        dir.set_owner(&core, Some("sub-bob"));
        let _s_bob = sync_hosted_session(&core).context("s_bob")?;
        let woke_bob = core
            .state
            .store
            .lock()
            .wake_requests_due("2026-12-26T00:00:00Z")?;
        assert!(
            woke_bob.iter().all(|(t, _)| t.id != tid_bob),
            "Bob's scheduler recovery of Alice's disconnected hosted turn MUST be refused without enqueuing"
        );
        assert!(
            core.state.store.lock().queued(Some(&tid_bob))?.is_empty(),
            "refused scheduler recovery must not insert any queued message"
        );
        cleanup_core(&dir, &core);
    }

    // 2. Canceled `prev` during signed-out restart inherit (`Ok((has_root, None))`) MUST NOT resurrect!
    // 3. `hosted_root_may_proceed` MUST fail closed on `Ok((true, None))` (booted signed out)!
    {
        let (_tmp, core, tid, _, share_id, _s_alice) = setup_hosted_core(&dir, "sub-alice").await?;
        let caller = hosted_caller(SecretKey::generate().public().to_string());
        let r_canceled = {
            let mut st = core.state.store.lock();
            let rid = st
                .enqueue_request_with(
                    &tid,
                    "canceled while running".into(),
                    Vec::new(),
                    Vec::new(),
                    Caller::external_team(&caller, &share_id, "ext-canceled-running"),
                    None,
                    crate::queue::EnqueueFields {
                        hosted_owner: Some("sub-alice".into()),
                        ..Default::default()
                    },
                )?
                .0
                .id;
            assert!(st.cancel_external_team_request_by_id(&tid, &rid)?);
            rid
        };
        // Simulate daemon restart while signed out (`RootHosted { current: None, ended_any: false }`):
        super::simulate_restart_clear_hosted_root(&core.state.root);
        dir.set_owner(&core, None);
        assert!(sync_hosted_session(&core).is_none());
        // (3) Unified `hosted_root_may_proceed` MUST fail closed while signed out (`has_root == true`)!
        assert!(
            !super::hosted_root_may_proceed(&core.state.root, |_| true),
            "hosted_root_may_proceed must fail closed when a hosted core boots with no active session"
        );
        // (2) `enqueue_hosted_followup` MUST refuse follow-up of a canceled `prev` without inserting!
        let mut st = core.state.store.lock();
        let c_fol = Caller::external_team(&caller, &share_id, "ext-canceled-followup");
        let created = super::enqueue_hosted_followup(
            &mut st,
            &tid,
            Some(&r_canceled),
            "scheduled follow-up".into(),
            Vec::new(),
            Vec::new(),
            c_fol,
            None,
            Default::default(),
        )?;
        assert!(
            created.is_none(),
            "signed-out restart inherit must never resurrect a canceled hosted request"
        );
        drop(st);
        cleanup_core(&dir, &core);
    }

    // 4. `hosted_may_proceed` fails closed on missing/purged `requests` row EVEN when `s.owner() == None`!
    {
        let (_tmp, core) = crate::session_tests::core()?;
        let anon_dir = MockHostedDir::new("hosted-missing-row-anon");
        let _ = crate::modules::register(Arc::new(MockDirMod(anon_dir.clone())));
        core.state
            .config
            .lock()
            .team_sharing
            .hosted_directory_enabled = true;
        // Anonymous session with `owner == None` (no owner_subject match for this root):
        let s_anon = sync_hosted_session(&core).context("anon hosted session")?;
        assert!(s_anon.owner().is_none());
        assert!(
            !super::hosted_may_proceed(
                &core.state.store.lock(),
                "nonexistent-purged-req-id",
                &s_anon
            )?,
            "missing/purged requests row must ALWAYS fail closed even when session.owner() == None"
        );
        cleanup_core(&anon_dir, &core);
    }

    Ok(())
}

/// Structural guard: ensures EVERY non-test production site in `river-pilot-core` that creates
/// or carries a `Caller::ExternalTeam` request is in the verified admission/inheritance list
/// (`team_sharing/mod.rs`, `action.rs`, `queue.rs`, `sleep.rs`, plus `delegation.rs` helper).
#[test]
fn structural_all_external_team_request_creators_enforce_provenance() -> Result<()> {
    fn visit(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) -> Result<()> {
        for ent in fs_err::read_dir(dir)? {
            let p = ent?.path();
            if p.is_dir() {
                visit(&p, out)?;
            } else if p.extension().is_some_and(|e| e == "rs") {
                let name = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                if !name.ends_with("_tests.rs") && name != "tests.rs" && !name.ends_with("_e2e.rs")
                {
                    out.push(p);
                }
            }
        }
        Ok(())
    }
    let src_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    visit(&src_root, &mut files)?;
    let mut hits: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    for path in files {
        let rel = path
            .strip_prefix(&src_root)?
            .to_string_lossy()
            .replace('\\', "/");
        let text = fs_err::read_to_string(&path)?;
        let lines: Vec<&str> = text.lines().collect();
        let mut i = 0;
        let mut non_test = String::new();
        while i < lines.len() {
            if lines[i].trim().starts_with("#[cfg(test)]") {
                i += 1;
                while i < lines.len()
                    && (lines[i].trim().starts_with("#[")
                        || lines[i].trim().starts_with("//")
                        || lines[i].trim().is_empty())
                {
                    i += 1;
                }
                let (mut depth, mut seen) = (0i32, false);
                while i < lines.len() {
                    let code = lines[i].split("//").next().unwrap_or("");
                    for ch in code.chars() {
                        if ch == '{' {
                            depth += 1;
                            seen = true;
                        } else if ch == '}' {
                            depth -= 1;
                        }
                    }
                    let done = (seen && depth <= 0) || (!seen && code.trim_end().ends_with(';'));
                    i += 1;
                    if done {
                        break;
                    }
                }
            } else {
                non_test.push_str(lines[i]);
                non_test.push('\n');
                i += 1;
            }
        }
        if non_test.contains("Caller::external_team(")
            || non_test.contains("carried_external_team_caller(")
        {
            hits.insert(rel.clone());
            // Every production creator file (outside delegation.rs's own definition) MUST route
            // through `hosted_may_proceed` (admission), `enqueue_hosted_followup`, or `enqueue_resume_checked`!
            if rel != "delegation.rs" {
                assert!(
                    non_test.contains("hosted_may_proceed(")
                        || non_test.contains("enqueue_hosted_followup(")
                        || non_test.contains("enqueue_resume_checked("),
                    "unrouted Caller::ExternalTeam creator in {rel}: must call hosted_may_proceed, enqueue_hosted_followup, or enqueue_resume_checked!"
                );
            }
        }
    }
    let expected: std::collections::BTreeSet<String> = [
        "action.rs",
        "delegation.rs",
        "queue.rs",
        "sleep.rs",
        "team_sharing/mod.rs",
    ]
    .into_iter()
    .map(str::to_owned)
    .collect();
    assert_eq!(
        hits, expected,
        "unexpected Caller::ExternalTeam production creator file added — audit provenance wiring!"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hosted_followup_commits_owner_atomically_with_zero_ownerless_rows() -> Result<()> {
    let dir = MockHostedDir::new("hosted-atomic-followup-test");
    let _ = crate::modules::register(Arc::new(MockDirMod(dir.clone())));
    let (_tmp, core, tid_restart, _, share_id, _s_alice) =
        setup_hosted_core(&dir, "sub-alice").await?;
    let caller = hosted_caller(SecretKey::generate().public().to_string());

    let seed_disconnected = |tid: &str, ext_id: &str, persistent: bool| -> Result<String> {
        let mut st = core.state.store.lock();
        let rid = st
            .enqueue_request_with(
                tid,
                "active hosted turn".into(),
                Vec::new(),
                Vec::new(),
                Caller::external_team(&caller, &share_id, ext_id),
                None,
                crate::queue::EnqueueFields {
                    hosted_owner: Some("sub-alice".into()),
                    ..Default::default()
                },
            )?
            .0
            .id;
        st.conn.execute(
            "UPDATE requests SET body=json_set(body,'$.state','active') WHERE thread_id=?1 AND id=?2",
            rusqlite::params![tid, &rid],
        )?;
        st.conn
            .execute("DELETE FROM queued_messages WHERE id=?1", [&rid])?;
        let mut th = st.thread(tid)?;
        th.status = Status::Running;
        th.request_id = Some(rid.clone());
        if persistent {
            th.persistent = Some(serde_json::from_value(json!({"tickSecs": 3600}))?);
        }
        st.save_thread(&th)?;
        st.event(&json!({
            "kind": "status",
            "threadId": tid,
            "status": "disconnected",
            "turn": false
        }))?;
        let mut th = st.thread(tid)?;
        th.sleep = None;
        st.save_thread(&th)?;
        Ok(rid)
    };

    let _r_restart = seed_disconnected(&tid_restart, "ext-atomic-restart", true)?;
    let tid_rem = make_thread(&core, "Atomic Reminder")?;
    let _r_rem = seed_disconnected(&tid_rem, "ext-atomic-rem", false)?;
    let tid_resume = make_thread(&core, "Atomic Resume")?;
    let _r_resume = seed_disconnected(&tid_resume, "ext-atomic-resume", false)?;
    let tid_bob = make_thread(&core, "Atomic Bob Cross Account")?;
    let r_bob = seed_disconnected(&tid_bob, "ext-atomic-bob", true)?;

    // Strict atomic provenance invariant: NO hosted request row may EVER be inserted into
    // `requests` without `$.hostedOwner` already populated inside the INSERT itself!
    core.state.store.lock().conn.execute_batch(
        "CREATE TRIGGER forbid_ownerless_hosted_insert BEFORE INSERT ON requests \
         WHEN (json_extract(NEW.body,'$.caller.email') IS NOT NULL \
               OR json_extract(NEW.body,'$.caller.verifiedOrg')=1) \
              AND json_extract(NEW.body,'$.hostedOwner') IS NULL \
         BEGIN SELECT RAISE(ABORT, 'ownerless hosted request inserted!'); END;",
    )?;

    // 1. Restart notice path (`queue.rs:614` — Pit Crew's exact P2 finding):
    let ran = crate::queue::submit_restart_notice(
        &core,
        &tid_restart,
        &core.state.host,
        "2026-12-26T00:00:00Z",
        |_| true,
        |_, _| Ok("Restarted".into()),
        core.state.agent.epochs(&tid_restart),
    )?;
    assert!(
        ran,
        "same-account hosted restart notice must succeed atomically"
    );
    {
        let st = core.state.store.lock();
        let owner_count: i64 = st.conn.query_row(
            "SELECT count(*) FROM requests WHERE thread_id=?1 AND json_extract(body,'$.hostedOwner')='sub-alice'",
            [&tid_restart],
            |r| r.get(0),
        )?;
        assert_eq!(
            owner_count, 2,
            "restart notice must be born carrying Alice's $.hostedOwner alongside original request"
        );
    }

    // 2. Reminder / scheduler recovery path (`sleep.rs:427`):
    let rem = core.state.store.lock().enqueue_reminder(
        &tid_rem,
        crate::message::Notice::Reminder {
            text: "follow up".into(),
        },
    )?;
    assert_eq!(
        core.state.store.lock().request_hosted_state(&rem.id)?,
        Some((Some("sub-alice".into()), false)),
        "hosted reminder must be born carrying Alice's $.hostedOwner"
    );

    // 3. Resume path (`queue.rs:288` & `action.rs:3293`):
    let (res_msg, _) = core
        .state
        .store
        .lock()
        .enqueue_resume(&tid_resume, uuid::Uuid::new_v4().to_string())?;
    assert_eq!(
        core.state.store.lock().request_hosted_state(&res_msg.id)?,
        Some((Some("sub-alice".into()), false)),
        "hosted resume must be born carrying Alice's $.hostedOwner"
    );

    // 4. Mid-transaction crash/abort rolls back completely with ZERO new follow-up row committed:
    {
        let mut st = core.state.store.lock();
        st.conn.execute_batch(
            "CREATE TRIGGER abort_after_followup_insert AFTER INSERT ON requests \
             BEGIN SELECT RAISE(ABORT, 'simulated mid-tx failure'); END;",
        )?;
        let before_count: i64 = st.conn.query_row(
            "SELECT count(*) FROM requests WHERE thread_id=?1",
            [&tid_rem],
            |r| r.get(0),
        )?;
        let err = st
            .enqueue_reminder(
                &tid_rem,
                crate::message::Notice::Reminder {
                    text: "aborted".into(),
                },
            )
            .expect_err("simulated mid-tx failure must fail");
        assert!(
            err.to_string().contains("simulated mid-tx failure"),
            "{err:#}"
        );
        let after_count: i64 = st.conn.query_row(
            "SELECT count(*) FROM requests WHERE thread_id=?1",
            [&tid_rem],
            |r| r.get(0),
        )?;
        assert_eq!(
            before_count, after_count,
            "rolled-back follow-up must leave zero rows"
        );
        st.conn
            .execute_batch("DROP TRIGGER abort_after_followup_insert;")?;
    }

    // 5. Cross-account refusal after restart commits ZERO follow-up rows (no ownerless/ghost row):
    super::simulate_restart_clear_hosted_root(&core.state.root);
    dir.set_owner(&core, Some("sub-bob"));
    let _s_bob = sync_hosted_session(&core).context("s_bob")?;
    let before_bob: i64 = core.state.store.lock().conn.query_row(
        "SELECT count(*) FROM requests WHERE thread_id=?1",
        [&tid_bob],
        |r| r.get(0),
    )?;
    let res_err = core
        .state
        .store
        .lock()
        .enqueue_resume(&tid_bob, uuid::Uuid::new_v4().to_string())
        .expect_err("Bob must be refused from resuming Alice's hosted request");
    assert!(
        res_err.to_string().contains("no longer authorized"),
        "{res_err:#}"
    );
    let rem_err = core
        .state
        .store
        .lock()
        .enqueue_reminder(
            &tid_bob,
            crate::message::Notice::Reminder {
                text: "bob reminder".into(),
            },
        )
        .expect_err("Bob must be refused from creating a hosted reminder on Alice's request");
    assert!(
        rem_err.to_string().contains("no longer authorized"),
        "{rem_err:#}"
    );
    let _ = crate::queue::submit_restart_notice(
        &core,
        &tid_bob,
        &core.state.host,
        "2026-12-26T00:00:01Z",
        |_| true,
        |_, _| Ok("Bob Restart".into()),
        core.state.agent.epochs(&tid_bob),
    )?;
    let after_bob: i64 = core.state.store.lock().conn.query_row(
        "SELECT count(*) FROM requests WHERE thread_id=?1",
        [&tid_bob],
        |r| r.get(0),
    )?;
    assert_eq!(
        before_bob, after_bob,
        "refused cross-account follow-ups must commit ZERO new rows (original {r_bob} untouched)"
    );
    cleanup_core(&dir, &core);
    Ok(())
}

#[test]
fn delete_request_route_rolls_back_owner_metadata_atomically_on_delete_failure() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut db = TeamSharingDb::open(tmp.path(), "host-caller")?;
    let req_id = "req-atomic-route-del";
    db.upsert_hosted_request_route_durable(
        &super::RemoteRequestRoute {
            request_id: req_id.into(),
            peer_id: "peer-alice".into(),
            caller_thread_id: "caller-tid".into(),
            share_id: "share-1".into(),
            deadline_ms: 9_999_999_999_999,
            state: "pending_hosted".into(),
        },
        Some("sub-alice"),
    )?;
    assert_eq!(
        db.hosted_request_route_owner(req_id)?.as_deref(),
        Some("sub-alice")
    );

    // Abort the DELETE on `remote_request_routes` to simulate failure/interruption between
    // deleting the owner metadata and deleting the route row.
    db.exec_batch_for_test(
        "CREATE TRIGGER abort_route_delete BEFORE DELETE ON remote_request_routes \
         BEGIN SELECT RAISE(ABORT, 'simulated route delete failure'); END;",
    )?;
    let err = db
        .delete_request_route(req_id)
        .expect_err("simulated trigger failure must fail delete_request_route");
    assert!(
        err.to_string().contains("simulated route delete failure"),
        "{err:#}"
    );
    assert!(
        db.get_request_route(req_id)?.is_some(),
        "failed delete must keep pending_hosted route row"
    );
    assert_eq!(
        db.hosted_request_route_owner(req_id)?.as_deref(),
        Some("sub-alice"),
        "failed delete must NOT leave an unexpired pending_hosted route without its owner!"
    );

    // Once the trigger is removed, delete_request_route deletes BOTH atomically.
    db.exec_batch_for_test("DROP TRIGGER abort_route_delete;")?;
    assert!(db.delete_request_route(req_id)?);
    assert!(db.get_request_route(req_id)?.is_none());
    assert!(db.hosted_request_route_owner(req_id)?.is_none());
    Ok(())
}
