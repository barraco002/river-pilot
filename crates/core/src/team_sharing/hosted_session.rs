//! Single owner (`Arc<HostedSession>`) for hosted team-sharing connections and
//! inbound lines per signed-in account epoch. Persisted `requests.body`
//! (`$.hostedOwner`, `$.outcome`, `$.externalReplyDelivered`) is the sole
//! provenance and cancellation state; session swaps commit SQLite synchronously
//! before installing any replacement session.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock, Weak};
use std::{fmt, future::Future};

use anyhow::{Result, bail, ensure};
use parking_lot::Mutex;
use river_pilot_net::{Close, CloseCode, Welcomed};

use crate::{app::Core, delegation::ExternalTeamRequestMeta, store::Store};

pub(crate) type HostedAtt = (String, Arc<HostedSession>);

tokio::task_local! {
    /// Active hosted session scoped across `HostedSession::run(...)` so synchronous
    /// commit helpers invoked inside `TeamDirectory::sync_now` verify liveness under lock.
    pub(crate) static CURRENT_HOSTED_SESSION: Arc<HostedSession>;
}

/// Single owner of all hosted team-sharing state for one signed-in account epoch.
pub struct HostedSession {
    pub(crate) root: PathBuf,
    owner: Option<String>,
    live: AtomicBool,
    cancel: tokio::sync::Notify,
    inbound: Mutex<Vec<Weak<Welcomed>>>,
    unreachable: Mutex<HashMap<String, (i64, bool)>>,
}
impl PartialEq for HostedSession {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::eq(self, other)
    }
}
impl Eq for HostedSession {}
impl fmt::Debug for HostedSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HostedSession({:p}, live={})", self, self.is_live())
    }
}
impl HostedSession {
    fn new(root: PathBuf, owner: Option<String>) -> Self {
        Self {
            root,
            owner,
            live: AtomicBool::new(true),
            cancel: tokio::sync::Notify::new(),
            inbound: Mutex::default(),
            unreachable: Mutex::default(),
        }
    }
    pub(crate) fn set_unreachable(&self, id: &str, unreachable: Option<(i64, i64)>) -> bool {
        let mut g = self.unreachable.lock();
        match unreachable {
            None => g.remove(id).is_some_and(|(_, shown)| shown),
            Some((now, after)) if self.is_live() => {
                let e = g.entry(id.to_owned()).or_insert((now, false));
                let flip = !e.1 && now.saturating_sub(e.0) >= after;
                e.1 |= flip;
                flip
            }
            Some(_) => false,
        }
    }
    pub fn is_live(&self) -> bool {
        self.live.load(Ordering::Acquire)
    }
    pub(crate) fn owner(&self) -> Option<&str> {
        self.owner.as_deref()
    }
    pub(crate) fn ensure_live(&self) -> Result<()> {
        ensure!(self.is_live(), "Hosted session ended");
        Ok(())
    }
    pub async fn cancelled(&self) {
        let notified = self.cancel.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if self.is_live() {
            notified.await;
        }
    }
    pub async fn run<T>(self: &Arc<Self>, fut: impl Future<Output = Result<T>>) -> Result<T> {
        self.ensure_live()?;
        let out = CURRENT_HOSTED_SESSION
            .scope(Arc::clone(self), async {
                tokio::select! {
                    biased;
                    () = self.cancelled() => bail!("Hosted session ended"),
                    res = fut => res,
                }
            })
            .await?;
        self.ensure_live()?;
        Ok(out)
    }
    pub(crate) fn track_inbound(&self, w: &Arc<Welcomed>) -> bool {
        let mut g = self.inbound.lock();
        if !self.is_live() {
            return false;
        }
        g.retain(|wk| wk.strong_count() > 0);
        g.push(Arc::downgrade(w));
        true
    }
    fn finish_end(&self) {
        self.cancel.notify_waiters();
        self.unreachable.lock().clear();
        let close = Close::new(CloseCode::TEAM_REVOKED, "Hosted session ended");
        let lines: Vec<_> = self
            .inbound
            .lock()
            .drain(..)
            .filter_map(|w| w.upgrade())
            .collect();
        lines.iter().for_each(|w| w.close(&close));
        super::iroh_transport::evict_hosted_session_for_root(&self.root, self);
    }
    #[cfg(test)]
    pub(crate) fn new_for_test(root: PathBuf) -> Arc<Self> {
        Arc::new(Self::new(root, Some("test-owner".into())))
    }
    #[cfg(test)]
    pub(crate) fn end_for_test(&self) {
        self.live.store(false, Ordering::Release);
        if let Some(e) = HOSTED_SESSION_LOCK.lock().get_mut(&self.root) {
            e.ended_any = true;
        }
        self.finish_end();
    }
}

#[derive(Default)]
struct RootHosted {
    current: Option<Arc<HostedSession>>,
    pending_cancel: Vec<Arc<HostedSession>>,
    canceling: usize,
    ended_any: bool,
}
impl RootHosted {
    fn idle(&self) -> bool {
        self.pending_cancel.is_empty() && self.canceling == 0
    }
    fn matches_want(&self, want: &Option<Option<String>>) -> bool {
        self.idle()
            && match (&self.current, want) {
                (Some(s), Some(w)) => s.is_live() && &s.owner == w,
                (None, None) => true,
                _ => false,
            }
    }
    fn live_current(&self) -> std::result::Result<Option<Arc<HostedSession>>, ()> {
        if !self.idle() {
            return Err(());
        }
        if let Some(s) = self.current.as_ref().filter(|s| s.is_live()) {
            return Ok(Some(Arc::clone(s)));
        }
        if self.ended_any { Err(()) } else { Ok(None) }
    }
    fn replace_current(&mut self, next: Option<Arc<HostedSession>>) -> Option<Arc<HostedSession>> {
        std::mem::replace(&mut self.current, next).inspect(|p| {
            p.live.store(false, Ordering::Release);
            self.ended_any = true;
        })
    }
}

static HOSTED_SESSION_LOCK: LazyLock<Mutex<HashMap<PathBuf, RootHosted>>> =
    LazyLock::new(Default::default);

fn desired_hosted_state(core: &Core) -> (bool, Option<Option<String>>) {
    let dir_on = core
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled;
    let owner = super::hosted_owner_check(core);
    let hosted_active = dir_on || owner.is_some();
    if crate::config::is_closed(core) || !super::sharing_enabled(core) || !dir_on {
        return (hosted_active, None);
    }
    let want = match owner {
        Some(Some(sub)) => Some(Some(sub)),
        Some(None) => None,
        None => (!super::directories().is_empty()).then_some(None),
    };
    (hosted_active, want)
}

/// Synchronizes this root's `HostedSession`. On transitions, commits the old session's
/// SQLite cancellations and settled-undelivered reply clears under
/// `(lock_share_mutations(), store.lock())` BEFORE installing any replacement session.
pub fn sync_hosted_session(core: &Core) -> Option<Arc<HostedSession>> {
    let ended_now = {
        let mut map = HOSTED_SESSION_LOCK.lock();
        let (hosted_active, want) = desired_hosted_state(core);
        if !hosted_active && !map.contains_key(&core.state.root) {
            return None;
        }
        let e = map.entry(core.state.root.clone()).or_default();
        if e.matches_want(&want) {
            return e.current.clone();
        }
        e.replace_current(None)
            .inspect(|p| e.pending_cancel.push(Arc::clone(p)))
    };
    if let Some(ended) = ended_now {
        ended.finish_end();
    }
    let (next, revoked) = {
        let (_g, mut st) = (super::rpcs::lock_share_mutations(), core.state.store.lock());
        let mut all_rev = super::RevokedExternalTurns::default();
        let next = loop {
            let mut map = HOSTED_SESSION_LOCK.lock();
            let (hosted_active, want) = desired_hosted_state(core);
            if !hosted_active && !map.contains_key(&core.state.root) {
                break None;
            }
            let e = map.entry(core.state.root.clone()).or_default();
            if let Some(ended) = e.pending_cancel.pop() {
                e.canceling += 1;
                drop(map);
                let res = super::rpcs::cancel_hosted_reqs_for_session(&mut st, &ended);
                let mut map = HOSTED_SESSION_LOCK.lock();
                if let Some(e) = map.get_mut(&core.state.root) {
                    e.canceling = e.canceling.saturating_sub(1);
                    match res {
                        Ok(rev) => all_rev.extend(rev),
                        Err(err) => {
                            tracing::warn!(error = %format!("{err:#}"), "cancel hosted turns");
                            e.pending_cancel.push(ended);
                            break None;
                        }
                    }
                }
                continue;
            }
            if e.matches_want(&want) {
                break e.current.clone();
            }
            if let Some(prev) = e.replace_current(None) {
                e.pending_cancel.push(Arc::clone(&prev));
                drop(map);
                prev.finish_end();
                continue;
            }
            let next = want.map(|o| Arc::new(HostedSession::new(core.state.root.clone(), o)));
            e.current = next.clone();
            break next;
        };
        (next, all_rev)
    };
    if !revoked.is_empty() {
        let core = core.clone();
        core.runtime().spawn(async move {
            super::finish_revoked_external_turns(&core, &revoked).await;
        });
    }
    super::iroh_transport::emit_hosted_waits_changed(core);
    next
}

pub(crate) fn current_hosted_waits(core: &Core) -> Result<Vec<serde_json::Value>> {
    let (_, Some(want)) = desired_hosted_state(core) else {
        return Ok(Vec::new());
    };
    let Ok((_, session)) = live_session(&core.state.root) else {
        return Ok(Vec::new());
    };
    if session
        .as_ref()
        .is_some_and(|s| s.owner() != want.as_deref())
    {
        return Ok(Vec::new());
    }
    let Some(db) = super::TeamSharingDb::open_if_exists_read_only(&core.state.root)? else {
        return Ok(Vec::new());
    };
    let now = chrono::Utc::now().timestamp_millis();
    let unreach = session.as_ref().map(|s| s.unreachable.lock().clone());
    let mut out = Vec::new();
    for rt in db.pending_hosted_routes(now, false)? {
        if db
            .hosted_request_route_owner(&rt.request_id)?
            .as_deref()
            .is_some_and(|o| want.as_deref() != Some(o))
        {
            continue;
        }
        let mut item = serde_json::json!({"id": rt.request_id, "callerId": rt.caller_thread_id});
        if let Some(dt) = unreach
            .as_ref()
            .and_then(|m| m.get(&rt.request_id))
            .filter(|(_, shown)| *shown)
            .and_then(|(ms, _)| chrono::DateTime::<chrono::Utc>::from_timestamp_millis(*ms))
        {
            item["unreachableSince"] = dt.to_rfc3339().into();
        }
        out.push(item);
    }
    Ok(out)
}
pub(crate) fn end_hosted_session_for_root(root: &Path) {
    let prev = {
        let mut map = HOSTED_SESSION_LOCK.lock();
        let Some(e) = map.get_mut(root) else { return };
        e.pending_cancel.clear();
        e.replace_current(None)
    };
    if let Some(ended) = prev {
        ended.finish_end();
    }
}
#[cfg(test)]
pub(crate) fn simulate_restart_clear_hosted_root(root: &Path) {
    HOSTED_SESSION_LOCK.lock().remove(root);
}
/// Single provenance check for every hosted exit (admit, inherit, startup resolve,
/// settle-and-enqueue, send): fails closed on dead session, missing/canceled row,
/// owner mismatch, or missing persisted owner.
pub(crate) fn hosted_may_proceed(st: &Store, id: &str, s: &HostedSession) -> Result<bool> {
    if !s.is_live() || id.is_empty() {
        return Ok(false);
    }
    Ok(st
        .request_hosted_state(id)?
        .is_some_and(|(owner, canceled)| !canceled && owner.as_deref() == s.owner()))
}
fn live_session(root: &Path) -> std::result::Result<(bool, Option<Arc<HostedSession>>), ()> {
    let map = HOSTED_SESSION_LOCK.lock();
    match map.get(root) {
        None => Ok((false, None)),
        Some(e) => Ok((true, e.live_current()?)),
    }
}
/// Single live-session gate shared by turn authorization and settlement exits:
/// fails closed when a hosted root has no active session (`has_root && current.is_none()`).
pub(crate) fn hosted_root_may_proceed(
    root: &Path,
    check: impl FnOnce(&HostedSession) -> bool,
) -> bool {
    match live_session(root) {
        Ok((_, Some(s))) => check(&s),
        Ok((has_root, None)) => !has_root,
        Err(()) => false,
    }
}
pub(crate) fn carried_hosted_prev_req(store: &Store, tid: &str) -> Result<Option<String>> {
    Ok(store
        .active_external_team_requests(tid)?
        .into_iter()
        .next()
        .map(|m| m.id)
        .or_else(|| store.thread(tid).ok().and_then(|t| t.request_id)))
}
fn resolve_inherited_hosted(store: &Store, prev: Option<&str>) -> Result<Option<Option<String>>> {
    let (prev_owner, prev_canceled) =
        match prev.map(|p| store.request_hosted_state(p)).transpose()? {
            Some(Some((o, c))) => (o, c),
            _ => (None, false),
        };
    let ok = match live_session(store.data_root()) {
        Ok((_, Some(s))) => prev.map_or_else(
            || Ok(s.is_live() && s.owner().is_none()),
            |p| hosted_may_proceed(store, p, &s),
        )?,
        Ok((has_root, None)) => !has_root || (!prev_canceled && prev_owner.is_some()),
        Err(()) => false,
    };
    Ok(ok.then_some(prev_owner))
}
/// Checks whether an already-persisted hosted follow-up row is still authorized to reuse.
pub(crate) fn existing_hosted_followup_ok(store: &Store, tid: &str, id: &str) -> Result<bool> {
    if !store
        .external_team_caller_for_request(tid, id)?
        .is_some_and(|m| m.caller.email.is_some() || m.caller.verified_org)
    {
        return Ok(true);
    }
    Ok(resolve_inherited_hosted(store, Some(id))?.is_some())
}
/// Exit 2 (inherit): atomically resolves `prev`'s persisted `$.hostedOwner` (never `e.current`),
/// stamps `fields.hosted_owner`, and creates the follow-up row inside ONE `store.atomically`
/// transaction. Refuses fail-closed (`Ok(None)`) without creating any ownerless row on mismatch,
/// missing owner, canceled `prev`, or ended session.
#[allow(clippy::too_many_arguments)]
pub(crate) fn enqueue_hosted_followup(
    store: &mut Store,
    tid: &str,
    prev: Option<&str>,
    prompt: String,
    skills: Vec<crate::model::Skill>,
    attachments: Vec<crate::model::Attachment>,
    caller: crate::delegation::Caller,
    request: Option<String>,
    mut fields: crate::queue::EnqueueFields,
) -> Result<Option<(crate::queue::QueuedMessage, Vec<serde_json::Value>)>> {
    store.atomically("hosted_followup", |store| {
        let is_hosted = matches!(
            caller,
            crate::delegation::Caller::ExternalTeam { email: Some(_), .. }
                | crate::delegation::Caller::ExternalTeam {
                    verified_org: true,
                    ..
                }
        );
        if is_hosted {
            let Some(owner) = resolve_inherited_hosted(store, prev)? else {
                return Ok(None);
            };
            fields.hosted_owner = owner;
        }
        Ok(Some(store.enqueue_request_with(
            tid,
            prompt,
            skills,
            attachments,
            caller,
            request,
            fields,
        )?))
    })
}
/// Exit 3 (startup resolve): pure leaf-lock lookup + `hosted_may_proceed` check.
pub(crate) fn resolve_hosted_session_for_turn(
    core: &Core,
    store: &Store,
    meta: &ExternalTeamRequestMeta,
) -> std::result::Result<Option<Arc<HostedSession>>, ()> {
    if let (_, Some(s)) = live_session(&core.state.root)? {
        return hosted_may_proceed(store, &meta.id, &s)
            .ok()
            .filter(|&ok| ok)
            .map(|_| Some(s))
            .ok_or(());
    }
    let dir_on = core
        .state
        .config
        .lock()
        .team_sharing
        .hosted_directory_enabled;
    (!dir_on && super::hosted_owner_check(core).is_none())
        .then_some(None)
        .ok_or(())
}
