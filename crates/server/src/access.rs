//! What a caller may do: what each call needs, and who has that by the roles and grants, which administrators change
//! while the servers run. The leader writes them, and each server that asks who calls keeps a copy. Or a service of the
//! deployment's own says who has it, in place of the roles.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::mem;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use ostro_proto::v2 as proto;
use ostro_store::{Store, StoreError};
use serde_json::Value as Json;
use tokio::sync::{Mutex, watch};
use tokio::time::{Instant, sleep, timeout};
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::{Code, Request, Status};
use tracing::{info, warn};

use crate::decider::Decider;
use crate::identity::{AGENTS, Principal, Proven, SERVERS, SYSTEM, is_plain};
use crate::oidc::names;

/// How long after a look whether the roles changed the next one is.
const LOOK: Duration = Duration::from_secs(2);
/// How long one look waits for the database, and whoever else reads the roles and grants: their read is several
/// statements, and only one that is given up this soon ends before Postgres lets go of its last one.
pub const READ: Duration = Duration::from_secs(5);
/// How long a copy counts that no look could confirm. Long enough for a restart or a fail-over of the database, which
/// is no reason to stop everybody, and short enough to bound a right that was taken away meanwhile.
const UNCONFIRMED: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Permission {
    Read,
    /// What tasks wrote, their source and their logs.
    ReadData,
    Run,
    Operate,
    Publish,
    Admin,
}

use Permission::{Admin, Operate, Publish, Read, ReadData, Run};

impl Permission {
    pub const ALL: [Self; 6] = [Read, ReadData, Run, Operate, Publish, Admin];

    pub fn word(self) -> &'static str {
        match self {
            Read => "read",
            ReadData => "read-data",
            Run => "run",
            Operate => "operate",
            Publish => "publish",
            Admin => "admin",
        }
    }

    fn of(word: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|permission| permission.word() == word)
    }
}

/// What a call asks of its caller, who is known in any case but one.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Needs {
    /// Not even to be known: it is how a page finds out that nobody is signed in.
    NoCaller,
    Nothing,
    /// To be a worker, which no role makes of anybody.
    Worker,
    Permission(Permission),
    /// The permission, or to be one of the servers, which makes this call in its own name.
    OrServer(Permission),
}

/// What the call at this path needs. `None`: this server has no such call.
fn needs(path: &str) -> Option<Needs> {
    let (service, call) = path.strip_prefix('/')?.split_once('/')?;
    let permission = match (service, call) {
        ("ostro.console.v1.Console", "WhoAmI") => return Some(Needs::NoCaller),
        ("ostro.v2.Control", "Leader" | "GetMyAccess") => return Some(Needs::Nothing),
        ("ostro.v2.Control", "Attach") => return Some(Needs::Worker),
        // A standby's console shows the leader's agents.
        ("ostro.v2.Control", "GetAgents") => return Some(Needs::OrServer(Read)),
        ("ostro.v2.Control", "GetRun")
        | (
            "ostro.console.v1.Console",
            "GetOverview" | "GetFlow" | "GetRun" | "ListEndedRuns" | "GetPastRun" | "GetRecentRuns",
        ) => Read,
        ("ostro.console.v1.Console", "GetTaskData" | "GetSource" | "GetTaskLog") => ReadData,
        ("ostro.v2.Control" | "ostro.console.v1.Console", "Trigger" | "Cancel") => Run,
        ("ostro.v2.Control", "SetLimit" | "AgentGone")
        | ("ostro.v2.Control" | "ostro.console.v1.Console", "SetPaused") => Operate,
        ("ostro.v2.Control", "PutFlow" | "Deactivate") => Publish,
        // The whole state has what tasks returned and what runs were given, and nothing is left out of it for anybody.
        (
            "ostro.v2.Control",
            "GetState" | "EnableFeature" | "PutRole" | "DeleteRole" | "Grant" | "Revoke" | "GetAccess" | "GetAudit"
            | "Cleanup",
        ) => Admin,
        _ => return None,
    };
    Some(Needs::Permission(permission))
}

/// Whether the call at this path is answered to somebody who is not known, too.
pub fn needs_no_caller(path: &str) -> bool {
    needs(path) == Some(Needs::NoCaller)
}

const ADMIN: &str = "admin";
/// The roles that nobody can change.
const BUILT_IN: [(&str, &[Permission]); 4] = [
    ("viewer", &[Read]),
    ("operator", &[Read, ReadData, Run, Operate]),
    ("publisher", &[Read, ReadData, Run, Publish]),
    (ADMIN, &Permission::ALL),
];

pub fn built_in(role: &str) -> Option<&'static [Permission]> {
    BUILT_IN.iter().find(|(name, _)| *name == role).map(|(_, permissions)| *permissions)
}

pub fn built_in_roles() -> impl Iterator<Item = proto::Role> {
    BUILT_IN.into_iter().map(|(name, permissions)| proto::Role {
        name: name.into(),
        permissions: permissions.iter().map(|permission| permission.word().into()).collect(),
        built_in: true,
    })
}

/// The proofs that a subject can name.
const PROOFS: [&str; 3] = ["token", "oidc", "webhook"];

/// Whether roles can be given to this. It is compared as it is written, so nothing is evened out.
pub fn check_subject(subject: &str) -> Result<(), &'static str> {
    const FORM: &str = "a subject is `group:NAME`, or `user:PROOF:NAME` where PROOF is token, oidc or webhook";
    let name = match subject.split_once(':').ok_or(FORM)? {
        ("group", name) if name.starts_with(SYSTEM) => {
            return Err("a group that begins with `system:` is the system's own, and no role is given to it");
        }
        ("group", name) => name,
        // A name alone is nobody: a provider may have a person of the name that somebody has in the file.
        ("user", user) => match user.split_once(':') {
            Some((proof, name)) if PROOFS.contains(&proof) => name,
            _ => return Err(FORM),
        },
        _ => return Err(FORM),
    };
    let seen = "the name in a subject has 1 to 256 bytes, all of them seen, and no space around it";
    if is_plain(name) { Ok(()) } else { Err(seen) }
}

/// Whether text that is to be taken out of the grants can be sent to the database and into a log. Not its form: a newer
/// build may have granted what this one does not know, and nothing longer than this fits into a key there.
pub fn check_revoked(what: &str) -> Result<(), &'static str> {
    if (1..=4096).contains(&what.len()) && !what.contains('\0') {
        return Ok(());
    }
    Err("the subject and the role of a grant have 1 to 4096 bytes and no zero character")
}

/// Whether a role can have this name, a built-in one too.
pub fn check_role(name: &str) -> Result<(), &'static str> {
    let fits = |byte: u8| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-';
    if (1..=63).contains(&name.len()) && name.bytes().all(fits) {
        return Ok(());
    }
    Err("the name of a role is 1 to 63 lower-case ASCII letters, digits and `-`")
}

/// Whether an administrator can make, replace or delete a role of this name.
pub fn new_role(name: &str) -> Result<(), &'static str> {
    check_role(name)?;
    if name.starts_with("system") {
        return Err("the name of a role does not begin with `system`");
    }
    if built_in(name).is_some() { Err("this role is built in and stays as it is") } else { Ok(()) }
}

/// The permissions of these words, each once and in the order of [`Permission::ALL`], so that the same ones are always
/// written alike.
pub fn permissions(words: &[String]) -> Result<Vec<String>, String> {
    let known = words.iter().map(|word| {
        let all = || Permission::ALL.map(Permission::word).join(", ");
        Permission::of(word).ok_or_else(|| format!("{word:?} is no permission: there are {}", all()))
    });
    let known = known.collect::<Result<BTreeSet<_>, _>>()?;
    if known.is_empty() {
        return Err("a role has at least one permission".into());
    }
    Ok(known.into_iter().map(|permission| permission.word().into()).collect())
}

/// The roles and grants as they were at one moment.
struct Snapshot {
    version: i64,
    roles: HashMap<String, Vec<Permission>>,
    /// The roles of each subject.
    grants: HashMap<String, Vec<String>>,
}

impl From<ostro_store::Access> for Snapshot {
    fn from(access: ostro_store::Access) -> Self {
        // A permission that a newer build has written permits nothing here.
        let known = |words: Vec<String>| words.iter().filter_map(|word| Permission::of(word)).collect();
        let mut grants = HashMap::<_, Vec<_>>::new();
        for (subject, role) in access.grants {
            grants.entry(subject).or_default().push(role);
        }
        let roles = access.roles.into_iter().map(|(name, words)| (name, known(words))).collect();
        Self { version: access.version, roles, grants }
    }
}

/// Who may do what, as this server knows it. The clones share it.
#[derive(Clone, Default)]
pub struct Access(Arc<Shared>);

#[derive(Default)]
struct Shared {
    /// The subjects of `OSTRO_ADMINS`.
    admins: HashSet<String>,
    /// The service that says in place of the roles what everybody else may do. There is no copy with it.
    decider: Option<Decider>,
    /// `None` until it was read once, while the server knows of a change that it could not read, and once no look could
    /// confirm it for [`UNCONFIRMED`]. Swapped whole, and never borrowed across an await.
    copy: watch::Sender<Option<Snapshot>>,
    /// Held for the whole of a look, so that an older copy never comes after a newer one.
    looks: Mutex<Looks>,
}

/// What the looks before have found.
#[derive(Default)]
struct Looks {
    /// Whether the last one failed.
    failing: bool,
    /// When the last one that did not fail began: the copy was as new as that.
    confirmed: Option<Instant>,
}

/// The subjects that this caller is.
fn subjects(caller: &Principal) -> Vec<String> {
    let proof = match caller.proven.own() {
        Proven::Token => Some("token"),
        // No other word, which could be made to spell a subject of its own, and none that comes with more about it.
        Proven::Other(Json::String(word)) => PROOFS.into_iter().find(|proof| proof == word),
        _ => None,
    };
    let groups = caller.groups.iter().filter(|group| !group.starts_with(SYSTEM));
    let groups = groups.map(|group| format!("group:{group}"));
    groups.chain(proof.map(|proof| format!("user:{proof}:{}", caller.name))).collect()
}

impl Access {
    /// With the administrators that the settings name.
    pub fn from(get: impl Fn(&str) -> Option<String>) -> anyhow::Result<Self> {
        const NAME: &str = "OSTRO_ADMINS";
        let admins: HashSet<_> = names(&get, NAME)?.unwrap_or_default().into_iter().collect();
        for admin in &admins {
            check_subject(admin).map_err(anyhow::Error::msg).with_context(|| format!("{NAME}: {admin:?}"))?;
        }
        Ok(Self(Arc::new(Shared { admins, ..Shared::default() })))
    }

    /// And, in place of the roles, by the word of a service.
    #[must_use]
    pub fn or_by(self, decider: Decider) -> Self {
        let admins = self.0.admins.clone();
        Self(Arc::new(Shared { admins, decider: Some(decider), ..Shared::default() }))
    }

    pub fn decider(&self) -> Option<&Decider> {
        self.0.decider.as_ref()
    }

    /// The word for what says who may do what.
    pub fn decided_by(&self) -> &'static str {
        if self.decider().is_some() { "webhook" } else { "roles" }
    }

    /// Whether the settings make this caller an administrator.
    fn is_admin(&self, caller: &Principal) -> bool {
        subjects(caller).iter().any(|subject| self.0.admins.contains(subject))
    }

    /// The permission that this call needs, if it is for a role, or for the service in their place, to say whether the
    /// caller has it.
    fn undecided(&self, path: &str, caller: &Principal) -> Option<Permission> {
        let permission = match needs(path)? {
            Needs::NoCaller | Needs::Nothing | Needs::Worker => return None,
            Needs::OrServer(_) if caller.has_token_in(SERVERS) => return None,
            Needs::OrServer(permission) | Needs::Permission(permission) => permission,
        };
        (!self.is_admin(caller)).then_some(permission)
    }

    /// Whether this caller may make the call at this path, by whatever decides here. As for [`Access::check`], it is of
    /// a server that asks who calls.
    pub async fn allow(&self, path: &str, caller: &Principal) -> Result<(), Status> {
        let asked = self.decider().zip(self.undecided(path, caller));
        let Some((decider, permission)) = asked else { return self.check(path, caller) };
        let (service, call) = path.rsplit_once('/').unwrap_or_default();
        let service = service.rsplit('.').next().unwrap_or_default();
        let refusal = match decider.may(caller, (service, call), permission).await {
            Ok(Ok(())) => return Ok(()),
            Ok(Err(reason)) => Status::permission_denied(format!(
                "{:?}, proven by {}, may not call {call}: it needs the permission `{}`, and the service that decides who \
                 may do what said no{}",
                caller.name,
                caller.proven.word(),
                permission.word(),
                reason.map(|reason| format!(": {reason}")).unwrap_or_default()
            )),
            Err(unanswered) => unanswered,
        };
        Err(refused(path, caller, permission.word(), refusal))
    }

    /// Who this caller is here, and what it may do, by whatever decides here.
    pub async fn shown(&self, caller: &Principal) -> Result<proto::MyAccess, Status> {
        let Some(decider) = self.decider().filter(|_| !self.is_admin(caller)) else { return self.mine(caller) };
        let mut permitted = BTreeSet::new();
        for permission in Permission::ALL {
            if decider.may(caller, ("", ""), permission).await?.is_ok() {
                permitted.insert(permission);
            }
        }
        Ok(self.told(caller, BTreeSet::new(), permitted))
    }

    /// How many subjects the settings make administrators.
    pub fn admins(&self) -> usize {
        self.0.admins.len()
    }

    /// The caller's roles, and what they permit. `None`: that is in the roles and grants, and they are not read.
    fn of(&self, caller: &Principal) -> Option<(BTreeSet<String>, BTreeSet<Permission>)> {
        let subjects = subjects(caller);
        let (mut roles, mut permitted) = (BTreeSet::new(), BTreeSet::new());
        if self.is_admin(caller) {
            roles.insert(ADMIN.to_owned());
        }
        let copy = self.0.copy.borrow();
        let Some(copy) = copy.as_ref() else {
            // The settings' administrators may do everything whatever the rows say, and are the way back without them.
            return (!roles.is_empty()).then(|| (roles, Permission::ALL.into()));
        };
        for subject in subjects {
            roles.extend(copy.grants.get(&subject).into_iter().flatten().cloned());
        }
        for role in &roles {
            let of_role = built_in(role).or_else(|| copy.roles.get(role).map(Vec::as_slice));
            permitted.extend(of_role.unwrap_or_default());
        }
        Some((roles, permitted))
    }

    /// Whether this caller may make the call at this path, by the roles. Of a server that asks who calls: one that does
    /// not lets everybody do everything.
    pub fn check(&self, path: &str, caller: &Principal) -> Result<(), Status> {
        let (name, proven) = (&caller.name, caller.proven.word());
        let call = path.rsplit('/').next().unwrap_or_default();
        let (needed, refusal) = match needs(path) {
            None => ("", Status::unimplemented("this server has no such call")),
            Some(Needs::NoCaller | Needs::Nothing) => return Ok(()),
            Some(Needs::Worker) if caller.has_token_in(AGENTS) => return Ok(()),
            Some(Needs::OrServer(_)) if caller.has_token_in(SERVERS) => return Ok(()),
            Some(Needs::Worker) => {
                let refusal = format!(
                    "{call} is for workers, which present a token of the file OSTRO_TOKENS in the group {AGENTS}, and \
                     {name:?}, proven by {proven}, does not"
                );
                (AGENTS, Status::permission_denied(refusal))
            }
            Some(Needs::Permission(permission) | Needs::OrServer(permission)) => {
                let word = permission.word();
                match self.of(caller) {
                    Some((_, permitted)) if permitted.contains(&permission) => return Ok(()),
                    Some(_) => {
                        let refusal = format!(
                            "{name:?}, proven by {proven}, may not call {call}: it needs the permission `{word}`, and \
                             none of the caller's roles gives that (`ostro-server whoami` shows them)"
                        );
                        (word, Status::permission_denied(refusal))
                    }
                    None => (word, unread()),
                }
            }
        };
        Err(refused(path, caller, needed, refusal))
    }

    /// Who this caller is here, and what it may do, by the roles.
    pub fn mine(&self, caller: &Principal) -> Result<proto::MyAccess, Status> {
        let (roles, permitted) = if caller.proven == Proven::Anonymous {
            (BTreeSet::new(), Permission::ALL.into()) // this server asks nobody
        } else {
            self.of(caller).ok_or_else(unread)?
        };
        Ok(self.told(caller, roles, permitted))
    }

    fn told(&self, caller: &Principal, roles: BTreeSet<String>, permitted: BTreeSet<Permission>) -> proto::MyAccess {
        proto::MyAccess {
            name: caller.name.clone(),
            groups: caller.groups.clone(),
            proven: caller.proven.word().into(),
            roles: roles.into_iter().collect(),
            permissions: permitted.into_iter().map(|permission| permission.word().into()).collect(),
            decided_by: self.decided_by().into(),
        }
    }

    /// Reads the roles and grants if their counter moved, or in any case when the caller knows of a change (`changed`).
    /// Whether what this server has now is as new as that. After a failure what was read before stays, but not if there
    /// was a change since, nor for longer than [`UNCONFIRMED`]: nobody is to keep a right by it that was taken away.
    /// The log hears of failures once until a look works again, and once of a copy that goes.
    pub async fn look(&self, store: &Store, changed: bool) -> bool {
        self.look_by(changed, store.access_version(), store.access()).await
    }

    async fn look_by(
        &self,
        mut changed: bool,
        version: impl Future<Output = Result<i64, StoreError>>,
        all: impl Future<Output = Result<ostro_store::Access, StoreError>>,
    ) -> bool {
        let mut looks = self.0.looks.lock().await;
        let began = Instant::now();
        let had = self.0.copy.borrow().as_ref().map(|copy| copy.version);
        let read = async {
            if !changed && had.is_some() {
                // Not only a higher one: a database that was restored has the counter of then.
                if had == Some(version.await?) {
                    return Ok(None);
                }
                changed = true;
            }
            all.await.map(Some)
        };
        let failed = match timeout(READ, read).await {
            Ok(Ok(read)) => {
                if let Some(access) = read {
                    let (version, roles, grants) = (access.version, access.roles.len(), access.grants.len());
                    if had != Some(version) {
                        info!(version, roles, grants, "read the roles and grants");
                    }
                    self.0.copy.send_replace(Some(access.into()));
                }
                *looks = Looks { failing: false, confirmed: Some(began) };
                return true;
            }
            Ok(Err(error)) => error.to_string(),
            Err(late) => late.to_string(),
        };
        let old = !changed && looks.confirmed.is_none_or(|confirmed| confirmed.elapsed() > UNCONFIRMED);
        let dropped = (changed || old) && self.0.copy.send_replace(None).is_some();
        if mem::replace(&mut looks.failing, true) && !dropped {
            return false;
        }
        if old && dropped {
            warn!(
                "the roles and grants read before could not be confirmed for {} s and no longer count, so every call that \
                 needs a permission is refused, but to those whom OSTRO_ADMINS names: {failed}",
                UNCONFIRMED.as_secs()
            );
        } else if had.is_some() && !changed {
            warn!("cannot read the roles and grants, and those read before still count: {failed}");
        } else {
            warn!(
                "cannot read the roles and grants, so every call that needs a permission is refused, but to those whom \
                 OSTRO_ADMINS names: {failed}"
            );
        }
        false
    }

    /// Looks again and again, for as long as the process lives.
    pub async fn keep(self, store: Store) {
        loop {
            sleep(LOOK).await;
            self.look(&store, false).await;
        }
    }
}

/// The same refusal, once the log has it.
fn refused(path: &str, caller: &Principal, needed: &str, refusal: Status) -> Status {
    let (name, proven) = (&caller.name, caller.proven.word());
    warn!(rpc = path, caller = name, proven, needed, "refused a call: {}", refusal.message());
    refusal
}

fn unread() -> Status {
    let mut metadata = MetadataMap::new();
    metadata.insert(ostro_proto::ROLES_UNREAD, MetadataValue::from_static("1"));
    let message = "this server has not read the roles and grants yet, so it cannot say what the caller may do";
    Status::with_metadata(Code::Unavailable, message, metadata)
}

/// What the layer in front knows of who may do what.
pub fn known<T>(request: &Request<T>) -> Result<Access, Status> {
    let access = request.extensions().get().cloned();
    access.ok_or_else(|| Status::internal("nobody asked who makes this request"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
pub mod tests {
    use ostro_proto::prost::Message as _;
    use serde_json::json;

    use super::*;

    /// The path of every call that the two services declare.
    pub fn calls() -> Vec<String> {
        let files = prost_types::FileDescriptorSet::decode(ostro_proto::DESCRIPTORS).unwrap().file;
        let services = files.iter().flat_map(|file| file.service.iter().map(|service| (file.package(), service)));
        let calls = services.flat_map(|(package, service)| {
            service.method.iter().map(move |method| format!("/{package}.{}/{}", service.name(), method.name()))
        });
        calls.collect()
    }

    #[test]
    fn what_every_call_needs_is_decided() {
        let calls = calls();
        assert!(calls.len() > 30, "{calls:?}");
        let undecided: Vec<_> = calls.iter().filter(|call| needs(call).is_none()).collect();
        assert!(undecided.is_empty(), "add these to `needs`: {undecided:?}");
        let that_need = |what: Needs| {
            let calls = calls.iter().filter(|call| needs(call) == Some(what));
            calls.map(|call| call.trim_start_matches("/ostro.").replace("v1.Console", "")).collect::<Vec<_>>()
        };
        // The exceptions, which no role gives. A new one is to be added here by hand.
        assert_eq!(that_need(Needs::Nothing), ["v2.Control/Leader", "v2.Control/GetMyAccess"]);
        assert_eq!(that_need(Needs::NoCaller), ["console./WhoAmI"]);
        assert_eq!(that_need(Needs::Worker), ["v2.Control/Attach"]);
        assert_eq!(that_need(Needs::OrServer(Read)), ["v2.Control/GetAgents"]);
        for permission in Permission::ALL {
            assert!(!that_need(Needs::Permission(permission)).is_empty(), "no call needs {permission:?}");
        }
        // What tasks returned is in it, so `read` must not be enough.
        assert_eq!(needs("/ostro.v2.Control/GetState"), Some(Needs::Permission(Admin)));
        for unknown in ["", "/", "/ostro.v2.Control", "/ostro.v2.Control/", "/ostro.v2.Control/leader", "Leader"] {
            assert_eq!(needs(unknown), None, "{unknown}");
        }
        assert_eq!(needs("/ostro.v2.Console/Leader"), None);
        assert_eq!(needs("/ostro.v2.Control/GetOverview"), None);
    }

    #[test]
    fn a_subject_is_a_group_or_a_name_with_its_proof() {
        for good in [
            "group:data-eng",
            "group:/data-eng",
            "group:a:b",
            "group:System:servers",
            "user:token:alice",
            "user:oidc:zo\u{eb}@example.com",
            "user:webhook:a:b c",
        ] {
            assert_eq!(check_subject(good), Ok(()), "{good}");
        }
        for wrong in [
            "",
            "alice",
            "group",
            "group:",
            "group: ",
            "group: data-eng",
            "group:data-eng\n",
            "group:data\u{200b}eng",
            "Group:data-eng",
            " group:data-eng",
            "group:system:agents",
            "group:system:servers",
            "group:system:",
            "user:alice",
            "user::alice",
            "user:token:",
            "user:TOKEN:alice",
            "user:anonymous:alice",
            "user:on_behalf_of:alice",
            "user:saml:alice",
            "role:admin",
        ] {
            assert!(check_subject(wrong).is_err(), "{wrong}");
        }
        assert!(check_subject(&format!("group:{}", "x".repeat(257))).is_err());
    }

    #[test]
    fn a_role_that_somebody_makes_has_a_name_of_its_own_and_known_permissions() {
        for good in ["a", "nightly-runs", "7", "-", &"x".repeat(63), "viewers"] {
            assert_eq!(new_role(good), Ok(()), "{good}");
        }
        for wrong in
            ["", "A", "a b", "a_b", "\u{eb}", &"x".repeat(64), "system", "system-x", "systemic", "viewer", "admin"]
        {
            assert!(new_role(wrong).is_err(), "{wrong}");
        }
        let of = |words: &[&str]| permissions(&words.iter().map(|word| (*word).to_owned()).collect::<Vec<_>>());
        assert_eq!(
            of(&["run", "read-data", "run", "read"]),
            Ok(["read", "read-data", "run"].map(String::from).to_vec())
        );
        for wrong in [&[][..], &["read", "write"], &["Read"], &[""], &["read_data"]] {
            assert!(of(wrong).is_err(), "{wrong:?}");
        }
        assert_eq!(built_in("viewer"), Some(&[Read][..]));
        assert_eq!(built_in("operator"), Some(&[Read, ReadData, Run, Operate][..]));
        assert_eq!(built_in("publisher"), Some(&[Read, ReadData, Run, Publish][..]));
        assert_eq!(built_in("admin"), Some(&[Read, ReadData, Run, Operate, Publish, Admin][..]));
        assert_eq!(built_in("nightly"), None);
    }

    fn admins(value: &str) -> anyhow::Result<Vec<String>> {
        let access = Access::from(|name| (name == "OSTRO_ADMINS").then(|| value.to_owned()))?;
        let mut admins: Vec<_> = access.0.admins.iter().cloned().collect();
        admins.sort();
        Ok(admins)
    }

    #[test]
    fn the_administrators_of_the_settings_are_subjects_separated_by_commas() {
        assert!(Access::from(|_| None).unwrap().0.admins.is_empty());
        assert_eq!(admins("group:platform-admins").unwrap(), ["group:platform-admins"]);
        assert_eq!(admins("user:token:alice, group:a:b").unwrap(), ["group:a:b", "user:token:alice"]);
        for wrong in ["", " ", ",", "alice", "group:a,bob", "group:system:servers", "user:token:"] {
            let said = format!("{:#}", admins(wrong).unwrap_err());
            assert!(said.contains("OSTRO_ADMINS"), "{wrong}: {said}");
        }
    }

    fn caller(name: &str, groups: &[&str], proven: Proven) -> Principal {
        Principal { name: name.into(), groups: groups.iter().map(|group| (*group).into()).collect(), proven }
    }

    fn oidc() -> Proven {
        Proven::Other("oidc".into())
    }

    fn passed_on(proven: Proven) -> Proven {
        Proven::OnBehalfOf { by: "node".into(), proven: proven.into() }
    }

    /// With these grants, and roles named after their one permission.
    fn access(admins: &str, grants: &[(&str, &str)]) -> Access {
        let access = Access::from(|_| Some(admins.to_owned())).unwrap();
        access.0.copy.send_replace(Some(Snapshot::from(ostro_store::Access {
            version: 1,
            roles: vec![
                ("runs".into(), vec!["run".into()]),
                ("reads".into(), vec!["read".into(), "of a newer build".into()]),
                // A row that nobody made by a call.
                ("viewer".into(), vec!["admin".into()]),
            ],
            grants: grants.iter().map(|(subject, role)| ((*subject).into(), (*role).into())).collect(),
        })));
        access
    }

    #[test]
    fn a_caller_may_do_what_any_role_of_its_name_or_its_groups_permits() {
        let access = access(
            "group:platform-admins,user:token:root",
            &[
                ("user:oidc:alice", "runs"),
                ("group:data-eng", "reads"),
                ("group:ops", "operator"),
                ("group:lost", "nobody-made-it"),
                ("group:looks", "viewer"),
                ("group:system:servers", "admin"),
                ("user:token:x:y", "admin"),
            ],
        );
        let all = Permission::ALL.to_vec();
        for (caller, permissions) in [
            (caller("alice", &[], oidc()), vec![Run]),
            (caller("alice", &["data-eng"], oidc()), vec![Read, Run]),
            (caller("alice", &["data-eng", "ops"], oidc()), vec![Read, ReadData, Run, Operate]),
            // The same name, proven in another way, is somebody else.
            (caller("alice", &[], Proven::Token), vec![]),
            (caller("Alice", &[], oidc()), vec![]),
            (caller("alice ", &[], oidc()), vec![]),
            (caller("bob", &["Data-eng", "data-eng ", "data", "/data-eng"], oidc()), vec![]),
            (caller("bob", &["lost", "looks"], oidc()), vec![Read]),
            (caller("group:data-eng", &[], Proven::Token), vec![]),
            // Whoever is passed on has what they have themselves, and no more by whom they come through.
            (caller("alice", &["data-eng"], passed_on(oidc())), vec![Read, Run]),
            (caller("alice", &[], passed_on(Proven::Token)), vec![]),
            (caller("alice", &[], passed_on(passed_on(oidc()))), vec![Run]),
            (caller("root", &[], Proven::Token), all.clone()),
            (caller("root", &[], passed_on(Proven::Token)), all.clone()),
            (caller("root", &[], oidc()), vec![]),
            (caller("carol", &["platform-admins"], Proven::Other("webhook".into())), all),
            // The system's own groups are no subjects, whatever a row says.
            (caller("node", &["system:servers"], Proven::Token), vec![]),
            // A word for a proof that only another server knows must not spell another subject.
            (caller("y", &[], passed_on(Proven::Other("token:x".into()))), vec![]),
            (caller("alice", &["data-eng"], passed_on(Proven::Other(json!({"oidc": 1})))), vec![Read]),
        ] {
            let mine = access.mine(&caller).unwrap();
            let words: Vec<_> = permissions.iter().map(|permission| permission.word()).collect();
            assert_eq!(mine.permissions, words, "{caller:?}: {mine:?}");
            for permission in Permission::ALL {
                let path = match permission {
                    Read => "/ostro.console.v1.Console/GetRun",
                    ReadData => "/ostro.console.v1.Console/GetSource",
                    Run => "/ostro.v2.Control/Trigger",
                    Operate => "/ostro.v2.Control/AgentGone",
                    Publish => "/ostro.v2.Control/PutFlow",
                    Admin => "/ostro.v2.Control/Grant",
                };
                let allowed = access.check(path, &caller).map_err(|refused| refused.code());
                let expected = if permissions.contains(&permission) { Ok(()) } else { Err(Code::PermissionDenied) };
                assert_eq!(allowed, expected, "{path} by {caller:?}");
            }
        }
    }

    #[test]
    fn a_worker_and_a_server_are_known_by_a_token_of_the_file_and_by_nothing_else() {
        let access = access("group:platform-admins,user:token:root", &[]);
        let may = |path: &str, caller: &Principal| access.check(path, caller).is_ok();
        for (group, path) in
            [("system:agents", "/ostro.v2.Control/Attach"), ("system:servers", "/ostro.v2.Control/GetAgents")]
        {
            assert!(may(path, &caller("a", &["x", group], Proven::Token)), "{path}");
            let other = if group == "system:agents" { "system:servers" } else { "system:agents" };
            for refused in [
                caller("a", &["x", other], Proven::Token),
                caller("a", &[group], oidc()),
                caller("a", &[group], passed_on(Proven::Token)),
                caller(group, &[], Proven::Token),
            ] {
                assert!(!may(path, &refused), "{path} by {refused:?}");
            }
        }
        // Not even an administrator is a worker.
        let refused = access.check("/ostro.v2.Control/Attach", &caller("root", &[], Proven::Token)).unwrap_err();
        assert_eq!(refused.code(), Code::PermissionDenied);
        assert!(refused.message().contains("system:agents") && refused.message().contains("OSTRO_TOKENS"), "{refused}");
        // Of what a server asks in its own name, that is all: a role is another matter.
        let node = caller("node", &["system:servers"], Proven::Token);
        let asked = calls().into_iter().filter(|call| may(call, &node)).collect::<Vec<_>>();
        let expected =
            ["v2.Control/GetAgents", "v2.Control/Leader", "v2.Control/GetMyAccess", "console.v1.Console/WhoAmI"];
        assert_eq!(asked, expected.map(|call| format!("/ostro.{call}")));
    }

    #[test]
    fn a_refusal_says_who_what_is_missing_and_how_to_look_and_not_the_groups() {
        let access = access("group:platform-admins", &[]);
        let alice = caller("alice", &["data-eng"], passed_on(oidc()));
        let refused = access.check("/ostro.v2.Control/Trigger", &alice).unwrap_err();
        for what in ["\"alice\"", "oidc", "Trigger", "`run`", "whoami"] {
            assert!(refused.message().contains(what), "without {what}: {refused}");
        }
        assert!(!refused.message().contains("data-eng"), "{refused}");
        let unknown = access.check("/ostro.v2.Control/DropEverything", &alice).unwrap_err();
        assert_eq!(unknown.code(), Code::Unimplemented);
    }

    /// The rights of the settings' administrators depend on no row. Of anybody else the server does not guess.
    #[test]
    fn without_the_roles_only_the_administrators_of_the_settings_have_rights() {
        let access = Access::from(|_| Some("user:token:root".into())).unwrap();
        let root = caller("root", &[], Proven::Token);
        for path in calls().iter().filter(|path| !path.ends_with("/Attach")) {
            access.check(path, &root).unwrap();
        }
        let mine = access.mine(&root).unwrap();
        assert_eq!(mine.roles, ["admin"]);
        assert_eq!(mine.permissions, Permission::ALL.map(Permission::word));
        let alice = caller("alice", &["data-eng"], Proven::Token);
        let refused = access.check("/ostro.v2.Control/Trigger", &alice).unwrap_err();
        for refused in [refused, access.mine(&alice).unwrap_err()] {
            assert_eq!(refused.code(), Code::Unavailable);
            assert!(refused.metadata().contains_key(ostro_proto::ROLES_UNREAD), "{refused:?}");
        }
        access.check("/ostro.v2.Control/Leader", &alice).unwrap();
        access.check("/ostro.v2.Control/Attach", &caller("a", &["system:agents"], Proven::Token)).unwrap();
        access.check("/ostro.v2.Control/GetAgents", &caller("n", &["system:servers"], Proven::Token)).unwrap();
    }

    #[test]
    fn whoever_is_not_asked_may_do_everything() {
        let mine = Access::default().mine(&Principal::anonymous()).unwrap();
        assert_eq!((&*mine.name, &*mine.proven, mine.roles.len()), ("anonymous", "anonymous", 0));
        assert_eq!(mine.permissions, Permission::ALL.map(Permission::word));
    }

    /// Also what the log says of it: no other test may come to these lines, as one that does without a subscriber turns
    /// them off for the whole process.
    #[tokio::test(start_paused = true)]
    async fn a_copy_that_cannot_be_confirmed_for_a_minute_no_longer_counts() {
        let access = Access::from(|_| Some("user:token:root".into())).unwrap();
        let (root, alice) = (caller("root", &[], Proven::Token), caller("alice", &["data-eng"], Proven::Token));
        let code = |caller| access.check("/ostro.v2.Control/Trigger", caller).map_err(|refused| refused.code());
        let rows = || ostro_store::Access {
            version: 1,
            roles: vec![],
            grants: vec![("group:data-eng".into(), "operator".into())],
        };
        // One look of a server whose database answers, or not.
        let look = async |works: bool| {
            let fails = || ostro_store::StoreError::NoRoles;
            let version = async { if works { Ok(1) } else { Err(fails()) } };
            access.look_by(false, version, async { if works { Ok(rows()) } else { Err(fails()) } }).await
        };
        let log = crate::tests::Log::default();
        let _guard = tracing::subscriber::set_default(log.subscriber("info"));
        let warned = |what: &str| {
            let said = String::from_utf8(log.0.lock().unwrap().clone()).unwrap();
            // A call that is refused has a line of its own, with the same words in it.
            let of_looks = said.lines().filter(|line| line.contains("WARN") && !line.contains("refused a call"));
            of_looks.filter(|line| line.contains(what)).count()
        };
        assert!(look(true).await);
        // Looks that find the counter as it was confirm the copy as well as one that reads everything.
        for _ in 0..3 {
            sleep(UNCONFIRMED).await;
            assert!(look(true).await);
        }
        for _ in 0..UNCONFIRMED.as_secs() / LOOK.as_secs() {
            sleep(LOOK).await;
            assert!(!look(false).await);
            assert_eq!((code(&alice), code(&root)), (Ok(()), Ok(())));
        }
        assert_eq!((warned("still count"), warned("confirmed")), (1, 0));
        for _ in 0..3 {
            sleep(LOOK).await;
            assert!(!look(false).await);
            assert_eq!((code(&alice), code(&root)), (Err(Code::Unavailable), Ok(())));
        }
        let refused = access.check("/ostro.v2.Control/Trigger", &alice).unwrap_err();
        assert!(refused.metadata().contains_key(ostro_proto::ROLES_UNREAD), "{refused:?}");
        assert_eq!((warned("still count"), warned("could not be confirmed for 60 s")), (1, 1));
        // With the same counter as before: it is read all the same.
        assert!(look(true).await);
        assert_eq!((code(&alice), code(&root)), (Ok(()), Ok(())));
        assert_eq!(warned("roles and grants"), 2);
    }
}
