//! Between the messages on the wire and the types of the core, and the bounds on what comes in.

use ostro_blob::code_digest;
use ostro_core::fact::{Data, Ref, Token, Value};
use ostro_core::ir::{Flow, Ir, Kind};
use ostro_core::leader::{Build, Effect, Input, MAX_FACTS, Outcome, Phase, Work};
use ostro_proto::prost::Message as _;
use ostro_proto::v2::{self as proto, from_agent, to_agent};
use serde_json::Value as Json;
use tonic::Status;

// The bounds keep out what the journal would refuse or could not hold in one batch: the leader cannot commit such a
// fact, steps down, and the next one would get the same input again.

/// As in Airflow.
const LONGEST_NAME: usize = 250;
/// A flow's IR becomes one fact.
pub const MOST_IR_BYTES: usize = 4 * 1024 * 1024;
pub const MOST_PARAMS_BYTES: usize = 64 * 1024;
const MOST_OUTPUTS: usize = 256;
/// A success becomes one fact with all its outputs.
const MOST_RESULT_BYTES: usize = 1024 * 1024;
/// The longest reason of a failure the journal keeps, in bytes: it is text for people, kept in the state per task.
const MOST_REASON_BYTES: usize = 1000;
/// How many tasks one decision may assign to one agent, a fact each.
const MOST_CAPACITY: u32 = 1_000;
/// The attempts an `Up` lists: up to its capacity running, and as many finished whose results are not settled yet.
/// The core answers each with at most an effect, so this bounds the effects one `Up` makes.
const MOST_ATTEMPTS: usize = 2 * MOST_CAPACITY as usize;
/// The features an agent may name: kept as long as the agent is known, those that nobody here knows too.
const MOST_FEATURES: usize = 100;
// What one agent's `Up` can bring to one decision stays within what a decision may record.
const _: () = assert!(MOST_CAPACITY as usize + MOST_ATTEMPTS <= MAX_FACTS, "an agent must fit one decision");

/// Names end up in text columns, which hold no zero character.
pub fn check_name(what: &str, name: &str) -> Result<(), Status> {
    if name.is_empty() || name.len() > LONGEST_NAME || name.contains('\0') {
        return Err(Status::invalid_argument(format!(
            "{what}: must have 1 to {LONGEST_NAME} bytes and no zero character"
        )));
    }
    Ok(())
}

/// A flow as the compiler wrote it, checked as the core checks it.
pub fn flow(ir_json: &str) -> Result<Flow, Status> {
    if ir_json.len() > MOST_IR_BYTES {
        return Err(Status::invalid_argument(format!("the IR is larger than {MOST_IR_BYTES} bytes")));
    }
    let invalid = |reason: String| Status::invalid_argument(format!("invalid IR: {reason}"));
    let ir: Ir = serde_json::from_str(ir_json).map_err(|error| invalid(error.to_string()))?;
    check_name("flow id", &ir.id)?;
    check_name("version", &ir.version)?;
    check_name("pool", &ir.pool)?;
    // The digest becomes a part of a key and, on a worker, of a path.
    if ir.image.starts_with("code:") && code_digest(&ir.image).is_none() {
        return Err(invalid("an image that begins with `code:` is `code:sha256:` and 64 lower-case hex digits".into()));
    }
    // A task's id goes into pages, logs and history as a name does. This holds for what is registered from now on: a
    // flow already in the journal is folded from its facts, which do not pass through here again. Airflow counts 250
    // characters where this counts bytes, which differs for an id that is not ASCII.
    for (number, task) in (1..).zip(&ir.tasks) {
        let start: String = task.id.chars().take(40).collect();
        let more = if start.len() < task.id.len() { "..." } else { "" };
        check_name(&format!("task {number}, id {start:?}{more}"), &task.id)?;
    }
    // Every run gets a copy, and every task one more for each input bound to a parameter: what a run is given when
    // a trigger names none of them, names included, is bounded like the params a trigger gives.
    let defaults: serde_json::Map<String, Json> =
        ir.declared().filter_map(|(name, default)| Some((name.clone(), default?.clone()))).collect();
    if Json::Object(defaults).to_string().len() > MOST_PARAMS_BYTES {
        return Err(invalid(format!("the parameters' defaults are larger than {MOST_PARAMS_BYTES} bytes")));
    }
    let flow = Flow::new(ir).map_err(|error| invalid(error.to_string()))?;
    flow.check_outputs().map_err(|error| invalid(error.to_string()))?;
    Ok(flow)
}

/// A JSON object; empty text is the empty object.
pub fn params(params_json: &str) -> Result<Json, Status> {
    if params_json.len() > MOST_PARAMS_BYTES {
        return Err(Status::invalid_argument(format!("params are larger than {MOST_PARAMS_BYTES} bytes")));
    }
    if params_json.is_empty() {
        return Ok(Json::Object(Default::default()));
    }
    let params: Json =
        serde_json::from_str(params_json).map_err(|error| Status::invalid_argument(format!("params: {error}")))?;
    if !params.is_object() {
        return Err(Status::invalid_argument("params must be a JSON object"));
    }
    Ok(params)
}

pub fn token(token: Option<proto::Token>) -> Result<Token, String> {
    let token = token.ok_or("the token is missing")?;
    let task = u16::try_from(token.task).map_err(|_| "no such task")?;
    Ok(Token { run: token.run, task, attempt: token.attempt, nonce: token.nonce })
}

fn to_token(token: Token) -> proto::Token {
    proto::Token { run: token.run, task: token.task.into(), attempt: token.attempt, nonce: token.nonce }
}

/// What an agent's message asks of the core, or why it cannot be used.
pub fn input(agent: &str, message: from_agent::Message) -> Result<Input, String> {
    let agent = agent.to_owned();
    Ok(match message {
        from_agent::Message::Up(up) => {
            check_name("pool", &up.pool).map_err(|status| status.message().to_owned())?;
            if up.capacity > MOST_CAPACITY || up.attempts.len() > MOST_ATTEMPTS {
                return Err(format!("at most {MOST_CAPACITY} capacity and {MOST_ATTEMPTS} attempts"));
            }
            if up.features.len() > MOST_FEATURES {
                return Err(format!("at most {MOST_FEATURES} features"));
            }
            for feature in &up.features {
                check_name("feature", feature).map_err(|status| status.message().to_owned())?;
            }
            let build = Build { protocol: up.protocol, features: up.features.into_iter().collect() };
            let attempts = up.attempts.into_iter().map(|attempt| {
                // A phase this version does not know: the attempt may run, so it is not just abandoned.
                let phase = match proto::Phase::try_from(attempt.phase) {
                    Ok(proto::Phase::Prepared) => Phase::Prepared,
                    Ok(proto::Phase::Finished) => Phase::Finished,
                    _ => Phase::Running,
                };
                Ok((token(attempt.token)?, phase))
            });
            let attempts = attempts.collect::<Result<_, String>>()?;
            Input::AgentUp { agent, pool: up.pool, capacity: up.capacity, build, attempts }
        }
        from_agent::Message::Accepted(t) => Input::Accepted { agent, token: token(Some(t))? },
        from_agent::Message::AskStart(t) => Input::AskStart { agent, token: token(Some(t))? },
        from_agent::Message::Renew(renew) => Input::Renew { agent, token: token(renew.token)?, seq: renew.seq },
        from_agent::Message::Result(result) => {
            let size = result.encoded_len();
            let token = token(result.token)?;
            // The agent repeats a result until it is settled, so one that cannot be used is counted as a failure:
            // dropping it would make the agent send it for ever.
            let outcome = match result.outcome {
                Some(proto::result::Outcome::Success(success)) if size <= MOST_RESULT_BYTES => {
                    match outputs(success.outputs) {
                        Ok(outputs) => Outcome::Success { outputs },
                        Err(reason) => {
                            tracing::warn!(agent, ?token, "a success counts as a failure: {reason}");
                            let reason = format!("its result cannot be used: {reason}");
                            Outcome::Failure { retry: true, infra: false, reason: cut(reason) }
                        }
                    }
                }
                Some(proto::result::Outcome::Failure(failure)) => {
                    Outcome::Failure { retry: failure.retry, infra: failure.infra, reason: cut(failure.reason) }
                }
                _ => {
                    tracing::warn!(agent, ?token, size, "a result without a usable outcome counts as a failure");
                    let reason = format!("its result has no outcome or is larger than {MOST_RESULT_BYTES} bytes");
                    Outcome::Failure { retry: true, infra: false, reason }
                }
            };
            Input::Result { agent, token, outcome }
        }
    })
}

/// At most `MOST_REASON_BYTES`, cut between characters.
fn cut(mut reason: String) -> String {
    if reason.len() > MOST_REASON_BYTES {
        let end = (0..=MOST_REASON_BYTES).rev().find(|&end| reason.is_char_boundary(end)).unwrap_or(0);
        reason.truncate(end);
    }
    reason
}

fn outputs(outputs: Vec<proto::Data>) -> Result<Vec<Data>, String> {
    if outputs.len() > MOST_OUTPUTS {
        return Err(format!("more than {MOST_OUTPUTS} outputs"));
    }
    let mut names = std::collections::BTreeSet::new();
    let data = outputs.into_iter().map(|output| {
        check_name("output", &output.name).map_err(|status| status.message().to_owned())?;
        if !names.insert(output.name.clone()) {
            return Err(format!("output {:?} is there twice", output.name));
        }
        let json = |text: &str| serde_json::from_str::<Json>(text).map_err(|error| format!("{}: {error}", output.name));
        let value = match output.value {
            Some(proto::data::Value::InlineJson(text)) => Value::Inline(json(&text)?),
            Some(proto::data::Value::Ref(r)) => Value::Ref(Ref {
                schema: json(&r.schema_json)?,
                uri: r.uri,
                version_id: r.version_id,
                checksum: r.checksum,
                size: r.size,
            }),
            None => return Err(format!("output {:?} has no value", output.name)),
        };
        Ok(Data { name: output.name, value })
    });
    data.collect()
}

fn to_data(data: Data) -> proto::Data {
    let value = match data.value {
        Value::Inline(json) => proto::data::Value::InlineJson(json.to_string()),
        Value::Ref(r) => proto::data::Value::Ref(proto::Ref {
            uri: r.uri,
            version_id: r.version_id,
            checksum: r.checksum,
            size: r.size,
            schema_json: r.schema.to_string(),
        }),
    };
    proto::Data { name: data.name, value: Some(value) }
}

fn to_work(work: Work) -> proto::Work {
    let kind = match work.kind {
        Kind::Python => proto::Kind::Python,
        Kind::Container => proto::Kind::Container,
    };
    proto::Work {
        flow: work.flow,
        version: work.version,
        task: work.task,
        kind: kind.into(),
        entrypoint: work.entrypoint,
        inputs: work.inputs.into_iter().map(to_data).collect(),
        params_json: work.params.to_string(),
        partition: work.partition,
        attempt: work.attempt,
        idempotency_key: work.idempotency_key,
        lease_ms: work.lease_ms,
        timeout_ms: work.timeout_ms,
        namespace: work.namespace,
        image: work.image,
        outputs: work
            .outputs
            .into_iter()
            .map(|output| proto::Declared { name: output.name, inline: output.inline })
            .collect(),
    }
}

/// The agent the effect is for, and the message.
pub fn to_agent(epoch: i64, effect: Effect) -> (String, proto::ToAgent) {
    use to_agent::Message;
    let (agent, message) = match effect {
        Effect::Assign { agent, token, work } => {
            (agent, Message::Assign(proto::Assign { token: Some(to_token(token)), work: Some(to_work(*work)) }))
        }
        Effect::Start { agent, token } => (agent, Message::Start(to_token(token))),
        Effect::Abandon { agent, token } => (agent, Message::Abandon(to_token(token))),
        Effect::Renewed { agent, token, lease_ms, seq } => {
            (agent, Message::Renewed(proto::Renewed { token: Some(to_token(token)), lease_ms, seq }))
        }
        Effect::Kill { agent, token } => (agent, Message::Kill(to_token(token))),
        Effect::Settled { agent, token } => (agent, Message::Settled(to_token(token))),
    };
    (agent, proto::ToAgent { epoch, message: Some(message) })
}

/// The name serde gives a state, as clients see it.
pub fn state_name(state: impl serde::Serialize) -> String {
    serde_json::to_value(state).ok().and_then(|value| value.as_str().map(str::to_owned)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_task_id_is_held_to_the_limit_of_names() {
        let registered = |id: &str| {
            let task = crate::views::tests::task(id, serde_json::json!({}));
            let made = crate::views::tests::flow("f", &[task], serde_json::json!({}));
            flow(&serde_json::to_string(made.ir()).unwrap())
        };
        assert!(registered(&"t".repeat(LONGEST_NAME)).is_ok());
        // Bytes, not characters: 126 of these are 252.
        for id in [&"t".repeat(LONGEST_NAME + 1), &"t".repeat(100_000), &"é".repeat(126), "a\0b", ""] {
            let refused = registered(id).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            let named = format!("task 1, id {:?}", id.chars().take(40).collect::<String>());
            assert!(refused.message().contains(&named), "{refused}");
            assert!(refused.message().len() < 300, "an error goes in a header: {}", refused.message().len());
        }
    }

    #[test]
    fn an_image_that_says_code_must_hold_a_digest() {
        let registered = |image: &str| {
            let task = crate::views::tests::task("t", serde_json::json!({}));
            let made = crate::views::tests::flow("f", &[task], serde_json::json!({"image": image}));
            flow(&serde_json::to_string(made.ir()).unwrap())
        };
        let digest = "0123456789abcdef".repeat(4);
        let code = format!("code:sha256:{digest}");
        for image in [&*code, "local", "none", "", "sha256:0", "code", "registry/code:1", &format!("x{code}")] {
            assert_eq!(registered(image).unwrap().ir().image, image);
        }
        let short = &digest[1..];
        for image in [
            "code:",
            "code:sha256:",
            "code:latest",
            &format!("code:{digest}"),
            &format!("code:sha512:{digest}"),
            &format!("code:sha256:{short}"),
            &format!("code:sha256:{digest}0"),
            &format!("code:sha256:{}", digest.to_uppercase()),
            &format!("code:sha256:g{short}"),
            &format!("code:sha256:{short}\n"),
            &format!("code:sha256:../{}", &digest[3..]),
            &format!("code:{}", "x".repeat(100_000)),
        ] {
            let refused = registered(image).unwrap_err();
            assert_eq!(refused.code(), tonic::Code::InvalidArgument);
            assert!(refused.message().contains("`code:sha256:` and 64 lower-case hex digits"), "{refused}");
            assert!(refused.message().len() < 300, "an error goes in a header: {}", refused.message().len());
        }
    }

    fn result(outcome: Option<proto::result::Outcome>) -> from_agent::Message {
        let token = proto::Token { run: 1, task: 2, attempt: 3, nonce: 4 };
        from_agent::Message::Result(proto::Result { token: Some(token), outcome })
    }

    fn success(outputs: Vec<proto::Data>) -> Option<proto::result::Outcome> {
        Some(proto::result::Outcome::Success(proto::Success { outputs }))
    }

    fn inline(name: &str, json: &str) -> proto::Data {
        proto::Data { name: name.into(), value: Some(proto::data::Value::InlineJson(json.into())) }
    }

    fn outcome(message: from_agent::Message) -> Outcome {
        match input("agent", message) {
            Ok(Input::Result { outcome, .. }) => outcome,
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_result_that_cannot_be_used_counts_as_a_failure() {
        let ok = outcome(result(success(vec![inline("a", "1"), inline("b", r#"{"x": [1]}"#)])));
        assert!(matches!(ok, Outcome::Success { ref outputs } if outputs.len() == 2), "{ok:?}");
        for bad in [
            success(vec![inline("a", "1"), inline("a", "2")]),
            success(vec![inline("a", "not json")]),
            success(vec![inline("", "1")]),
            success(vec![proto::Data { name: "a".into(), value: None }]),
            success((0..=MOST_OUTPUTS).map(|n| inline(&n.to_string(), "1")).collect()),
            success(vec![inline("a", &format!("\"{}\"", "x".repeat(MOST_RESULT_BYTES)))]),
            None,
        ] {
            let failed = outcome(result(bad.clone()));
            assert!(matches!(failed, Outcome::Failure { retry: true, infra: false, .. }), "{bad:?}: {failed:?}");
        }
        let no_token = from_agent::Message::Result(proto::Result { token: None, outcome: None });
        assert!(input("agent", no_token).is_err());
        let wide = proto::Token { run: 1, task: 70_000, attempt: 1, nonce: 1 };
        let renew = proto::Renew { token: Some(wide), seq: 1 };
        assert!(input("agent", from_agent::Message::Renew(renew)).is_err());
    }

    #[test]
    fn a_failure_keeps_its_cause_and_at_most_a_thousand_bytes_of_its_reason() {
        let failure = |infra, reason: &str| {
            let failure = proto::Failure { retry: false, infra, reason: reason.into() };
            outcome(result(Some(proto::result::Outcome::Failure(failure))))
        };
        let reason = |outcome: Outcome| match outcome {
            Outcome::Failure { reason, .. } => reason,
            other => panic!("{other:?}"),
        };
        let infra = failure(true, "its agent restarted under it");
        assert_eq!(
            infra,
            Outcome::Failure { retry: false, infra: true, reason: "its agent restarted under it".into() }
        );
        assert_eq!(failure(false, ""), Outcome::Failure { retry: false, infra: false, reason: String::new() });
        assert_eq!(reason(failure(false, &"a".repeat(MOST_REASON_BYTES))).len(), MOST_REASON_BYTES);
        assert_eq!(reason(failure(false, &"a".repeat(5000))).len(), MOST_REASON_BYTES);
        // `é` takes two bytes: 999 of them end a whole character, the 1,000th would split one.
        let cut_short = reason(failure(false, &format!("a{}", "é".repeat(1000))));
        assert_eq!((cut_short.len(), cut_short.chars().last()), (MOST_REASON_BYTES - 1, Some('é')));
    }

    #[test]
    fn what_the_journal_would_refuse_is_kept_out() {
        assert!(check_name("key", "manual__1").is_ok());
        assert!(check_name("key", "").is_err() && check_name("key", "a\0").is_err());
        assert!(check_name("key", &"k".repeat(LONGEST_NAME + 1)).is_err());
        assert!(params("").is_ok_and(|p| p.is_object()));
        assert!(params("[1]").is_err() && params("{").is_err());
        assert!(params(&format!(r#"{{"a": "{}"}}"#, "x".repeat(MOST_PARAMS_BYTES))).is_err());
        let cycle = flow(&ir_with_cycle()).unwrap_err();
        assert!(cycle.message().contains("cycle"), "{cycle}");
        assert!(flow("{}").is_err());
        // What an agent could not store is refused when the version is put.
        let mut ir: serde_json::Value = serde_json::from_str(&ir_with_cycle()).unwrap();
        ir["tasks"][1]["after"] = serde_json::json!([]);
        assert!(flow(&ir.to_string()).is_ok());
        ir["tasks"][0]["outputs"] = serde_json::json!([{"name": "..", "type": {}, "inline": false}]);
        let unstorable = flow(&ir.to_string()).unwrap_err();
        assert!(unstorable.message().contains("no storage key segment"), "{unstorable}");
        // Every run and every task that reads a parameter gets a copy of its default: together they are bounded
        // like the params of a trigger.
        ir["tasks"][0]["outputs"] = serde_json::json!([]);
        // Counted as the JSON text of what a run gets: `{"a":"…","b":"…"}` is 15 bytes around the two strings.
        let (a, b) = ("x".repeat(MOST_PARAMS_BYTES / 2), "x".repeat(MOST_PARAMS_BYTES / 2 - 15));
        ir["params"] = serde_json::json!({"a": {"type": {}, "default": a}, "b": {"type": {}, "default": b}});
        assert!(flow(&ir.to_string()).is_ok(), "defaults of {MOST_PARAMS_BYTES} bytes together");
        let refused = "invalid IR: the parameters' defaults are larger than 65536 bytes";
        ir["params"]["c"] = serde_json::json!({"type": {}, "default": 1});
        let large = flow(&ir.to_string()).err().map(|refused| refused.message().to_owned());
        assert_eq!(large.as_deref(), Some(refused));
        // Names count: many long names with small defaults are as large for a run.
        let names = (0..700).map(|n| (format!("{n:0>100}"), serde_json::json!({"type": {}, "default": 1})));
        ir["params"] = Json::Object(names.collect());
        let long_names = flow(&ir.to_string()).err().map(|refused| refused.message().to_owned());
        assert_eq!(long_names.as_deref(), Some(refused));
    }

    #[test]
    fn an_up_cannot_ask_for_more_than_a_batch_holds() {
        let up = |capacity: u32, attempts: usize| {
            let attempt = |nonce| proto::Attempt {
                token: Some(proto::Token { run: 1, task: 0, attempt: 1, nonce }),
                phase: proto::Phase::Running.into(),
            };
            let attempts = (0..attempts as u64).map(attempt).collect();
            from_agent::Message::Up(proto::Up {
                agent: "a".into(),
                pool: "p".into(),
                capacity,
                attempts,
                ..Default::default()
            })
        };
        // Full, with results still to settle: it must be let back in after a reconnect.
        assert!(input("a", up(MOST_CAPACITY, MOST_CAPACITY as usize + 1)).is_ok());
        assert!(input("a", up(MOST_CAPACITY, MOST_ATTEMPTS)).is_ok());
        assert!(input("a", up(MOST_CAPACITY + 1, 0)).is_err());
        assert!(input("a", up(1, MOST_ATTEMPTS + 1)).is_err());
    }

    #[test]
    fn what_an_agent_says_of_its_build_reaches_the_core_and_is_bounded() {
        let build = |protocol, features: Vec<String>| {
            let up = proto::Up { agent: "a".into(), pool: "p".into(), protocol, features, ..Default::default() };
            match input("a", from_agent::Message::Up(up)) {
                Ok(Input::AgentUp { build, .. }) => Ok(build),
                Ok(other) => panic!("{other:?}"),
                Err(reason) => Err(reason),
            }
        };
        assert_eq!(build(0, vec![]), Ok(Build::default()), "one from before it said anything");
        let said = build(2, vec!["teleport".into(), "code".into(), "code".into()]).unwrap();
        assert_eq!((said.protocol, said.features), (2, ["code".to_owned(), "teleport".to_owned()].into()));
        let names = |count: usize| (0..count).map(|n| format!("feature-{n}")).collect::<Vec<_>>();
        assert!(build(2, names(MOST_FEATURES)).is_ok());
        assert!(build(2, names(MOST_FEATURES + 1)).is_err());
        assert!(build(2, vec!["f".repeat(LONGEST_NAME + 1)]).is_err() && build(2, vec![String::new()]).is_err());
    }

    /// An agent learns where the attempt's outputs go, what it must answer and which code it is of.
    #[test]
    fn an_assignment_carries_the_namespace_the_image_and_the_declared_outputs() {
        let declared =
            |name: &str, inline| ostro_core::ir::OutputIr { name: name.into(), ty: serde_json::json!({}), inline };
        let work = Work {
            namespace: "n".into(),
            flow: "f".into(),
            version: "v".into(),
            image: "code:sha256:0".into(),
            task: "t".into(),
            kind: Kind::Python,
            entrypoint: "m:f".into(),
            inputs: vec![],
            params: Json::Object(Default::default()),
            partition: None,
            attempt: 1,
            idempotency_key: "k".into(),
            lease_ms: 1000,
            timeout_ms: None,
            outputs: vec![declared("return", true), declared("table", false)],
        };
        let token = Token { run: 1, task: 0, attempt: 1, nonce: 1 };
        let (_, message) = to_agent(1, Effect::Assign { agent: "a".into(), token, work: Box::new(work) });
        let Some(to_agent::Message::Assign(proto::Assign { work: Some(work), .. })) = message.message else {
            panic!("{message:?}")
        };
        let outputs = vec![
            proto::Declared { name: "return".into(), inline: true },
            proto::Declared { name: "table".into(), inline: false },
        ];
        assert_eq!((&*work.namespace, &*work.image, work.outputs), ("n", "code:sha256:0", outputs));
    }

    fn ir_with_cycle() -> String {
        let task = |id: &str, after: &str| {
            serde_json::json!({"id": id, "kind": "python", "entrypoint": "m:f", "code_hash": "h", "inputs": [],
                "after": [after], "outputs": [], "retry": {"max_attempts": 1, "delay_ms": 0, "backoff": 1.0,
                "max_delay_ms": 0}, "timeout_ms": null, "lease_ms": 1000, "limits": [], "resources": {},
                "mode": "warm"})
        };
        serde_json::json!({"format": ostro_core::ir::FORMAT, "id": "f", "namespace": "n", "version": "v",
            "image": "i", "pool": "p", "params": {}, "schedule": null, "catch_up": "none", "max_active_runs": 1,
            "max_active_tasks": 1, "tasks": [task("a", "b"), task("b", "a")]})
        .to_string()
    }
}
