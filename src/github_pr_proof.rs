//! Validation of explicit local operation evidence. GitHub snapshots are data,
//! never commands; partial pages, ambiguous operation response or altered
//! timeline/edit history cannot acknowledge an intake revision.
use crate::github_intake::PrOperationReceipt;
use anyhow::{bail, Context, Result};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::HashSet;

const MAX_PAGES: usize = 100;
const MAX_NODES: usize = 10_000;

fn time(value: &Value) -> Result<DateTime<Utc>> {
    Ok(DateTime::parse_from_rfc3339(value.as_str().context("missing proof timestamp")?)?
        .with_timezone(&Utc))
}
fn same_time(a: &Value, b: &Value) -> Result<bool> { Ok(time(a)? == time(b)?) }
fn valid_sha(v: &str) -> bool { v.len()==40 && v.bytes().all(|b| b.is_ascii_hexdigit()) }
fn nullable_body(v:&Value) -> Option<&str> {
    match v { Value::String(s)=>Some(s),Value::Null=>Some(""),_=>None }
}

struct Snapshot {
    captured_at: DateTime<Utc>,
    // HTTP Date from the last page completing the snapshot, and maximum
    // Date from all pages. These are server-clock bounds, not local time.
    final_server_at: DateTime<Utc>,
    max_server_at: DateTime<Utc>,
    metadata: Value,
    timeline: Vec<Value>,
    edits: Vec<Value>,
}

fn read_pages(
    pages: &Value, connection:&str, repo:&str, number:i64, pr_id:&str,
    updated:&Value, head:&str, post:bool,
) -> Result<(Value,Vec<Value>,DateTime<Utc>,DateTime<Utc>)> {
    let pages=pages.as_array().context("missing GraphQL proof pages")?;
    if pages.is_empty() || pages.len()>MAX_PAGES { bail!("invalid GraphQL page count"); }
    let mut metadata=None;
    let mut cursor=Value::Null;
    let mut cursors=HashSet::new();
    let mut ids=HashSet::new();
    let mut total=None;
    let mut nodes_out=Vec::new();
    let mut last_server=None;
    let mut max_server:Option<DateTime<Utc>>=None;
    for (index,page) in pages.iter().enumerate() {
        if page.get("after")!=Some(&cursor) { bail!("GraphQL proof has a cursor gap"); }
        let server_at=time(&page["server_at"])?;
        last_server=Some(server_at);
        max_server=Some(max_server.map_or(server_at,|old|old.max(server_at)));
        let updated_at=time(updated)?;
        if server_at<updated_at || (post && server_at.timestamp()<=updated_at.timestamp()) {
            bail!("GraphQL proof server clock has not passed the observed revision second");
        }
        let pr=&page["pr"];
        if pr["id"].as_str()!=Some(pr_id) || pr["number"].as_i64()!=Some(number)
            || !pr["repository"]["nameWithOwner"].as_str().is_some_and(|r|r.eq_ignore_ascii_case(repo))
            || pr["headRefOid"].as_str()!=Some(head) || !same_time(&pr["updatedAt"], updated)?
            || pr.get("lastEditedAt").is_none()
        { bail!("GraphQL proof metadata differs from REST snapshot"); }
        if !pr["lastEditedAt"].is_null() { time(&pr["lastEditedAt"])?; }
        let meta=serde_json::json!({"id":pr["id"],"number":pr["number"],"repository":pr["repository"],
            "updatedAt":pr["updatedAt"],"lastEditedAt":pr["lastEditedAt"],"headRefOid":pr["headRefOid"]});
        if metadata.as_ref().is_some_and(|old|old!=&meta) { bail!("GraphQL metadata changed during pagination"); }
        metadata=Some(meta);
        let conn=&pr[connection];
        let count=conn["totalCount"].as_u64().context("missing GraphQL totalCount")? as usize;
        if count>MAX_NODES || total.is_some_and(|old|old!=count) { bail!("GraphQL totalCount changed or exceeds bound"); }
        total=Some(count);
        let rows=conn["nodes"].as_array().context("missing GraphQL nodes")?;
        for row in rows {
            let id=row["id"].as_str().filter(|id|!id.is_empty()).context("unreadable GraphQL node ID")?;
            if !ids.insert(id.to_owned()) { bail!("duplicate GraphQL node ID"); }
            if connection=="timelineItems" && row["__typename"].as_str().filter(|v|!v.is_empty()).is_none() {
                bail!("unreadable timeline event type");
            }
            if connection=="userContentEdits" {
                for key in ["editedAt","createdAt","updatedAt"] { time(&row[key])?; }
                if row.get("deletedAt").is_none() || row.get("diff").is_none() { bail!("incomplete content edit node"); }
                if !row["deletedAt"].is_null() { time(&row["deletedAt"])?; }
            }
            nodes_out.push(row.clone());
        }
        let next=conn["pageInfo"]["hasNextPage"].as_bool().context("missing GraphQL pageInfo")?;
        if next!=(index+1<pages.len()) { bail!("GraphQL page chain incomplete"); }
        let end=conn["pageInfo"].get("endCursor").context("missing GraphQL endCursor")?;
        if !rows.is_empty() && end.as_str().is_none_or(str::is_empty) {bail!("missing GraphQL page end cursor");}
        if next {
            let value=end.as_str().filter(|s|!s.is_empty()).context("missing GraphQL continuation cursor")?;
            if rows.is_empty() || !cursors.insert(value.to_owned()) { bail!("empty or repeated GraphQL continuation"); }
        }
        cursor=end.clone();
    }
    if total!=Some(nodes_out.len()) { bail!("GraphQL proof does not contain every node"); }
    Ok((metadata.context("missing GraphQL metadata")?, nodes_out,
        last_server.context("missing final GraphQL server Date")?,
        max_server.context("missing GraphQL server Date")?))
}

fn snapshot(value:&Value, repo:&str,number:i64,pr_id:&str,updated:&Value,head:&str,post:bool)->Result<Snapshot> {
    let (timeline_meta,timeline,_,timeline_max)=read_pages(&value["timeline_pages"],"timelineItems",repo,number,pr_id,updated,head,post)?;
    let (edit_meta,edits,final_server_at,edit_max)=read_pages(&value["edit_pages"],"userContentEdits",repo,number,pr_id,updated,head,post)?;
    if timeline_meta!=edit_meta { bail!("GraphQL edit and timeline metadata disagree"); }
    Ok(Snapshot{captured_at:time(&value["captured_at"])?,final_server_at,
        max_server_at:timeline_max.max(edit_max),metadata:timeline_meta,timeline,edits})
}

fn metadata_fields_match(a:&Value,b:&Value)->Result<()> {
    for value in [a,b] {
        if !value["labels"].is_array() || !value["assignees"].is_array() || !value["locked"].is_boolean()
            || !(value["milestone"].is_null() || value["milestone"].is_object()) {
            bail!("PR metadata has an invalid type");
        }
    }
    for key in ["labels","assignees","milestone","locked"] {
        if a.get(key).is_none() || b.get(key).is_none() || a[key]!=b[key] { bail!("PR metadata differs or is unavailable: {key}"); }
    }
    if a["active_lock_reason"]!=b["active_lock_reason"] {bail!("PR lock reason changed");}
    Ok(())
}

fn validate_operation_response(r:&PrOperationReceipt, proof:&Value)->Result<()> {
    let operation=&proof["operation"];
    let response=&operation["response"];
    let p=&r.pull;
    match (r.operation.as_str(),operation["kind"].as_str()) {
        ("create",Some("api_create"))=>{
            // The response must come from the successful mutation, not a later GET.
            for key in ["number","node_id","html_url","title","state","created_at","updated_at","closed_at","merged_at","draft"] {
                if response.get(key).is_none() || response[key]!=p[key] { bail!("create mutation response differs: {key}"); }
            }
            if response.get("body").and_then(nullable_body)!=Some(r.expected.body.as_str())
                || response["head"]["sha"]!=p["head"]["sha"] || response["head"]["ref"]!=p["head"]["ref"]
                || response["head"]["repo"]["full_name"]!=p["head"]["repo"]["full_name"]
                || response["base"]["ref"]!=p["base"]["ref"] || response["base"]["repo"]["full_name"]!=p["base"]["repo"]["full_name"]
                || response["user"]["id"]!=p["user"]["id"]
                || response["merged"].as_bool()!=Some(false) { bail!("create mutation response does not prove this PR"); }
            metadata_fields_match(response,p)?;
        }
        ("merge",Some("api_merge"))=>{
            if response["merged"].as_bool()!=Some(true) || response["sha"].as_str()!=r.merge_sha.as_deref()
                || response["message"].as_str()!=Some("Pull Request successfully merged") {
                bail!("merge mutation response does not prove this commit");
            }
        }
        ("merge",Some("cas_push"))=>{
            let old=response["old_base_sha"].as_str().filter(|s|valid_sha(s)).context("missing push base SHA")?;
            let new=response["new_base_sha"].as_str().filter(|s|valid_sha(s)).context("missing push new SHA")?;
            let dest=format!("refs/heads/{}",r.expected.base_ref);
            if Some(new)!=r.merge_sha.as_deref() || new!=r.expected.head_sha || old==new || response["ref"].as_str()!=Some(dest.as_str()) {
                bail!("push does not prove the expected merge update");
            }
            // git push --porcelain fast-forward: space, source:destination,
            // summary old..new. Reject already-up-to-date, force, any other ref.
            let output=response["porcelain"].as_str().context("missing push porcelain response")?;
            let changed:Vec<_>=output.lines().filter(|line|line.contains('\t')).collect();
            if changed.len()!=1 { bail!("ambiguous push ref update"); }
            let fields:Vec<_>=changed[0].split('\t').collect();
            if fields.len()!=3 || fields[0]!=" " || fields[1]!=format!("{new}:{dest}") {
                bail!("push was not an exact changed fast-forward ref");
            }
            let (from,to)=fields[2].split_once("..").context("missing push old/new summary")?;
            if from.len()<7 || to.len()<7 || !old.starts_with(from) || !new.starts_with(to) {
                bail!("push response SHA range differs from expected update");
            }
        }
        _=>bail!("operation has no causal successful mutation proof"),
    }
    Ok(())
}

pub(crate) fn is_cas(r:&PrOperationReceipt)->bool{
    r.operation=="merge" && r.proof.as_ref().is_some_and(|p|p["operation"]["kind"]=="cas_push")
}

/// For direct pushes only, GitHub asynchronously recognizes the merged PR.
/// The trusted push itself must have changed the exact ref; use a final
/// pre-push REST server Date and the first complete after snapshot's Date,
/// never a guessed time grace. All five lifecycle/event times must fit.
fn validate_cas_window(r:&PrOperationReceipt,proof:&Value,before:&Snapshot,after:&Snapshot,confirmed:&Snapshot,prior:&Value,merged:&Value,closed:&Value)->Result<()>{
    let anchor=&proof["operation"]["response"]["before_push"];
    let lower=time(&anchor["server_at"])?;
    let pre=&anchor["pull"];
    let p=&r.pull;
    for key in ["number","node_id","html_url","title","created_at","updated_at"] {
        if pre.get(key).is_none() || pre[key]!=prior[key] {bail!("pre-push REST identity or revision changed: {key}");}
    }
    if pre["number"]!=p["number"] || pre["node_id"]!=p["node_id"]
        || pre["state"]!="open" || pre["merged"].as_bool()!=Some(false)
        || pre.get("closed_at").is_none() || pre.get("merged_at").is_none()
        || !pre["closed_at"].is_null() || !pre["merged_at"].is_null()
        || pre["draft"].as_bool()!=Some(r.expected.draft)
        || pre.get("body").and_then(nullable_body)!=Some(r.expected.body.as_str())
        || pre["user"]["id"]!=prior["user"]["id"] || pre["user"]["login"]!=prior["user"]["login"]
        || pre["head"]["sha"]!=p["head"]["sha"] || pre["head"]["ref"]!=p["head"]["ref"]
        || pre["head"]["repo"]["full_name"]!=p["head"]["repo"]["full_name"]
        || pre["base"]["ref"]!=p["base"]["ref"] || pre["base"]["repo"]["full_name"]!=p["base"]["repo"]["full_name"]
        || pre["issue_url"]!=p["issue_url"] {
        bail!("pre-push REST snapshot does not prove the open PR identity");
    }
    metadata_fields_match(pre,prior)?;
    let upper=after.final_server_at;
    if lower<before.max_server_at || upper<after.max_server_at || confirmed.final_server_at<confirmed.max_server_at
        || confirmed.final_server_at<upper || upper<lower || upper-lower>chrono::Duration::seconds(120) {
        bail!("CAS server Date proof has invalid bounds");
    }
    for value in [&p["merged_at"],&p["closed_at"],&p["updated_at"],&merged["createdAt"],&closed["createdAt"]] {
        let event=time(value)?;
        if event<lower || event>upper {
            bail!("CAS lifecycle event is outside first complete server-Date window");
        }
    }
    let merged_at=time(&p["merged_at"])?;
    let closed_at=time(&p["closed_at"])?;
    let updated_at=time(&p["updated_at"])?;
    let merged_event_at=time(&merged["createdAt"])?;
    let closed_event_at=time(&closed["createdAt"])?;
    if updated_at!=merged_at.max(closed_at).max(merged_event_at).max(closed_event_at) {
        bail!("CAS updated_at contains an unexplained revision after lifecycle events");
    }
    if closed_event_at<merged_event_at {
        bail!("CAS closure event precedes merge event");
    }
    if time(&r.issue["pull_request"]["merged_at"])?!=merged_at {
        bail!("CAS issue and pull merge timestamps disagree");
    }
    Ok(())
}

pub(crate) fn validate(repo:&str,number:i64,r:&PrOperationReceipt)->Result<()> {
    let proof=r.proof.as_ref().context("operation has no complete timeline proof")?;
    let p=&r.pull;
    let i=&r.issue;
    if !p["head"]["repo"]["full_name"].as_str().is_some_and(|name|name.eq_ignore_ascii_case(repo)) {
        bail!("PR head repository is not the expected local repository");
    }
    let id=p["node_id"].as_str().filter(|v|!v.is_empty()).context("missing PR node ID")?;
    let cas=is_cas(r);
    let start=DateTime::parse_from_rfc3339(&r.started_at)?.with_timezone(&Utc);
    let finish=DateTime::parse_from_rfc3339(&r.finished_at)?.with_timezone(&Utc);
    let after=snapshot(&proof["after"],repo,number,id,&i["updated_at"],&r.expected.head_sha,true)?;
    let confirmed=snapshot(&proof["confirmed_after"],repo,number,id,&i["updated_at"],&r.expected.head_sha,true)?;
    if confirmed.captured_at<after.captured_at || confirmed.metadata!=after.metadata
        || confirmed.timeline!=after.timeline || confirmed.edits!=after.edits {
        bail!("post-operation confirmation differs from first proof");
    }
    // Repeat REST readback as well. Compare exact fields used by normalization
    // and lifecycle checks; volatile API-only mergeability is not receipt evidence.
    for (first,second) in [(i,&proof["confirmed_issue"]),(p,&proof["confirmed_pull"])] {
        for key in ["id","node_id","number","title","state","html_url","created_at","updated_at","closed_at","draft","labels","assignees","milestone","locked","active_lock_reason","state_reason","pull_request","merged","merged_at","merge_commit_sha"] {
            if first.get(key)!=second.get(key) { bail!("post-operation REST confirmation differs: {key}"); }
        }
        if first.get("body").and_then(nullable_body).is_none()
            || first.get("body").and_then(nullable_body)!=second.get("body").and_then(nullable_body)
            || first["user"]["id"]!=second["user"]["id"] || first["user"]["login"]!=second["user"]["login"] {
            bail!("post-operation REST body or author changed");
        }
    }
    for key in ["head","base"] {
        for field in ["sha","ref"] {
            if proof["confirmed_pull"][key][field]!=p[key][field] {bail!("post-operation REST head/base changed");}
        }
        if proof["confirmed_pull"][key]["repo"]["full_name"]!=p[key]["repo"]["full_name"] {
            bail!("post-operation REST head/base repository changed");
        }
    }
    if after.captured_at<finish { bail!("post-operation snapshot was captured too early"); }
    // Page chains are separately bounded by caller and file size; do not accept
    // an arbitrarily late historical snapshot as operation evidence.
    if (confirmed.captured_at-finish).num_seconds()>120 { bail!("post-operation proof was captured too late"); }
    if cas {
        let observation_started=time(&proof["observation_started_at"])?;
        if observation_started<finish || after.captured_at<observation_started
            || confirmed.captured_at-observation_started>chrono::Duration::seconds(20) {
            bail!("CAS complete proof exceeded 20-second post-promotion observation budget");
        }
    }
    metadata_fields_match(p,i)?;
    validate_operation_response(r,proof)?;
    match r.operation.as_str() {
        "create"=>{
            if proof.get("before")!=Some(&Value::Null) || !after.edits.is_empty() || !after.metadata["lastEditedAt"].is_null() {
                bail!("create has an unexpected prior snapshot or content edit");
            }
            if i["labels"]!=serde_json::json!([]) || i["assignees"]!=serde_json::json!([])
                || !i["milestone"].is_null() || i["locked"]!=false { bail!("created PR has unexpected metadata"); }
            let expected=&r.expected.commit_oids;
            if expected.is_empty() || !expected.iter().any(|v|v==&r.expected.head_sha)
                || expected.iter().any(|s|!valid_sha(s)) || expected.iter().collect::<HashSet<_>>().len()!=expected.len()
                || after.timeline.len()!=expected.len()
                || after.timeline.iter().zip(expected).any(|(n,sha)|n["__typename"]!="PullRequestCommit" || n["commit"]["oid"].as_str()!=Some(sha.as_str())) {
                bail!("unexpected initial PR timeline");
            }
        }
        "merge"=>{
            let prior=r.before_issue.as_ref().context("missing pre-merge issue")?;
            let before=snapshot(&proof["before"],repo,number,id,&prior["updated_at"],&r.expected.head_sha,false)?;
            if before.captured_at>start || (start-before.captured_at).num_seconds()>120 {
                bail!("pre-operation proof is outside the operation frame");
            }
            metadata_fields_match(prior,i)?;
            if before.timeline.iter().any(|n|n["__typename"]!="PullRequestCommit" || !n["commit"]["oid"].as_str().is_some_and(valid_sha)) {
                bail!("pre-merge timeline contains mutable or unsupported event history");
            }
            if !before.edits.is_empty() || !before.metadata["lastEditedAt"].is_null()
                || before.edits!=after.edits || before.metadata["lastEditedAt"]!=after.metadata["lastEditedAt"] {
                bail!("PR content edit history changed during local operation");
            }
            if after.timeline.len()!=before.timeline.len()+2 || !after.timeline.starts_with(&before.timeline) {
                bail!("unexpected PR timeline changes during local operation");
            }
            let extra=&after.timeline[before.timeline.len()..];
            if cas {
                let merged=extra.iter().find(|n|n["__typename"]=="MergedEvent").context("CAS timeline missing exact merge")?;
                let closed=extra.iter().find(|n|n["__typename"]=="ClosedEvent").context("CAS timeline missing exact closure")?;
                // The prefix/length check above and these two distinct types
                // require exactly one of each, in either order; extras refused.
                if merged["commit"]["oid"].as_str()!=r.merge_sha.as_deref(){bail!("CAS merge event SHA differs");}
                validate_cas_window(r,proof,&before,&after,&confirmed,prior,merged,closed)?;
            } else if extra[0]["__typename"]!="MergedEvent" || extra[1]["__typename"]!="ClosedEvent"
                || extra[0]["commit"]["oid"].as_str()!=r.merge_sha.as_deref()
                || !same_time(&extra[0]["createdAt"],&p["merged_at"])?
                || !same_time(&extra[1]["createdAt"],&p["merged_at"])? {
                bail!("timeline does not contain exact merge and closure");
            }
        }
        _=>bail!("unknown operation"),
    }
    Ok(())
}
