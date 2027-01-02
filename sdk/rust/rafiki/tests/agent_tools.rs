// SPDX-License-Identifier: Apache-2.0
//! A fundi agent's tool selection on the Rust SDK: the set_settings wire
//! fields and the list_agent_tools verb, against an in-process daemon stub on
//! 127.0.0.1:0. Everything is offline.

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use http::{Request, Response};
use http_body_util::BodyExt;
use hyper::body::Incoming;
use prost::Message as _;
use rafiki::{pb, Client};

mod common;
use common::*;

type Seen = Arc<Mutex<Vec<(String, Vec<u8>)>>>;

fn recording_empty_stub(seen: Seen) -> Stub {
    Arc::new(move |req: Request<Incoming>| {
        let seen = seen.clone();
        Box::pin(async move {
            let path = req.uri().path().to_string();
            let body = req
                .into_body()
                .collect()
                .await
                .expect("the request body")
                .to_bytes()
                .to_vec();
            seen.lock().expect("lock").push((path, body));
            Ok(with_epoch(Response::new(full(Bytes::new()))))
        })
    })
}

fn recording_stub(seen: Seen, reply: impl Fn() -> Vec<u8> + Send + Sync + 'static) -> Stub {
    let reply = Arc::new(reply);
    Arc::new(move |req: Request<Incoming>| {
        let seen = seen.clone();
        let reply = reply.clone();
        Box::pin(async move {
            let path = req.uri().path().to_string();
            let body = req
                .into_body()
                .collect()
                .await
                .expect("the request body")
                .to_bytes()
                .to_vec();
            seen.lock().expect("lock").push((path, body));
            Ok(with_epoch(Response::new(full(reply()))))
        })
    })
}

/// The three agent tool fields, written out rather than looped so the test
/// names each one where it fails.
fn without_agent_tools(child_id: &str, notify: Option<&str>) -> pb::SetSettingsRequest {
    pb::SetSettingsRequest {
        child_id: child_id.to_string(),
        notify: notify.map(str::to_string),
        ..Default::default()
    }
}

#[tokio::test]
async fn set_settings_agent_tool_fields_keep_their_tri_state() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_empty_stub(seen.clone());
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    client
        .set_settings(&without_agent_tools("c_1", Some("result")))
        .await
        .expect("set_settings without agent tools");
    client
        .set_settings(&pb::SetSettingsRequest {
            child_id: "c_1".to_string(),
            tools: Some(pb::StringList { items: Vec::new() }),
            mcp_servers: Some(pb::StringList { items: Vec::new() }),
            skills: Some(pb::StringList { items: Vec::new() }),
            ..Default::default()
        })
        .await
        .expect("set_settings with explicit empty agent tools");
    client
        .set_settings(&pb::SetSettingsRequest {
            child_id: "c_1".to_string(),
            tools: Some(pb::StringList {
                items: vec!["all".to_string(), "bash".to_string()],
            }),
            mcp_servers: Some(pb::StringList {
                items: vec!["linear".to_string(), "docs/search".to_string()],
            }),
            skills: Some(pb::StringList {
                items: vec!["all".to_string()],
            }),
            ..Default::default()
        })
        .await
        .expect("set_settings with a selection");

    let seen = seen.lock().expect("lock");
    let requests: Vec<pb::SetSettingsRequest> = seen
        .iter()
        .filter(|(path, _)| path.ends_with("/SetSettings"))
        .map(|(_, body)| {
            pb::SetSettingsRequest::decode(body.as_slice()).expect("a SetSettingsRequest")
        })
        .collect();
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0].tools, None, "absent stays absent");
    assert_eq!(requests[0].mcp_servers, None, "absent stays absent");
    assert_eq!(requests[0].skills, None, "absent stays absent");
    assert_eq!(
        requests[1].tools,
        Some(pb::StringList { items: Vec::new() }),
        "an explicit empty set stays a present empty message"
    );
    assert_eq!(
        requests[1].mcp_servers,
        Some(pb::StringList { items: Vec::new() })
    );
    assert_eq!(
        requests[1].skills,
        Some(pb::StringList { items: Vec::new() })
    );
    assert_eq!(
        requests[2].tools,
        Some(pb::StringList {
            items: vec!["all".to_string(), "bash".to_string()]
        })
    );
    assert_eq!(
        requests[2].mcp_servers,
        Some(pb::StringList {
            items: vec!["linear".to_string(), "docs/search".to_string()]
        })
    );
    assert_eq!(
        requests[2].skills,
        Some(pb::StringList {
            items: vec!["all".to_string()]
        })
    );
}

#[tokio::test]
async fn list_agent_tools_sends_child_id_and_refresh() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::ListAgentToolsResponse {
            tools: vec![pb::AgentTool {
                name: "bash".to_string(),
                description: "Run a shell command.".to_string(),
                bytes: 120,
                active: true,
            }],
            servers: vec![pb::AgentMcpServer {
                name: "linear".to_string(),
                listed: true,
                error: String::new(),
                listed_at: None,
                tools: vec![pb::AgentTool {
                    name: "create_issue".to_string(),
                    description: String::new(),
                    bytes: 42,
                    active: true,
                }],
                active: true,
            }],
            skills: vec![pb::AgentSkill {
                name: "review".to_string(),
                description: "Review a change.".to_string(),
                active: false,
            }],
            chosen_tools: Some(pb::StringList {
                items: vec!["bash".to_string()],
            }),
            chosen_mcp_servers: Some(pb::StringList { items: Vec::new() }),
            chosen_skills: Some(pb::StringList {
                items: vec!["all".to_string()],
            }),
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let out = client
        .list_agent_tools(&pb::ListAgentToolsRequest {
            child_id: "c_1".to_string(),
            refresh: true,
        })
        .await
        .expect("list_agent_tools");
    assert_eq!(out.tools.len(), 1);
    assert_eq!(out.tools[0].name, "bash");
    assert_eq!(out.tools[0].bytes, 120);
    assert!(out.tools[0].active);
    assert_eq!(out.servers[0].name, "linear");
    assert!(out.servers[0].listed);
    assert_eq!(out.servers[0].tools[0].name, "create_issue");
    assert_eq!(out.skills[0].name, "review");
    assert!(!out.skills[0].active);
    assert_eq!(
        out.chosen_tools.as_ref().expect("chosen tools").items,
        vec!["bash".to_string()]
    );
    assert!(out
        .chosen_mcp_servers
        .as_ref()
        .expect("chosen servers")
        .items
        .is_empty());
    assert_eq!(
        out.chosen_skills.as_ref().expect("chosen skills").items,
        vec!["all".to_string()]
    );

    let seen = seen.lock().expect("lock");
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/ListAgentTools");
    let request = pb::ListAgentToolsRequest::decode(body.as_slice()).expect("a request");
    assert_eq!(request.child_id, "c_1");
    assert!(request.refresh);
}

#[tokio::test]
async fn list_agent_tools_sends_a_plain_read_without_refresh() {
    let seen: Seen = Arc::new(Mutex::new(Vec::new()));
    let stub = recording_stub(seen.clone(), || {
        pb::ListAgentToolsResponse {
            tools: Vec::new(),
            servers: Vec::new(),
            skills: Vec::new(),
            chosen_tools: None,
            chosen_mcp_servers: None,
            chosen_skills: None,
        }
        .encode_to_vec()
    });
    let url = serve(stub).await;
    let client = Client::new(&url, None).expect("a client");

    let out = client
        .list_agent_tools(&pb::ListAgentToolsRequest {
            child_id: "c_2".to_string(),
            refresh: false,
        })
        .await
        .expect("list_agent_tools");
    assert!(out.tools.is_empty());
    assert!(out.chosen_tools.is_none());

    let seen = seen.lock().expect("lock");
    let (path, body) = &seen[0];
    assert_eq!(path, "/rafiki.v1.Control/ListAgentTools");
    let request = pb::ListAgentToolsRequest::decode(body.as_slice()).expect("a request");
    assert_eq!(request.child_id, "c_2");
    assert!(!request.refresh);
}
