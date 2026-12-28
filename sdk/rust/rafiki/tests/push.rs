// SPDX-License-Identifier: Apache-2.0
//! The push notification verbs against an in-process daemon stub: each is a
//! one-line forward, so this pins the procedure names.

use std::sync::{Arc, Mutex};

use http::{Request, Response};
use hyper::body::Incoming;
use rafiki::{pb, Client};

mod common;
use common::*;

#[tokio::test]
async fn push_verbs_address_their_procedures() {
    let seen: Arc<Mutex<Vec<String>>> = Arc::default();
    let paths = seen.clone();
    let stub: Stub = Arc::new(move |req: Request<Incoming>| {
        paths
            .lock()
            .expect("lock")
            .push(req.uri().path().to_string());
        Box::pin(async move { Ok(with_epoch(Response::new(full(Vec::<u8>::new())))) })
    });
    let client = Client::new(&serve(stub).await, None).expect("a client");

    client
        .get_push_setup(&pb::GetPushSetupRequest {})
        .await
        .expect("get_push_setup");
    client
        .put_push_device(&pb::PutPushDeviceRequest::default())
        .await
        .expect("put_push_device");
    client
        .list_push_devices(&pb::ListPushDevicesRequest {})
        .await
        .expect("list_push_devices");
    client
        .delete_push_device(&pb::DeletePushDeviceRequest::default())
        .await
        .expect("delete_push_device");
    client
        .test_push(&pb::TestPushRequest::default())
        .await
        .expect("test_push");
    client
        .report_activity(&pb::ReportActivityRequest { active: true })
        .await
        .expect("report_activity");
    client
        .see_notice(&pb::SeeNoticeRequest::default())
        .await
        .expect("see_notice");
    drop(
        client
            .watch_notices(
                &pb::WatchNoticesRequest::default(),
                std::time::Duration::from_secs(45),
            )
            .await,
    );

    let want: Vec<String> = [
        "GetPushSetup",
        "PutPushDevice",
        "ListPushDevices",
        "DeletePushDevice",
        "TestPush",
        "ReportActivity",
        "SeeNotice",
        "WatchNotices",
    ]
    .iter()
    .map(|name| format!("/rafiki.v1.Control/{name}"))
    .collect();
    assert_eq!(want, *seen.lock().expect("lock"));
}
