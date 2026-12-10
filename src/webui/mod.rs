//! The HTTP API the webui consumes.
//!
//! It is intentionally a leaf: no channel, engine or session mutation lives here.
//! Every route reads the same SQLite the gateway writes, plus a bearer token
//! check; the only writes are the media ledger's own housekeeping (delete one
//! entry, prune stale ones), which touches nothing the gateway reads. Off unless \`[webui].enabled\`.

pub mod handlers;
pub mod media;
pub mod stickers;
pub mod ticket_api;
pub mod views;

use std::{path::PathBuf, sync::Arc};

use anyhow::{Context, Result, bail};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{any, get, post},
};
use serde_json::json;
use tower_http::services::ServeDir;

use crate::{
    access::AccessStore, config::webui::WebuiConfig, database::Database, media::MediaStore,
};

#[derive(Clone)]
pub struct AppState {
    pub db: Arc<Database>,
    pub media: Arc<MediaStore>,
    /// The live gate. Editing a rule republishes this snapshot, so the new
    /// policy applies to the next inbound event without a restart.
    pub access: Arc<AccessStore>,
    pub token: String,
}

#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub error: &'static str,
    pub message: String,
}

impl ApiError {
    pub fn not_found(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::NOT_FOUND,
            error: "not_found",
            message: message.into(),
        }
    }

    pub fn bad_request(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            error: "bad_request",
            message: message.into(),
        }
    }

    /// The change conflicts with the current state, e.g. deleting a rule the
    /// config file declares.
    pub fn conflict(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::CONFLICT,
            error: "conflict",
            message: message.into(),
        }
    }

    pub fn internal(error: anyhow::Error) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            error: "internal",
            message: error.to_string(),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            self.status,
            Json(json!({ "error": self.error, "message": self.message })),
        )
            .into_response()
    }
}

/// Build the app without binding a port; tests drive it with \`oneshot\`.
pub fn router(
    db: Arc<Database>,
    media: Arc<MediaStore>,
    access: Arc<AccessStore>,
    token: impl Into<String>,
) -> Router {
    let state = AppState {
        db,
        media,
        access,
        token: token.into(),
    };

    Router::new()
        .route("/api/health", get(handlers::health))
        .route("/api/overview", get(handlers::overview))
        .route("/api/events", get(handlers::events))
        .route("/api/reply-decisions", get(handlers::reply_decisions))
        .route("/api/reply-evaluations", get(handlers::reply_evaluations))
        .route("/api/chats", get(handlers::chats))
        .route(
            "/api/ledger/rebuild",
            axum::routing::post(handlers::rebuild_ledger),
        )
        .route("/api/chats/{id}", get(handlers::chat_detail))
        .route("/api/scopes", get(handlers::scopes))
        .route("/api/scopes/union", post(handlers::set_union))
        .route(
            "/api/scopes/union/{chat_id}",
            axum::routing::delete(handlers::clear_union),
        )
        .route("/api/scopes/merge", post(handlers::merge_scopes))
        .route(
            "/api/scopes/alias/{from}",
            axum::routing::delete(handlers::unmerge_scopes),
        )
        .route(
            "/api/scopes/audience/{scope}",
            get(handlers::scope_audience),
        )
        .route("/api/access", get(handlers::access))
        .route("/api/access/rules", post(handlers::add_access_rule))
        .route(
            "/api/access/rules/{id}",
            axum::routing::delete(handlers::delete_access_rule),
        )
        .route("/api/persons", get(handlers::persons))
        .route("/api/persons/claim", post(handlers::claim_person))
        .route("/api/persons/unlink", post(handlers::unlink_person))
        .route("/api/persons/{id}", get(handlers::person_detail))
        .route("/api/memory/scopes", get(handlers::memory_scopes))
        .route("/api/memory/segments", get(handlers::memory_segments))
        .route("/api/memory/segments/{id}", get(handlers::memory_segment))
        .route(
            "/api/identities/unclaimed",
            get(handlers::unclaimed_identities),
        )
        .route("/api/threads", get(handlers::threads))
        .route("/api/threads/{id}", get(handlers::thread_detail))
        .route("/api/sessions", get(handlers::sessions))
        .route("/api/sessions/{key}", get(handlers::session_detail))
        .route(
            "/api/sessions/{key}/turns/{idx}/trajectory",
            get(handlers::trajectory),
        )
        .route("/api/workers", get(handlers::workers))
        .route("/api/jobs", get(handlers::jobs))
        .route("/api/crons", get(handlers::crons))
        .route("/api/crons/{id}/runs", get(handlers::cron_runs))
        .route("/api/reports", get(handlers::reports))
        .route("/api/ticket/flow", get(ticket_api::flow))
        .route(
            "/api/ticket/conversations/{id}",
            get(ticket_api::conversation_detail),
        )
        .route("/api/ticket/threads", get(ticket_api::threads))
        .route("/api/ticket/workers", get(ticket_api::workers))
        .route("/api/ticket/tickets", get(ticket_api::tickets))
        .route("/api/ticket/tickets/{id}", get(ticket_api::ticket_detail))
        .route("/api/ticket/router", get(ticket_api::router))
        .route("/api/ticket/bursts", get(ticket_api::bursts))
        .route("/api/ticket/outbox/dead", get(ticket_api::dead_outbox))
        .route(
            "/api/ticket/outbox/dead/{id}/requeue",
            post(ticket_api::requeue_outbox),
        )
        .route(
            "/api/ticket/outbox/dead/requeue",
            post(ticket_api::requeue_all_outbox),
        )
        .route("/api/media", get(media::list))
        .route("/api/media/prune", axum::routing::post(media::prune))
        .route("/api/media/{id}", axum::routing::delete(media::delete))
        .route("/api/stickers", get(stickers::list))
        .route("/api/stickers/queue", get(stickers::queue))
        .route(
            "/api/stickers/prune-missing",
            axum::routing::post(stickers::prune_missing),
        )
        .route(
            "/api/stickers/{id}",
            axum::routing::post(stickers::set_emotion).delete(stickers::delete),
        )
        .route("/api/stickers/{id}/bytes", get(stickers::bytes))
        .route(
            "/api/stickers/{id}/describe",
            axum::routing::post(stickers::describe),
        )
        .route("/api/stickers/sets", get(stickers::sets))
        .route(
            "/api/stickers/sets/{set_name}/import",
            axum::routing::post(stickers::retry_set),
        )
        .route(
            "/api/stickers/sets/{set_name}/describe",
            axum::routing::post(stickers::describe_set),
        )
        .route("/media/{id}", get(media::file))
        .route("/api/{*rest}", any(api_not_found))
        .layer(middleware::from_fn_with_state(state.clone(), auth))
        .with_state(state)
}

/// The API plus, when `assets` is set, the built webui on the same port.
///
/// The SPA is static: no token is needed to load it, and every data request it
/// makes still goes through the API's bearer check.
pub fn app(
    db: Arc<Database>,
    media: Arc<MediaStore>,
    access: Arc<AccessStore>,
    token: impl Into<String>,
    assets: Option<PathBuf>,
) -> Router {
    let api = router(db, media, access, token);
    match assets {
        Some(dir) => api.fallback_service(ServeDir::new(dir)),
        None => api,
    }
}

async fn api_not_found() -> ApiError {
    ApiError::not_found("no such api route")
}

/// Serve until the process is asked to stop.
pub async fn serve(
    db: Arc<Database>,
    media: Arc<MediaStore>,
    access: Arc<AccessStore>,
    config: &WebuiConfig,
) -> Result<()> {
    let token = config
        .token
        .clone()
        .context("webui.token is required when webui.enabled")?;
    let listener = tokio::net::TcpListener::bind(&config.bind)
        .await
        .with_context(|| format!("bind webui at {}", config.bind))?;
    let app = match config.assets.clone() {
        Some(dir) => {
            if !dir.is_dir() {
                bail!(
                    "webui.assets `{}` is not a directory (build the webui first: pnpm build)",
                    dir.display()
                );
            }
            app(db, media, access, token, Some(dir))
        }
        None => app(db, media, access, token, None),
    };

    if config.assets.is_some() {
        eprintln!(
            "webui: serving the app and the api on http://{}",
            config.bind
        );
    } else {
        eprintln!("webui: listening on http://{}", config.bind);
    }

    axum::serve(listener, app).await.context("webui server")
}

async fn auth(
    State(state): State<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    if request.uri().path() == "/api/health" {
        return Ok(next.run(request).await);
    }

    let header_token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim);
    let query_token = request.uri().query().and_then(|query| {
        query.split('&').find_map(|pair| {
            let (key, value) = pair.split_once('=')?;
            (key == "token").then_some(value)
        })
    });

    if header_token == Some(state.token.as_str()) || query_token == Some(state.token.as_str()) {
        Ok(next.run(request).await)
    } else {
        Err(ApiError {
            status: StatusCode::UNAUTHORIZED,
            error: "unauthorized",
            message: "missing or invalid bearer token".to_string(),
        })
    }
}

#[cfg(test)]
mod tests {
    use axum::{
        body::Body,
        http::{Request, StatusCode, header},
    };
    use tower::ServiceExt;

    use super::*;

    async fn app() -> Router {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        )
    }

    fn media_store() -> Arc<MediaStore> {
        Arc::new(
            MediaStore::new(crate::workspace::temp_base("webui-media")).expect("temp media store"),
        )
    }

    async fn body_json(response: axum::response::Response) -> serde_json::Value {
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        serde_json::from_slice(&bytes).expect("json body")
    }

    async fn post_json(app: Router, uri: &str, body: &'static str) -> axum::response::Response {
        app.oneshot(
            Request::builder()
                .method("POST")
                .uri(uri)
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body))
                .unwrap(),
        )
        .await
        .unwrap()
    }

    async fn get_json(app: Router, uri: &str) -> (StatusCode, serde_json::Value) {
        let response = app
            .oneshot(
                Request::builder()
                    .uri(uri)
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        (status, body_json(response).await)
    }

    #[tokio::test]
    async fn the_ticket_console_is_read_only_and_empty_by_default() {
        let app = app().await;

        let (status, flow) = get_json(app.clone(), "/api/ticket/flow").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(flow["counts"]["conversations"], 0);
        assert_eq!(flow["conversations"], serde_json::json!([]));
        assert_eq!(flow["tickets"], serde_json::json!([]));
        assert_eq!(flow["router"], serde_json::json!([]));

        let (status, threads) = get_json(app.clone(), "/api/ticket/threads").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(threads["threads"], serde_json::json!([]));

        let (status, tickets) = get_json(app.clone(), "/api/ticket/tickets").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(tickets["tickets"], serde_json::json!([]));

        let (status, router) = get_json(app.clone(), "/api/ticket/router").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(router["scopes"], serde_json::json!([]));

        let (status, bursts) = get_json(app.clone(), "/api/ticket/bursts").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(bursts["count"], 0);
        assert_eq!(bursts["windows"], serde_json::json!([]));
        assert_eq!(bursts["stats"]["open_windows"], 0);
        assert_eq!(bursts["stats"]["due_windows"], 0);

        let (status, missing) = get_json(app.clone(), "/api/ticket/conversations/nope").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(missing["error"], "not_found");

        let (status, missing) = get_json(app, "/api/ticket/tickets/nope").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(missing["error"], "not_found");
    }

    #[tokio::test]
    async fn the_burst_console_shows_open_windows_with_their_events() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::database::bursts::BurstSettings;
        use crate::database::events::AppendOutcome;
        use crate::event::{ActorRef, Event, EventOrigin};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "在吗",
        );
        if let EventOrigin::Platform(platform) = &mut event.origin {
            platform.envelope.sender_name = Some("阿伟".to_string());
        }
        let AppendOutcome::Appended(id) = db.append_event(&event).await.expect("append") else {
            panic!("the event should be new");
        };
        let now = crate::event::Timestamp::now().as_millis();
        db.append_to_burst(
            &event,
            id,
            "chat:-100",
            true,
            &BurstSettings::default(),
            now,
        )
        .await
        .expect("burst");

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );
        let (status, body) = get_json(app, "/api/ticket/bursts").await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["count"], 1);
        assert_eq!(body["stats"]["open_windows"], 1);
        assert_eq!(body["stats"]["open_events"], 1);
        assert_eq!(body["windows"][0]["event_count"], 1);
        assert_eq!(body["windows"][0]["state"], "waiting");
        assert_eq!(body["windows"][0]["has_addressed"], true);
        assert_eq!(body["windows"][0]["events"][0]["text"], "在吗");
        assert_eq!(body["windows"][0]["events"][0]["sender"], "阿伟");
        assert_eq!(body["windows"][0]["events"][0]["addressed"], true);
    }

    #[tokio::test]
    async fn the_api_lists_cron_jobs_and_their_runs() {
        use crate::database::crons::{CronJob, CronOutcome};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        db.create_cron(&CronJob {
            id: "c1".to_string(),
            scope: "chat:qq:group:1".to_string(),
            kind: "shell".to_string(),
            command: Some("df -h".to_string()),
            script_path: None,
            interpreter: None,
            workdir: None,
            prompt: None,
            brief: None,
            name: Some("看磁盘".to_string()),
            origin_thread: None,
            created_by: "agent:main:router".to_string(),
            schedule: "0 9 * * *".to_string(),
            timezone: "Asia/Shanghai".to_string(),
            notify: "on_failure".to_string(),
            next_run_at: 1_000,
            last_run_at: None,
            last_result: None,
            fail_count: 0,
            enabled: true,
            created_at: 1,
            recurrence: "cron".to_string(),
            run_at: None,
            every_secs: None,
            max_runs: None,
            runs: 0,
        })
        .await
        .expect("create cron");
        db.claim_cron_run("c1", 1_000, 900).await.expect("claim");
        db.finish_cron_run(
            "c1",
            1_000,
            "done",
            CronOutcome {
                exit_code: Some(0),
                output: Some("ok"),
                worker_id: None,
                thread_id: None,
                event_id: None,
            },
            1_100,
        )
        .await
        .expect("finish");
        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let (status, jobs) = get_json(app.clone(), "/api/crons").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(jobs["total"], 1);
        assert_eq!(jobs["crons"][0]["id"], "c1");
        assert_eq!(jobs["crons"][0]["what"], "df -h");
        assert_eq!(jobs["crons"][0]["label"], "看磁盘");
        assert_eq!(jobs["crons"][0]["enabled"], true);

        let (status, runs) = get_json(app.clone(), "/api/crons/c1/runs").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(runs["total"], 1);
        assert_eq!(runs["runs"][0]["status"], "done");
        assert_eq!(runs["runs"][0]["exit_code"], 0);

        let (status, missing) = get_json(app, "/api/crons/nope/runs").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(missing["message"], "no such cron job: nope");
    }

    #[tokio::test]
    async fn the_api_shows_the_names_a_ref_was_seen_under() {
        use crate::{channel::Channel, event::ActorRef, identity::ObservedIdentity};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        for name in ["小明", "阿明"] {
            db.observe_identity(&ObservedIdentity {
                reference: ActorRef::new("member_a"),
                channel: Channel::QQ,
                account_id: "default".to_string(),
                platform_id: "qq-1".to_string(),
                name: Some(name.to_string()),
                chat_scope: Some("group-1".to_string()),
            })
            .await
            .expect("observe");
        }
        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let (status, unclaimed) = get_json(app.clone(), "/api/identities/unclaimed").await;
        assert_eq!(status, StatusCode::OK);
        let names = unclaimed["identities"][0]["names"]
            .as_array()
            .expect("names")
            .iter()
            .map(|entry| entry["name"].as_str().expect("name").to_string())
            .collect::<Vec<_>>();
        assert_eq!(names, vec!["阿明".to_string(), "小明".to_string()]);

        let response = post_json(
            app.clone(),
            "/api/persons/claim",
            r#"{"refs":["member_a"],"display_name":"阿明"}"#,
        )
        .await;
        let body = body_json(response).await;
        let id = body["person"]["id"]
            .as_str()
            .expect("person id")
            .to_string();

        let (status, detail) = get_json(app.clone(), &format!("/api/persons/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(
            detail["identities"][0]["names"]
                .as_array()
                .expect("names")
                .len(),
            2
        );
    }

    #[tokio::test]
    async fn claiming_a_person_moves_their_private_chat_at_once() {
        use crate::{channel::Channel, database::events::AppendOutcome};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let event = crate::event::Event::platform_text(
            crate::channel::DeliveryTarget::direct(Channel::Telegram, "default", "42"),
            crate::event::ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let chat = crate::thread::ChatDescriptor::from_event(&event).expect("chat");
        let own = chat.id.as_str().to_string();
        db.observe_chat(&chat).await.expect("chat ledger");
        db.observe_membership(&chat.id, &crate::event::ActorRef::new("member_a"), None)
            .await
            .expect("membership");
        let AppendOutcome::Appended(id) = db.append_event(&event).await.expect("append") else {
            panic!("the event should be new");
        };
        db.set_event_scope(id, &format!("chat:{own}"))
            .await
            .expect("scope snapshot");
        db.record_chat_scope(&own, &format!("chat:{own}"), "chat")
            .await
            .expect("chat scope");

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );
        let response = post_json(
            app.clone(),
            "/api/persons/claim",
            r#"{"refs":["member_a"],"display_name":"Ali"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["merged"]["chats"], 1);
        assert_eq!(body["merged"]["events"], 1);

        let id = body["person"]["id"].as_str().expect("person id");
        let (status, scopes) = get_json(app.clone(), "/api/scopes").await;
        assert_eq!(status, StatusCode::OK);
        let scope = scopes["scopes"][0]["scope"].as_str().expect("scope");
        assert_eq!(scope, format!("dm:{id}"));
        assert_eq!(scopes["scopes"][0]["events"], 1);
    }

    #[tokio::test]
    async fn merging_two_people_moves_every_private_chat() {
        use crate::{
            channel::{Channel, DeliveryTarget},
            database::events::AppendOutcome,
            event::ActorRef,
        };

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let chats = [
            (Channel::Telegram, "68", "member_a1"),
            (Channel::QQ, "69", "member_a2"),
            (Channel::Telegram, "70", "member_b1"),
            (Channel::QQ, "71", "member_b2"),
        ];
        let mut chat_ids = Vec::new();
        for (channel, target, reference) in chats {
            let event = crate::event::Event::platform_text(
                DeliveryTarget::direct(channel, "default", target),
                ActorRef::new(reference),
                format!("msg-{target}"),
                "hi",
            );
            let chat = crate::thread::ChatDescriptor::from_event(&event).expect("chat");
            let own = chat.id.as_str().to_string();
            db.observe_chat(&chat).await.expect("chat ledger");
            db.observe_membership(&chat.id, &ActorRef::new(reference), None)
                .await
                .expect("membership");
            let AppendOutcome::Appended(id) = db.append_event(&event).await.expect("append") else {
                panic!("the event should be new");
            };
            let scope = format!("chat:{own}");
            db.set_event_scope(id, &scope)
                .await
                .expect("scope snapshot");
            db.record_chat_scope(&own, &scope, "chat")
                .await
                .expect("chat scope");
            chat_ids.push(own);
        }

        let app = router(
            db.clone(),
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );
        for refs in [
            r#"{"refs":["member_a1","member_a2"],"display_name":"Alice"}"#,
            r#"{"refs":["member_b1","member_b2"],"display_name":"Bob"}"#,
        ] {
            let response = post_json(app.clone(), "/api/persons/claim", refs).await;
            assert_eq!(response.status(), StatusCode::OK);
        }

        let response = post_json(
            app,
            "/api/persons/claim",
            r#"{"refs":["member_a1","member_b1"],"display_name":"Alice"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        // Alice's two chats already sit in dm:Alice; Bob's two move now.
        assert_eq!(body["merged"]["chats"], 2, "{body}");
        assert_eq!(body["merged"]["events"], 2, "{body}");
        assert_eq!(
            body["person"]["refs"].as_array().expect("refs").len(),
            4,
            "{body}"
        );
        let id = body["person"]["id"].as_str().expect("person id");
        for chat_id in chat_ids {
            let scope = db
                .chat_scope(&chat_id)
                .await
                .expect("chat scope")
                .expect("scope");
            assert_eq!(scope.scope, format!("dm:{id}"), "{chat_id}");
        }
    }

    #[tokio::test]
    async fn the_memory_api_lists_scopes_segments_and_a_segments_events() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::database::events::AppendOutcome;
        use crate::database::memory::{NewSegment, STATUS_OK};
        use crate::event::{ActorRef, Event};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "we shipped v4",
        );
        let AppendOutcome::Appended(event_id) = db.append_event(&event).await.expect("append")
        else {
            panic!("the event should be new");
        };
        db.set_event_scope(event_id, "chat:-100")
            .await
            .expect("scope");
        let segment = db
            .record_segment(NewSegment {
                scope: "chat:-100",
                event_lo: event_id.0 as i64,
                event_hi: event_id.0 as i64,
                digest: r#"{"summary":"shipped v4","decisions":["ship"],"open_loops":[],"people":[],"cues":["v4"]}"#,
                model: "scripted",
                prompt_ver: "seg-v1",
                status: STATUS_OK,
                search: "shipped v4",
            })
            .await
            .expect("segment");
        db.record_person_facts(
            segment,
            &[("member_a".to_string(), "writes rust".to_string())],
        )
        .await
        .expect("facts");

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let (status, scopes) = get_json(app.clone(), "/api/memory/scopes").await;
        assert_eq!(status, StatusCode::OK);
        let row = scopes["scopes"]
            .as_array()
            .expect("scopes")
            .iter()
            .find(|row| row["scope"] == "chat:-100")
            .expect("scope row");
        assert_eq!(row["segments"], 1, "{row}");
        assert_eq!(row["pending"], 0, "{row}");

        let (status, list) = get_json(app.clone(), "/api/memory/segments?scope=chat:-100").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["segments"][0]["summary"], "shipped v4", "{list}");
        assert_eq!(list["segments"][0]["status"], "ok", "{list}");

        let (status, detail) =
            get_json(app.clone(), &format!("/api/memory/segments/{segment}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["events"][0]["text"], "we shipped v4", "{detail}");
        assert_eq!(detail["facts"][0]["fact"], "writes rust", "{detail}");
        assert_eq!(
            detail["segment"]["handle"],
            format!("s{segment}"),
            "{detail}"
        );
    }

    #[tokio::test]
    async fn person_detail_reads_the_facts_of_every_claimed_ref() {
        use crate::event::ActorRef;

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let id = db
            .claim(
                &[ActorRef::new("member_a"), ActorRef::new("member_b")],
                Some("Alice".to_string()),
                false,
            )
            .await
            .expect("claim");
        db.record_person_facts(1, &[("member_a".to_string(), "writes rust".to_string())])
            .await
            .expect("fact a");
        db.record_person_facts(
            2,
            &[("member_b".to_string(), "lives in Shanghai".to_string())],
        )
        .await
        .expect("fact b");

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );
        let (status, detail) = get_json(app, &format!("/api/persons/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["facts"].as_array().expect("facts").len(), 2);
    }
    #[tokio::test]
    async fn the_persons_api_claims_lists_and_unlinks_refs() {
        use crate::{channel::Channel, event::ActorRef, identity::ObservedIdentity};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        db.observe_identity(&ObservedIdentity {
            reference: ActorRef::new("member_a"),
            channel: Channel::Telegram,
            account_id: "default".to_string(),
            platform_id: "1".to_string(),
            name: Some("alice_tg".to_string()),
            chat_scope: None,
        })
        .await
        .expect("observe");
        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let response = post_json(
            app.clone(),
            "/api/persons/claim",
            r#"{"refs":["member_a","member_b"],"display_name":"Alice","is_owner":true}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        let id = body["person"]["id"]
            .as_str()
            .expect("person id")
            .to_string();
        assert_eq!(body["person"]["display_name"], "Alice");
        assert_eq!(body["person"]["is_owner"], true);
        assert_eq!(body["person"]["refs"].as_array().expect("refs").len(), 2);

        let (status, listed) = get_json(app.clone(), "/api/persons").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listed["total"], 1);

        let (status, detail) = get_json(app.clone(), &format!("/api/persons/{id}")).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(detail["person"]["refs"].as_array().expect("refs").len(), 2);

        let (status, unclaimed) = get_json(app.clone(), "/api/identities/unclaimed").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(unclaimed["total"], 0);

        let response = post_json(app.clone(), "/api/persons/unlink", r#"{"ref":"member_b"}"#).await;
        assert_eq!(response.status(), StatusCode::OK);
        let (_, detail) = get_json(app.clone(), &format!("/api/persons/{id}")).await;
        assert_eq!(detail["person"]["refs"].as_array().expect("refs").len(), 1);

        let response = post_json(
            app.clone(),
            "/api/persons/unlink",
            r#"{"ref":"member_zzz"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = body_json(response).await;
        assert_eq!(body["message"], "ref member_zzz is not linked to a person");

        let response = post_json(app.clone(), "/api/persons/claim", r#"{"refs":[]}"#).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = body_json(response).await;
        assert_eq!(body["message"], "a claim needs at least one ref");
    }

    async fn delete_json(app: Router, uri: &str) -> axum::response::Response {
        app.oneshot(
            Request::builder()
                .method("DELETE")
                .uri(uri)
                .header(header::AUTHORIZATION, "Bearer secret-token")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn the_scopes_api_lists_chats_under_their_scope() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::database::events::AppendOutcome;
        use crate::event::{ActorRef, Event};
        use crate::thread::ChatDescriptor;

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "hi",
        );
        let chat = ChatDescriptor::from_event(&event).expect("chat");
        db.observe_chat(&chat).await.expect("observe");
        db.record_chat_scope(chat.id.as_str(), "work", "union")
            .await
            .expect("record scope");
        let AppendOutcome::Appended(id) = db.append_event(&event).await.expect("append") else {
            panic!("the event should be new");
        };
        db.set_event_scope(id, "work").await.expect("event scope");

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );
        let (status, body) = get_json(app, "/api/scopes").await;

        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["total"], 1);
        assert_eq!(body["scopes"][0]["scope"], "work");
        assert_eq!(body["scopes"][0]["rule"], "union");
        assert_eq!(body["scopes"][0]["events"], 1);
        assert_eq!(body["scopes"][0]["chats"][0]["chat_type"], "group");
        assert_eq!(body["scopes"][0]["chats"][0]["title"], "-100");
    }

    #[tokio::test]
    async fn the_ledger_api_rebuilds_what_the_events_already_hold() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{ActorRef, Event};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        for member in ["member_a", "member_b"] {
            let event = Event::platform_text(
                DeliveryTarget::group(Channel::Telegram, "default", "-100"),
                ActorRef::new(member),
                "1".to_string(),
                "hi",
            );
            db.append_event(&event).await.expect("append");
        }

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let response = post_json(app.clone(), "/api/ledger/rebuild", "{}").await;
        assert_eq!(response.status(), StatusCode::OK);
        let (status, body) = get_json(app, "/api/chats").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["total"], 1, "the events were folded into one chat");
        assert_eq!(body["chats"][0]["members"], 2);
    }

    #[tokio::test]
    async fn the_scope_api_unions_merges_and_previews_the_audience() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{ActorRef, Event};
        use crate::thread::ChatDescriptor;

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        for (target, member) in [("-100", "member_a"), ("-200", "member_b")] {
            let event = Event::platform_text(
                DeliveryTarget::group(Channel::Telegram, "default", target),
                ActorRef::new(member),
                "1".to_string(),
                "hi",
            );
            let chat = ChatDescriptor::from_event(&event).expect("chat");
            db.observe_chat(&chat).await.expect("observe");
            db.observe_membership(&chat.id, &ActorRef::new(member), Some("Alice"))
                .await
                .expect("membership");
        }

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let response = post_json(
            app.clone(),
            "/api/scopes/union",
            r#"{"chat_id":"telegram:group:default:-100","scope":"work"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = post_json(
            app.clone(),
            "/api/scopes/union",
            r#"{"chat_id":"telegram:group:default:-200","scope":"  "}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);

        let response = post_json(
            app.clone(),
            "/api/scopes/merge",
            r#"{"from":"dm:alice","into":"work"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);

        // The union shows up before the chat speaks again, and the merge shows
        // up as an alias rather than as a rewritten row.
        let (status, body) = get_json(app.clone(), "/api/scopes").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["scopes"][0]["scope"], "work");
        assert_eq!(body["scopes"][0]["rule"], "union");
        assert_eq!(
            body["scopes"][0]["chats"][0]["id"],
            "telegram:group:default:-100"
        );
        assert_eq!(body["aliases"][0]["from"], "dm:alice");
        assert_eq!(body["aliases"][0]["into"], "work");

        // The preview the operator sees before confirming a merge.
        let (status, body) = get_json(app.clone(), "/api/scopes/audience/work").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["chats"][0]["id"], "telegram:group:default:-100");
        assert_eq!(body["people"][0]["ref"], "member_a");
        assert_eq!(body["people"][0]["alias"], "Alice");

        let response = delete_json(app.clone(), "/api/scopes/alias/dm:alice").await;
        assert_eq!(response.status(), StatusCode::OK);
        let response = delete_json(app.clone(), "/api/scopes/alias/dm:alice").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let (_, body) = get_json(app.clone(), "/api/scopes").await;
        assert_eq!(body["aliases"].as_array().expect("aliases").len(), 0);

        let response = delete_json(
            app.clone(),
            "/api/scopes/union/telegram%3Agroup%3Adefault%3A-100",
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let response =
            delete_json(app, "/api/scopes/union/telegram%3Agroup%3Adefault%3A-100").await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn the_access_api_edits_the_live_gate() {
        use crate::access::AccessPolicy;

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let access = Arc::new(AccessStore::new(AccessPolicy::default()));
        let app = router(db.clone(), media_store(), access.clone(), "secret-token");

        let response = post_json(
            app.clone(),
            "/api/access/rules",
            r#"{"kind":"dm","subject":"telegram:123"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["rule"]["source"], "ui");
        let id = body["rule"]["id"].as_i64().expect("rule id");
        assert_eq!(access.policy().dm_allow, vec!["telegram:123".to_string()]);

        let response = post_json(
            app.clone(),
            "/api/access/rules",
            r#"{"kind":"dm","subject":"telegram:123"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let (_, listing) = get_json(app.clone(), "/api/access").await;
        assert_eq!(listing["rules"].as_array().expect("rules").len(), 1);
        assert_eq!(listing["policy"]["unlisted"]["addressed"], "ignore");

        // A cell is a row too: adding one moves the live gate at once.
        let response = post_json(
            app.clone(),
            "/api/access/rules",
            r#"{"kind":"waive_addressed","subject":"*","actor":"*"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let (_, listing) = get_json(app.clone(), "/api/access").await;
        assert_eq!(listing["policy"]["unlisted"]["addressed"], "allow");

        // `soft` is a cell value too, and the API round-trips it.
        let response = post_json(
            app.clone(),
            "/api/access/rules",
            r#"{"kind":"waive_unaddressed_soft","subject":"*","actor":"*"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let soft = body_json(response).await;
        let soft_id = soft["rule"]["id"].as_i64().expect("soft rule id");
        let (_, listing) = get_json(app.clone(), "/api/access").await;
        assert_eq!(listing["policy"]["unlisted"]["unaddressed"], "soft");
        let response = delete_json(app.clone(), &format!("/api/access/rules/{soft_id}")).await;
        assert_eq!(response.status(), StatusCode::OK);
        let (_, listing) = get_json(app.clone(), "/api/access").await;
        assert_eq!(listing["policy"]["unlisted"]["unaddressed"], "ignore");

        let response = post_json(
            app.clone(),
            "/api/access/rules",
            r#"{"kind":"deny","subject":"telegram:-100"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = body_json(response).await;
        assert_eq!(body["message"], "a deny rule needs an actor");

        let response = post_json(
            app.clone(),
            "/api/access/rules",
            r#"{"kind":"weird","subject":"telegram:1"}"#,
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = body_json(response).await;
        assert_eq!(body["message"], "unknown access rule kind `weird`");

        let response = delete_json(app.clone(), &format!("/api/access/rules/{id}")).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(access.policy().dm_allow.is_empty());

        let response = delete_json(app.clone(), &format!("/api/access/rules/{id}")).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let body = body_json(response).await;
        assert_eq!(body["message"], format!("access rule {id} not found"));

        // A row `[access]` declares shows up but cannot be deleted here.
        db.reconcile_access_rules(&AccessPolicy {
            dm_allow: vec!["telegram:777".to_string()],
            ..Default::default()
        })
        .await
        .expect("reconcile");
        let (_, listing) = get_json(app.clone(), "/api/access").await;
        let locked = listing["rules"]
            .as_array()
            .expect("rules")
            .iter()
            .find(|rule| rule["subject"] == "telegram:777")
            .expect("config rule");
        assert_eq!(locked["source"], "config");
        let locked_id = locked["id"].as_i64().expect("locked id");
        let response = delete_json(app.clone(), &format!("/api/access/rules/{locked_id}")).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let body = body_json(response).await;
        assert_eq!(
            body["message"],
            format!(
                "access rule {locked_id} comes from the config file; edit [access] and restart"
            )
        );
    }

    #[tokio::test]
    async fn jobs_api_lists_persisted_jobs() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        db.record_job_started("job-1", "agent:main:worker:w1", "cargo test", 1, "inst")
            .await
            .expect("record");
        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/jobs")
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["total"], 1);
        assert_eq!(body["jobs"][0]["id"], "job-1");
        assert_eq!(body["jobs"][0]["status"], "running");
    }

    async fn seeded_app() -> (Router, String) {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::database::events::AppendOutcome;
        use crate::database::workers::WorkerRecord;
        use crate::event::{ActorRef, Event, Timestamp};
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let target = DeliveryTarget::group(Channel::Telegram, "main", "dev");
        let event = Event::platform_text(
            target,
            ActorRef::new("member_1"),
            "u1".to_string(),
            "@bot 登录 502，看下根因",
        );
        let AppendOutcome::Appended(id) = db.append_event(&event).await.expect("append") else {
            panic!("first event must be appended");
        };
        let thread = db
            .ensure_thread(&event)
            .await
            .expect("thread")
            .expect("thread id");
        db.mark_event_route(id, "router").await.expect("route");
        db.create_worker(&WorkerRecord {
            id: "w1".to_string(),
            kind: "task".to_string(),
            thread_id: thread.as_str().to_string(),
            session_key: "agent:main:worker:w1".to_string(),
            role: "ops".to_string(),
            status: "running".to_string(),
            brief: "定位登录 502".to_string(),
            name: "定位 502".to_string(),
            trigger_event_id: None,
            scope: String::new(),
            last_active_at: 0,
            closed_at: None,
            resume_count: 0,
            close_reason: String::new(),
            owner_sender: String::new(),
            origin: "interactive".to_owned(),
            created_at: Timestamp::now().as_millis(),
            finished_at: None,
        })
        .await
        .expect("worker");
        db.subscribe(&thread, "w1", "task")
            .await
            .expect("subscribe");
        db.append_worker_report(
            "w1",
            &thread,
            "done",
            "CI is green",
            &["event:1".to_string()],
            Timestamp::now(),
        )
        .await
        .expect("report");
        db.finish_worker("w1", "done").await.expect("finish");

        (
            router(db, media_store(), Arc::new(AccessStore::default()), "t"),
            thread.as_str().to_string(),
        )
    }

    #[tokio::test]
    async fn reply_decisions_api_filters_by_thread() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        db.append_reply_decision(
            1,
            "thread-a",
            "name",
            "granted",
            true,
            Some(0.9),
            "asked the bot",
        )
        .await
        .expect("decision");
        db.append_reply_decision(
            2,
            "thread-b",
            "heuristic",
            "timeout",
            false,
            None,
            "timed out after 4000ms",
        )
        .await
        .expect("decision");
        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/reply-decisions?thread_id=thread-a")
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["total"], 1);
        assert_eq!(body["decisions"][0]["outcome"], "granted");
        assert_eq!(body["decisions"][0]["thread_id"], "thread-a");
        assert!(body["decisions"][0]["at"].as_str().unwrap().ends_with('Z'));
    }

    #[tokio::test]
    async fn reply_evaluations_api_filters_by_thread() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        db.append_reply_evaluation("thread-a", "在的", 0.8, "answered directly")
            .await
            .expect("evaluation");
        db.append_reply_evaluation("thread-b", "嗯", 0.2, "too short")
            .await
            .expect("evaluation");
        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/api/reply-evaluations?thread_id=thread-a")
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["total"], 1);
        assert_eq!(body["evaluations"][0]["thread_id"], "thread-a");
        assert_eq!(body["evaluations"][0]["score"], 0.8);
        assert!(
            body["evaluations"][0]["at"]
                .as_str()
                .unwrap()
                .ends_with('Z')
        );
    }

    #[tokio::test]
    async fn threads_aggregate_events_workers_and_reports() {
        let (app, thread_id) = seeded_app().await;
        let response = app
            .clone()
            .oneshot(get("/api/threads?token=t"))
            .await
            .expect("response");
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["total"], 1);
        let thread = &body["threads"][0];
        assert_eq!(thread["id"], thread_id);
        assert_eq!(thread["label"], "dev");
        assert_eq!(thread["event_count"], 1);
        assert_eq!(thread["worker_count"], 1);
        assert_eq!(thread["report_count"], 1);
        assert_eq!(thread["subscribers"][0]["key"], "w1");
        assert_eq!(thread["subscribers"][0]["kind"], "task");
    }

    #[tokio::test]
    async fn thread_detail_carries_workers_and_reports() {
        let (app, thread_id) = seeded_app().await;
        let response = app
            .oneshot(get(&format!("/api/threads/{thread_id}?token=t")))
            .await
            .expect("response");
        let status = response.status();
        let body = body_json(response).await;
        assert_eq!(status, StatusCode::OK, "body: {body}");
        assert_eq!(body["events"].as_array().expect("events").len(), 1);
        assert_eq!(body["workers"][0]["id"], "w1");
        assert_eq!(body["workers"][0]["status"], "done");
        assert!(body["workers"][0]["finished_at"].is_string());
        assert_eq!(body["reports"][0]["digest"], "CI is green");
        assert_eq!(body["reports"][0]["refs"][0], "event:1");
    }

    #[tokio::test]
    async fn events_filter_by_route() {
        let (app, _) = seeded_app().await;
        let router_events = app
            .clone()
            .oneshot(get("/api/events?route=router&token=t"))
            .await
            .expect("response");
        let body = body_json(router_events).await;
        assert_eq!(body["total"], 1);
        assert_eq!(body["events"][0]["route"], "router");
        assert!(
            body["events"][0]["text"]
                .as_str()
                .expect("text")
                .contains("502")
        );

        let direct_events = app
            .oneshot(get("/api/events?route=direct&token=t"))
            .await
            .expect("response");
        assert_eq!(body_json(direct_events).await["total"], 0);
    }

    #[tokio::test]
    async fn sessions_list_the_legacy_worker() {
        let (app, thread_id) = seeded_app().await;
        let response = app
            .clone()
            .oneshot(get("/api/sessions?token=t"))
            .await
            .expect("response");
        let body = body_json(response).await;
        assert_eq!(body["total"], 1);
        let sessions = body["sessions"].as_array().expect("sessions");
        let worker = sessions
            .iter()
            .find(|session| session["kind"] == "task")
            .expect("worker session");
        assert_eq!(worker["key"], "agent:main:worker:w1");
        assert_eq!(worker["label"], "定位 502");
        assert_eq!(worker["thread_id"], thread_id);
        assert_eq!(worker["status"], "idle");
        assert_eq!(worker["role"], "ops");
        assert_eq!(worker["template"], "worker_task.j2");
        assert!(!sessions.iter().any(|session| session["kind"] == "router"));

        let detail = app
            .oneshot(get("/api/sessions/agent%3Amain%3Aworker%3Aw1?token=t"))
            .await
            .expect("response");
        assert_eq!(detail.status(), StatusCode::OK);
        assert_eq!(
            body_json(detail).await["turns"]
                .as_array()
                .expect("turns")
                .len(),
            0
        );
    }

    #[tokio::test]
    async fn ticket_router_and_worker_sessions_are_visible() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{ActorRef, Event, EventId};
        use crate::ticket::{Worker, WorkerKind};

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let target = DeliveryTarget::group(Channel::Telegram, "main", "dev");
        let event = Event::platform_text(
            target,
            ActorRef::new("member_1"),
            "u1".to_string(),
            "@bot 看下登录 502",
        );
        db.record_ingested_event(&event, EventId(1), "chat:telegram:main:dev", true, false)
            .await
            .expect("ingest");
        db.save_worker(&Worker::new(
            "w-ticket",
            "chat:telegram:main:dev",
            WorkerKind::Task,
            "worker",
            "Ticket Worker",
            "agent:main:worker:w-ticket",
            10,
        ))
        .await
        .expect("worker");

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );
        let response = app
            .clone()
            .oneshot(get("/api/sessions?token=secret-token"))
            .await
            .expect("response");
        let body = body_json(response).await;
        assert_eq!(body["total"], 2, "{body}");
        let sessions = body["sessions"].as_array().expect("sessions");
        let router = sessions
            .iter()
            .find(|session| session["key"] == "agent:main:ticket_router:chat:telegram:main:dev")
            .expect("ticket router session");
        assert_eq!(router["kind"], "router");
        assert_eq!(router["label"], "Ticket Router · chat:telegram:main:dev");
        assert_eq!(router["template"], "ticket_router.j2");
        let worker = sessions
            .iter()
            .find(|session| session["key"] == "agent:main:worker:w-ticket")
            .expect("ticket worker session");
        assert_eq!(worker["kind"], "task");
        assert_eq!(worker["label"], "Ticket Worker");
        assert_eq!(worker["status"], "live");

        let workers = app
            .clone()
            .oneshot(get("/api/ticket/workers?token=secret-token"))
            .await
            .expect("response");
        assert_eq!(workers.status(), StatusCode::OK);
        let workers = body_json(workers).await;
        assert_eq!(workers["total"], 1);
        assert_eq!(workers["workers"][0]["id"], "w-ticket");
        assert_eq!(workers["workers"][0]["lifecycle"], "active");
        assert!(workers["workers"][0]["assignment"].is_null());

        let detail = app
            .oneshot(get(
                "/api/sessions/agent%3Amain%3Aworker%3Aw-ticket?token=secret-token",
            ))
            .await
            .expect("response");
        assert_eq!(detail.status(), StatusCode::OK);
        assert_eq!(
            body_json(detail).await["session"]["kind"],
            serde_json::json!("task")
        );
    }

    fn get(uri: &str) -> Request<Body> {
        Request::builder()
            .uri(uri)
            .body(Body::empty())
            .expect("request")
    }

    #[tokio::test]
    async fn health_is_public() {
        let response = app()
            .await
            .oneshot(get("/api/health"))
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(body_json(response).await, serde_json::json!({ "ok": true }));
    }

    #[tokio::test]
    async fn overview_requires_a_token() {
        let response = app()
            .await
            .oneshot(get("/api/overview"))
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            body_json(response).await,
            serde_json::json!({
                "error": "unauthorized",
                "message": "missing or invalid bearer token",
            })
        );
    }

    #[tokio::test]
    async fn overview_accepts_header_token() {
        let request = Request::builder()
            .uri("/api/overview")
            .header(header::AUTHORIZATION, "Bearer secret-token")
            .body(Body::empty())
            .expect("request");
        let response = app().await.oneshot(request).await.expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["counts"]["events"], 0);
        assert_eq!(body["counts"]["sessions"], 1);
        assert_eq!(body["router_batches"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn query_token_is_accepted() {
        let response = app()
            .await
            .oneshot(get("/api/events?token=secret-token"))
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            body_json(response).await,
            serde_json::json!({ "total": 0, "events": [] })
        );
    }

    #[tokio::test]
    async fn serves_over_tcp() {
        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("address");
        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "tcp-token",
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await });

        let body = reqwest::get(format!("http://{address}/api/health"))
            .await
            .expect("request")
            .text()
            .await
            .expect("body");
        assert_eq!(body, r#"{"ok":true}"#);
        server.abort();
    }

    #[tokio::test]
    async fn missing_trajectory_is_partial() {
        let response = app()
            .await
            .oneshot(get(
                "/api/sessions/agent%3Amain%3Arouter/turns/0/trajectory?token=secret-token",
            ))
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["partial"], true);
        assert_eq!(
            body["partial_reason"],
            "no prompt snapshot for this turn (it predates tracing)"
        );
        assert_eq!(body["calls"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn serves_the_built_spa_and_keeps_the_api_guarded() {
        let dir = std::env::temp_dir().join(format!("weftic-webui-assets-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("assets")).expect("assets dir");
        std::fs::write(
            dir.join("index.html"),
            "<!doctype html><title>spa shell</title>",
        )
        .expect("index");
        std::fs::write(dir.join("assets/app.js"), "console.log('app')").expect("asset");

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let app = super::app(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
            Some(dir),
        );

        let index = app.clone().oneshot(get("/")).await.expect("response");
        assert_eq!(index.status(), StatusCode::OK);
        assert_eq!(
            index
                .headers()
                .get(header::CONTENT_TYPE)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default(),
            "text/html"
        );

        let asset = app
            .clone()
            .oneshot(get("/assets/app.js"))
            .await
            .expect("response");
        assert_eq!(asset.status(), StatusCode::OK);
        let body = axum::body::to_bytes(asset.into_body(), usize::MAX)
            .await
            .expect("body");
        assert_eq!(&body[..], b"console.log('app')");

        let guarded = app
            .clone()
            .oneshot(get("/api/overview"))
            .await
            .expect("response");
        assert_eq!(guarded.status(), StatusCode::UNAUTHORIZED);

        let missing = app
            .oneshot(get("/api/nope?token=secret-token"))
            .await
            .expect("response");
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(body_json(missing).await["error"], "not_found");
    }

    #[tokio::test]
    async fn the_media_api_lists_serves_and_deletes_a_file() {
        use crate::database::media::SentMedia;

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let media = media_store();
        let path = media.root().join("out-1");
        std::fs::write(&path, b"hello").expect("write bytes");
        let path_text = path.display().to_string();
        db.record_media_sent(SentMedia {
            id: "out-1",
            thread_id: None,
            channel: "qq",
            file_name: "hello.txt",
            mime: Some("text/plain"),
            size: 5,
            path: &path_text,
        })
        .await
        .expect("record sent file");

        let app = router(db, media, Arc::new(AccessStore::default()), "secret-token");

        let listing = app
            .clone()
            .oneshot(get("/api/media?token=secret-token"))
            .await
            .expect("listing");
        assert_eq!(listing.status(), StatusCode::OK);
        let body = body_json(listing).await;
        assert_eq!(body["usage"]["files"], 1);
        assert_eq!(body["media"][0]["id"], "out-1");
        assert_eq!(body["media"][0]["url"], "/media/out-1");

        let file = app
            .clone()
            .oneshot(get("/media/out-1?token=secret-token"))
            .await
            .expect("file");
        assert_eq!(file.status(), StatusCode::OK);
        assert_eq!(file.headers()[header::CONTENT_TYPE], "text/plain");
        let bytes = axum::body::to_bytes(file.into_body(), usize::MAX)
            .await
            .expect("file body");
        assert_eq!(&bytes[..], b"hello");

        let deleted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri("/api/media/out-1?token=secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("delete");
        assert_eq!(deleted.status(), StatusCode::OK);
        assert_eq!(body_json(deleted).await["file_removed"], true);
        assert!(!path.exists(), "the bytes should be gone");

        let gone = app
            .oneshot(get("/media/out-1?token=secret-token"))
            .await
            .expect("missing file");
        assert_eq!(gone.status(), StatusCode::NOT_FOUND);
    }

    /// A ledger row can name a file that a copy emptied. The listing has to say
    /// so: the page would otherwise ask the browser for a picture that is not
    /// there and show an <img> alt instead of an explanation.
    #[tokio::test]
    async fn a_media_row_whose_file_holds_no_bytes_reads_as_missing() {
        use crate::database::media::SentMedia;

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let media = media_store();
        let path = media.root().join("out-empty");
        std::fs::write(&path, b"").expect("write an empty file");
        let path_text = path.display().to_string();
        db.record_media_sent(SentMedia {
            id: "out-empty",
            thread_id: None,
            channel: "qq",
            file_name: "photo.jpg",
            mime: Some("image/jpeg"),
            size: 0,
            path: &path_text,
        })
        .await
        .expect("record sent file");

        let app = router(db, media, Arc::new(AccessStore::default()), "secret-token");

        let (status, listing) = get_json(app.clone(), "/api/media").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listing["media"][0]["id"], "out-empty");
        assert_eq!(
            listing["media"][0]["missing"], true,
            "a file with a name and no bytes is not bytes the store has"
        );

        // And the bytes endpoint says so rather than answering 200 with nothing.
        let served = app
            .oneshot(
                Request::builder()
                    .uri("/media/out-empty?token=secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("bytes");
        assert_eq!(served.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            body_json(served).await["message"],
            "the bytes of `out-empty` are gone"
        );
    }

    #[tokio::test]
    async fn unknown_thread_is_404() {
        let response = app()
            .await
            .oneshot(get("/api/threads/nope?token=secret-token"))
            .await
            .expect("response");

        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(body_json(response).await["error"], "not_found");
    }

    #[tokio::test]
    async fn the_sticker_library_lists_buckets_and_takes_a_manual_one() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{
            ActorRef, Event, EventOrigin, Media, MediaForm, MediaHandle, Part, StickerOrigin,
        };

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_a"),
            "1".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("a platform event");
        };
        platform.parts.clear();
        platform.parts.push(Part::Sticker {
            media: Media::new(
                MediaHandle("file-id".to_string()),
                MediaHandle("unique-1".to_string()),
                Some("image/webp".to_string()),
            ),
            form: MediaForm::Animated,
            origin: StickerOrigin::Set,
            label: Some("Old memes".to_string()),
            emoji: Some("😅".to_string()),
        });
        crate::media::tag_event(&mut event);
        db.append_event(&event).await.expect("append");

        let app = router(
            db,
            media_store(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let (status, listing) = get_json(app.clone(), "/api/stickers").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listing["total"], 1);
        assert_eq!(listing["untagged"], 0);
        assert_eq!(listing["buckets"][0]["id"], "speechless");
        assert_eq!(listing["buckets"][0]["count"], 1);
        assert_eq!(listing["stickers"][0]["emotion"], "speechless");
        // The bytes were never fetched, so the row is listed as missing.
        assert_eq!(listing["stickers"][0]["missing"], true);
        let id = listing["stickers"][0]["id"].as_i64().expect("id");

        // The set the sticker came from has no ledger row yet, so it is waiting
        // for the importer; a manual retry just puts it back in that queue.
        let (status, sets) = get_json(app.clone(), "/api/stickers/sets").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(sets["pending"], json!(["Old memes"]));
        assert_eq!(sets["sets"].as_array().map(Vec::len), Some(0));

        let retried = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/stickers/sets/Old%20memes/import")
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("retry");
        assert_eq!(retried.status(), StatusCode::OK);

        let moved = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/stickers/{id}"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"emotion":"laugh"}"#))
                    .unwrap(),
            )
            .await
            .expect("move");
        assert_eq!(moved.status(), StatusCode::OK);

        let (status, listing) = get_json(app.clone(), "/api/stickers?emotion=laugh").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listing["stickers"].as_array().map(Vec::len), Some(1));
        assert_eq!(listing["stickers"][0]["emotion"], "laugh");
        // It got a free bucket from its emoji, but no description: the manual
        // queue lists it, and asking for a description simply marks the row.
        assert_eq!(listing["undescribed"], 1);
        let (status, queue) = get_json(app.clone(), "/api/stickers/queue?source=inbound").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(queue["total"], 1);
        assert_eq!(queue["stickers"][0]["requested"], false);

        let asked = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/stickers/{id}/describe"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("describe");
        assert_eq!(asked.status(), StatusCode::OK);
        let (_, queue) = get_json(app.clone(), "/api/stickers/queue").await;
        assert_eq!(queue["stickers"][0]["requested"], true);

        let asked_set = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/stickers/sets/Old%20memes/describe")
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("describe set");
        assert_eq!(asked_set.status(), StatusCode::OK);
        assert_eq!(body_json(asked_set).await["queued"], 1);

        let unknown = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/stickers/9999/describe")
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("unknown sticker");
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);

        let (bad, body) = get_json(app.clone(), "/api/stickers/queue?source=elsewhere").await;
        assert_eq!(bad, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["message"],
            "source must be `inbound`, `import`, or omitted; got `elsewhere`"
        );

        let rejected = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/stickers/{id}"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(r#"{"emotion":"nope"}"#))
                    .unwrap(),
            )
            .await
            .expect("reject");
        assert_eq!(rejected.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            body_json(rejected).await["message"],
            "emotion must be a bucket id or null; got `nope`"
        );

        let deleted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("DELETE")
                    .uri(format!("/api/stickers/{id}"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("delete");
        assert_eq!(deleted.status(), StatusCode::OK);

        let (_, listing) = get_json(app, "/api/stickers").await;
        assert_eq!(listing["total"], 0);
    }

    #[tokio::test]
    async fn pruning_missing_stickers_keeps_the_rows_whose_bytes_are_there() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{
            ActorRef, Event, EventOrigin, Media, MediaForm, MediaHandle, Part, StickerOrigin,
        };

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let store = media_store();
        for key in ["kept", "gone"] {
            let mut event = Event::platform_text(
                DeliveryTarget::group(Channel::Telegram, "default", "-100"),
                ActorRef::new("member_a"),
                key.to_string(),
                "",
            );
            let EventOrigin::Platform(platform) = &mut event.origin else {
                panic!("a platform event");
            };
            platform.parts.clear();
            platform.parts.push(Part::Sticker {
                media: Media::new(
                    MediaHandle(format!("file-{key}")),
                    MediaHandle(format!("unique-{key}")),
                    Some("image/webp".to_string()),
                ),
                form: MediaForm::Still,
                origin: StickerOrigin::Set,
                label: Some("Old memes".to_string()),
                emoji: Some("😅".to_string()),
            });
            crate::media::tag_event(&mut event);
            db.append_event(&event).await.expect("append");
        }
        // Only one of the two ever reached the store, as after a download that
        // never came back.
        let kept_id =
            MediaStore::id_for(&MediaHandle("unique-kept".to_string()), Some("image/webp"));
        store.save(&kept_id, b"RIFF").expect("save bytes");

        let app = router(
            db.clone(),
            store,
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        let (status, listing) = get_json(app.clone(), "/api/stickers").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(listing["total"], 2);
        assert_eq!(listing["missing"], 1);
        let rows = listing["stickers"].as_array().expect("rows");
        let kept = rows
            .iter()
            .find(|row| row["media"].as_str() == Some(kept_id.as_str()))
            .expect("the row with bytes");
        assert_eq!(kept["missing"], false);
        assert_eq!(kept["references"], 1);
        let gone = rows
            .iter()
            .find(|row| row["media"].as_str() != Some(kept_id.as_str()))
            .expect("the row without bytes");
        assert_eq!(gone["missing"], true);
        // No ledger row means the bytes never arrived, which is not the same
        // thing as a cleanup having taken them.
        assert_eq!(gone["pruned"], false);
        // The message that carried it is still in the event log.
        assert_eq!(gone["references"], 1);

        // Give the ledger a row for it and the same sticker reads as one whose
        // bytes are gone rather than one that was never fetched.
        let gone_id = gone["media"].as_str().expect("handle");
        db.insert_media_pending(crate::database::media::NewMedia {
            id: gone_id,
            event_id: None,
            thread_id: None,
            channel: "telegram",
            file_name: None,
            mime: Some("image/webp"),
            kind: "sticker",
        })
        .await
        .expect("ledger row");
        db.mark_media_ready(gone_id, 4, "gone.webp", None, None)
            .await
            .expect("ready");
        let (_, listing) = get_json(app.clone(), "/api/stickers").await;
        let gone = listing["stickers"]
            .as_array()
            .expect("rows")
            .iter()
            .find(|row| row["media"].as_str() != Some(kept_id.as_str()))
            .expect("the row without bytes")
            .clone();
        assert_eq!(gone["missing"], true);
        assert_eq!(gone["pruned"], true);

        let pruned = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/stickers/prune-missing")
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("prune");
        assert_eq!(pruned.status(), StatusCode::OK);
        let body = body_json(pruned).await;
        assert_eq!(body["pruned"], 1);
        assert_eq!(body["ids"][0], gone["id"]);

        let (_, listing) = get_json(app, "/api/stickers").await;
        assert_eq!(listing["total"], 1);
        assert_eq!(listing["missing"], 0);
        assert_eq!(
            listing["stickers"][0]["media"].as_str(),
            Some(kept_id.as_str())
        );
    }

    #[tokio::test]
    async fn sticker_bytes_come_from_the_library_not_the_media_ledger() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{
            ActorRef, Event, EventOrigin, Media, MediaForm, MediaHandle, Part, StickerOrigin,
        };

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let media = media_store();
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_b"),
            "2".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("a platform event");
        };
        platform.parts.clear();
        platform.parts.push(Part::Sticker {
            media: Media::new(
                MediaHandle("file-id".to_string()),
                MediaHandle("unique-bytes".to_string()),
                Some("image/webp".to_string()),
            ),
            form: MediaForm::Still,
            origin: StickerOrigin::Set,
            label: None,
            emoji: Some("😅".to_string()),
        });
        crate::media::tag_event(&mut event);
        db.append_event(&event).await.expect("append");

        let id = db
            .list_stickers(crate::database::stickers::StickerFilter::All, 10, 0)
            .await
            .expect("list")
            .first()
            .expect("one sticker")
            .id;
        let app = router(
            db,
            media.clone(),
            Arc::new(AccessStore::default()),
            "secret-token",
        );

        // Imported stickers have no ledger row; the library row is the only
        // link from the id to the bytes.
        let missing = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!("/api/stickers/{id}/bytes"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("missing bytes");
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            body_json(missing).await["message"],
            format!("the bytes of sticker {id} are gone")
        );

        let handle = MediaHandle("unique-bytes".to_string());
        let media_id = MediaStore::id_for(&handle, Some("image/webp"));
        media.save(&media_id, b"webp-bytes").expect("save bytes");

        let served = app
            .oneshot(
                Request::builder()
                    .uri(format!("/api/stickers/{id}/bytes"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("bytes");
        assert_eq!(served.status(), StatusCode::OK);
        assert_eq!(
            served
                .headers()
                .get(header::CONTENT_TYPE)
                .expect("content type"),
            "image/webp"
        );
        assert_eq!(
            axum::body::to_bytes(served.into_body(), usize::MAX)
                .await
                .expect("body"),
            b"webp-bytes".as_slice()
        );
    }

    /// A file with a name and no bytes is what a copy that emptied its own source
    /// leaves. The row must read as missing with the emptiness named, and the
    /// bytes endpoint must not answer 200 with an empty body: a browser draws
    /// that as a broken picture with an alt label, which is what the row looked
    /// like on the live instance.
    #[tokio::test]
    async fn an_emptied_sticker_file_reads_as_missing_and_serves_no_bytes() {
        use crate::channel::{Channel, DeliveryTarget};
        use crate::event::{
            ActorRef, Event, EventOrigin, Media, MediaForm, MediaHandle, Part, StickerOrigin,
        };

        let db = Arc::new(Database::in_memory().await.expect("in-memory db"));
        let media = media_store();
        let mut event = Event::platform_text(
            DeliveryTarget::group(Channel::Telegram, "default", "-100"),
            ActorRef::new("member_c"),
            "3".to_string(),
            "",
        );
        let EventOrigin::Platform(platform) = &mut event.origin else {
            panic!("a platform event");
        };
        platform.parts.clear();
        platform.parts.push(Part::Sticker {
            media: Media::new(
                MediaHandle("file-emptied".to_string()),
                MediaHandle("unique-emptied".to_string()),
                Some("image/webp".to_string()),
            ),
            form: MediaForm::Still,
            origin: StickerOrigin::Set,
            label: None,
            emoji: Some("😅".to_string()),
        });
        crate::media::tag_event(&mut event);
        db.append_event(&event).await.expect("append");

        let media_id = MediaStore::id_for(
            &MediaHandle("unique-emptied".to_string()),
            Some("image/webp"),
        );
        media.save(&media_id, b"webp-bytes").expect("save bytes");
        // The same inode, emptied: this is what the store looked like after the
        // inbox copy read and wrote the same file.
        std::fs::write(media.root().join(&media_id), b"").expect("empty the file");

        let app = router(db, media, Arc::new(AccessStore::default()), "secret-token");

        let (_, listing) = get_json(app.clone(), "/api/stickers").await;
        let row = listing["stickers"]
            .as_array()
            .expect("rows")
            .iter()
            .find(|row| row["media"].as_str() == Some(media_id.as_str()))
            .expect("the emptied row");
        assert_eq!(row["missing"], true);
        assert_eq!(row["empty"], true);
        assert_eq!(
            row["pruned"], false,
            "nothing pruned these bytes; a copy emptied them"
        );
        let id = row["id"].as_i64().expect("id");

        let served = app
            .oneshot(
                Request::builder()
                    .uri(format!("/api/stickers/{id}/bytes"))
                    .header(header::AUTHORIZATION, "Bearer secret-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .expect("bytes");
        assert_eq!(served.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            body_json(served).await["message"],
            format!("the bytes of sticker {id} are gone")
        );
    }
}
