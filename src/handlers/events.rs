use super::AppState;
use crate::Task::UpdateDMs;
use crate::{capture_task_context, helpers::messages::send_message};
use axum::{
    Json,
    body::Body,
    extract::State,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use sentry::integrations::anyhow::capture_anyhow;
use sentry::metrics::counter;
use serde::Deserialize;
use serde_json::json;
use std::sync::Arc;
use tracing::{error, info, trace};

#[derive(Deserialize)]
#[serde(tag = "type")]
pub enum SlackPayload {
    #[serde(rename = "url_verification")]
    UrlVerification { challenge: String },

    #[serde(rename = "event_callback")]
    EventCallback { event: SlackEvent },
}

#[derive(Deserialize, Debug)]
pub struct SlackEvent {
    #[serde(rename = "type")]
    pub event_type: SlackEvents,
    pub channel: String,
    pub text: String,
    pub user: Option<String>,
    pub ts: String,
    pub bot_id: Option<String>,
    #[serde(default = "useless_username")]
    pub username: UsefulUsernames,
}

fn useless_username() -> UsefulUsernames {
    UsefulUsernames::Irrelevant
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "PascalCase")]
pub enum UsefulUsernames {
    Join,
    Leave,
    Nickname,
    #[serde(other)]
    Irrelevant,
}

#[derive(Deserialize, Debug)]
#[serde(rename_all = "snake_case")]
pub enum SlackEvents {
    AppMention,
    Message,
}

pub async fn handle_event(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<SlackPayload>,
) -> Response<Body> {
    trace!("Received an event at /slack/events");
    match payload {
        SlackPayload::UrlVerification { challenge } => {
            counter("slack.event", 1)
                .attribute("type", "url_verification")
                .capture();
            info!("Url Verification challenge received");
            Json(json!({"challenge": challenge})).into_response()
        }

        SlackPayload::EventCallback { event } => {
            sentry::configure_scope(|scope| {
                scope.set_user(event.user.clone().map(|id| sentry::User {
                    id: Some(id),
                    ..Default::default()
                }));
            });
            counter("slack.event", 1)
                .attribute("type", "event_callback")
                .attribute("subtype", format!("{:?}", event.event_type))
                .capture();
            trace!(event_type = ?event.event_type, ?event, "Received event");
            match event.event_type {
                SlackEvents::AppMention => send_message(&json!({"channel": event.channel, "text": "Hi! I'm MCBot, made by <@U08D22QNUVD>! :) \nUse /mc-help to find out what I can do!", "thread_ts": event.ts}), &state.client, &state.bot_token).await,
                SlackEvents::Message => {
                    if let Some(bot_id) = &event.bot_id {
                        if bot_id.to_uppercase().eq("B04SB2PQLS1") {
                            if let UsefulUsernames::Irrelevant = &event.username {
                                return StatusCode::OK.into_response()
                            }
                            let timestamp = event.ts.clone();
                            let text = event.text.clone();
                            let (hub, parent_span) = capture_task_context();
                            match state.mpsc.try_send(
                                UpdateDMs {
                                    event,
                                    bot_token: state.bot_token.clone(),
                                    queued_at: std::time::Instant::now(),
                                    hub,
                                    parent_span,
                                }
                            ) {
                                Ok(..) => info!("Successfully sent the update DM's task to the mpsc queue"),
                                Err(error) => {
                                    let error = anyhow::Error::from(error);
                                    capture_anyhow(&error);
                                    error!(already_reported = true, ?error, %timestamp, %text, "MANUAL APOLOGY REQUIRED. AN ERROR OCCURRED WHEN SENDING THE UPDATE DMS TASK TO THE MPSC QUEUE");
                                    return StatusCode::SERVICE_UNAVAILABLE.into_response()
                                }
                            }
                            return StatusCode::OK.into_response()
                        }
                        return StatusCode::OK.into_response()
                    }
                    StatusCode::OK.into_response()
                }
            }
        }
    }
}
