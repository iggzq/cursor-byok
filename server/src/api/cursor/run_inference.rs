//! Implements Cursor's RunInference Bidi transport and provider streaming.
use std::{
    collections::{hash_map::DefaultHasher, HashMap},
    convert::Infallible,
    hash::{Hash, Hasher},
    sync::Arc,
};

use async_stream::stream;
use axum::{
    body::{to_bytes, Body},
    extract::State,
    http::{header, HeaderValue, Request, Response, StatusCode},
};
use bytes::Bytes;
use futures_util::StreamExt;
use prost::Message;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::{
    cursor::{
        protocol::{
            connect::{self, END_STREAM_FLAG},
            json_value::{struct_to_json, value_to_json},
            proto::aiserver::v1 as ai,
        },
        transport::{TransportHandle, TransportParent, TransportRegistry},
    },
    model::{
        ContentPart, ModelInvocation, ModelLatency, ModelRequest, ModelSpec, ProjectedContent,
        ProjectedMessage, PromptSpec, Role, ToolCallContent, ToolDefinition, ToolResultContent,
        Usage,
    },
    Error, Result,
};

#[cfg(not(test))]
const HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);
#[cfg(test)]
const HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_millis(20);

#[derive(Clone, Default)]
pub struct RunInferenceState {
    inner: Arc<Mutex<HashMap<String, InferenceRun>>>,
}

#[derive(Default)]
struct InferenceRun {
    started: bool,
    model: Option<ai::InferenceRequestedModel>,
    invocations: HashMap<String, CancellationToken>,
    compaction: Option<CachedCompaction>,
}

#[derive(Clone)]
struct CachedCompaction {
    prefix_len: usize,
    prefix_hash: u64,
    retained_context: Option<ProjectedMessage>,
    summary: String,
}

impl RunInferenceState {
    async fn begin_run(
        &self,
        request_id: &str,
        model: Option<ai::InferenceRequestedModel>,
    ) -> bool {
        let mut runs = self.inner.lock().await;
        let run = runs.entry(request_id.into()).or_default();
        let first = !run.started;
        run.started = true;
        if model.is_some() {
            run.model = model;
        }
        first
    }

    async fn model(&self, request_id: &str) -> Option<ai::InferenceRequestedModel> {
        self.inner
            .lock()
            .await
            .get(request_id)
            .and_then(|run| run.model.clone())
    }

    async fn insert_invocation(
        &self,
        request_id: &str,
        invocation_id: &str,
        token: CancellationToken,
    ) {
        self.inner
            .lock()
            .await
            .entry(request_id.into())
            .or_default()
            .invocations
            .insert(invocation_id.into(), token);
    }

    async fn remove_invocation(&self, request_id: &str, invocation_id: &str) {
        if let Some(run) = self.inner.lock().await.get_mut(request_id) {
            run.invocations.remove(invocation_id);
        }
    }

    async fn cancel_invocation(&self, request_id: &str, invocation_id: &str) {
        if let Some(token) = self
            .inner
            .lock()
            .await
            .get_mut(request_id)
            .and_then(|run| run.invocations.remove(invocation_id))
        {
            token.cancel();
        }
    }

    async fn cached_compaction(&self, request_id: &str) -> Option<CachedCompaction> {
        self.inner
            .lock()
            .await
            .get(request_id)
            .and_then(|run| run.compaction.clone())
    }

    async fn store_compaction(&self, request_id: &str, compaction: CachedCompaction) {
        self.inner
            .lock()
            .await
            .entry(request_id.into())
            .or_default()
            .compaction = Some(compaction);
    }

    async fn finish_run(&self, request_id: &str) {
        if let Some(run) = self.inner.lock().await.remove(request_id) {
            for token in run.invocations {
                token.1.cancel();
            }
        }
    }
}

pub async fn append(
    registry: &TransportRegistry,
    state: &RunInferenceState,
    request_id: String,
    _seqno: i64,
    message: ai::RunInferenceClientMessage,
    parent: Option<TransportParent>,
) -> Result<ai::BidiAppendResponse> {
    use ai::run_inference_client_message::Message;
    match message.message {
        Some(Message::RunRequest(request)) => {
            run_request(registry, state, &request_id, request, parent).await
        }
        Some(Message::InvokeModel(request)) => {
            invoke_model(registry, state, &request_id, request).await
        }
        Some(Message::CancelInvocation(request)) => {
            state
                .cancel_invocation(&request_id, &request.invocation_id)
                .await;
            Ok(ai::BidiAppendResponse {})
        }
        Some(Message::FinishRun(_)) => {
            state.finish_run(&request_id).await;
            if let Some(handle) = registry.local(&request_id).await {
                finish_stream(&handle);
            }
            Ok(ai::BidiAppendResponse {})
        }
        Some(Message::ResolveSubagentModels(request)) => {
            resolve_subagent_models(registry, &request_id, request).await
        }
        Some(Message::AgentEvent(event)) => {
            tracing::debug!(
                request_id,
                method_name = event.method_name,
                "ignoring Cursor RunInference agent event"
            );
            Ok(ai::BidiAppendResponse {})
        }
        Some(Message::RunRequestLog(_))
        | Some(Message::ClientFirstCallTimings(_))
        | Some(Message::DeltaBaseSeed(_))
        | None => Ok(ai::BidiAppendResponse {}),
        Some(Message::ClientHeartbeat(_)) => {
            if let Some(handle) = registry.local(&request_id).await {
                emit_server(&handle, &heartbeat_message());
            }
            Ok(ai::BidiAppendResponse {})
        }
    }
}

async fn resolve_subagent_models(
    registry: &TransportRegistry,
    request_id: &str,
    request: ai::RunInferenceResolveSubagentModels,
) -> Result<ai::BidiAppendResponse> {
    let Some(handle) = registry.local(request_id).await else {
        return Ok(ai::BidiAppendResponse {});
    };
    let models = request
        .requested_models
        .into_iter()
        .map(|requested| ai::RunInferenceResolvedSubagentModel {
            resolved_slug: Some(requested.clone()),
            requested,
        })
        .collect();
    emit_server(
        &handle,
        &ai::RunInferenceServerMessage {
            message: Some(
                ai::run_inference_server_message::Message::SubagentModelsResolved(
                    ai::RunInferenceSubagentModelsResolved {
                        resolution_id: request.resolution_id,
                        models,
                    },
                ),
            ),
        },
    );
    Ok(ai::BidiAppendResponse {})
}

async fn run_request(
    registry: &TransportRegistry,
    state: &RunInferenceState,
    request_id: &str,
    request: ai::RunInferenceRunRequest,
    parent: Option<TransportParent>,
) -> Result<ai::BidiAppendResponse> {
    let handle = registry.get_or_create_for_append(request_id, true).await?;
    if !request.conversation_id.is_empty() {
        handle.set_conversation_id(&request.conversation_id)?;
    }
    if let Some(parent) = parent {
        handle.set_parent(parent)?;
    }
    let requested_model = resolve_requested_model(
        registry.store(),
        request.requested_model.as_ref(),
        (!request.conversation_id.is_empty()).then_some(request.conversation_id.as_str()),
        None,
    )
    .await?;
    if state.begin_run(request_id, requested_model.clone()).await {
        emit_run_ready(&handle, requested_model.as_ref());
    }
    Ok(ai::BidiAppendResponse {})
}

fn emit_run_ready(handle: &TransportHandle, requested_model: Option<&ai::InferenceRequestedModel>) {
    let message = ai::RunInferenceServerMessage {
        message: Some(ai::run_inference_server_message::Message::RunReady(
            ai::RunInferenceRunReady {
                resolved_model: requested_model.cloned(),
                prompt_model_metadata: Some(default_prompt_model_metadata()),
                accepts_client_heartbeat: true,
                accepts_agent_events: true,
                accepts_aborted_finish: true,
                ..Default::default()
            },
        )),
    };
    emit_server(handle, &message);
}

fn default_prompt_model_metadata() -> ai::RunInferencePromptModelMetadata {
    let mode = |mode_id: &str| ai::RunInferenceAgentModeConfig {
        mode_id: mode_id.into(),
        ..Default::default()
    };
    ai::RunInferencePromptModelMetadata {
        vendor: "unknown".into(),
        prompt_version: "latest".into(),
        persona: "anonymous".into(),
        supports_assistant_message_prefill: true,
        enable_line_numbers: true,
        use_sparse_read_line_numbers: true,
        self_identity_name: "Cursor".into(),
        dsv3_is_thinking: Some(false),
        agent_mode_configs: vec![
            mode("agent"),
            mode("chat"),
            mode("plan"),
            mode("debug"),
            mode("triage"),
            mode("multitask"),
        ],
        use_new_plan_mode_prompts: Some(false),
        ask_question_config: Some(ai::RunInferenceAskQuestionConfig {
            tool_name: "AskQuestion".into(),
            auto_reject_first: false,
        }),
        enable_semantic_search: Some(false),
        ..Default::default()
    }
}

async fn invoke_model(
    registry: &TransportRegistry,
    state: &RunInferenceState,
    request_id: &str,
    request: ai::RunInferenceInvokeModel,
) -> Result<ai::BidiAppendResponse> {
    if request.invocation_id.is_empty() {
        return Err(Error::Protocol(
            "RunInference invoke_model requires invocation_id".into(),
        ));
    }
    let fallback_model = state.model(request_id).await;
    let invocation =
        build_invocation(registry, request_id, &request, fallback_model.as_ref()).await?;
    let handle = registry.get_or_create_for_append(request_id, false).await?;
    let token = CancellationToken::new();
    state
        .insert_invocation(request_id, &request.invocation_id, token.clone())
        .await;
    let registry = registry.clone();
    let state = state.clone();
    let invocation_id = request.invocation_id.clone();
    tokio::spawn(async move {
        run_invocation(registry, handle, state, invocation_id, invocation, token).await;
    });
    Ok(ai::BidiAppendResponse {})
}

async fn build_invocation(
    registry: &TransportRegistry,
    request_id: &str,
    request: &ai::RunInferenceInvokeModel,
    fallback_model: Option<&ai::InferenceRequestedModel>,
) -> Result<ModelInvocation> {
    let decompressed;
    let stream_request = if let Some(request) = request.request.as_ref() {
        request
    } else {
        decompressed = decompress_stream_request(request)?;
        &decompressed
    };
    let requested_model = resolve_requested_model(
        registry.store(),
        stream_request.requested_model.as_ref(),
        stream_request.conversation_id.as_deref(),
        fallback_model,
    )
    .await?;
    let mut model = model_spec(
        requested_model.as_ref(),
        stream_request.model_id.as_deref(),
        fallback_model,
    )?;
    if let Some(configured) = registry.store().model(&model.model_id).await? {
        configured.configure(&mut model);
    }
    let history = convert_messages(&stream_request.messages)?;
    let tools = convert_tools(&stream_request.tools);
    let conversation_id = stream_request
        .conversation_id
        .clone()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| request_id.to_string());
    Ok(ModelInvocation {
        call_id: request.invocation_id.clone(),
        run_id: request_id.into(),
        conversation_id,
        provider_call_index: 0,
        request: ModelRequest {
            prompt: PromptSpec {
                instructions: String::new(),
                tools,
            },
            model,
            history,
        },
    })
}

struct CompactionPlan {
    compactable: Vec<ProjectedMessage>,
    retained_context: Option<ProjectedMessage>,
    tail: Vec<ProjectedMessage>,
    prefix_len: usize,
}

fn compaction_plan(history: &[ProjectedMessage]) -> Option<CompactionPlan> {
    let turn_start = history
        .iter()
        .enumerate()
        .rev()
        .find(|(_, message)| is_prompt_turn_boundary(message))
        .map(|(index, _)| index)?;
    let retained_context_index = history[..turn_start].iter().rposition(is_request_context);
    let compactable = history[..turn_start]
        .iter()
        .enumerate()
        .filter(|(index, _)| Some(*index) != retained_context_index)
        .map(|(_, message)| message.clone())
        .collect::<Vec<_>>();
    if compactable.is_empty() {
        return None;
    }
    Some(CompactionPlan {
        compactable,
        retained_context: retained_context_index.map(|index| history[index].clone()),
        tail: history[turn_start..].to_vec(),
        prefix_len: turn_start,
    })
}

fn is_prompt_turn_boundary(message: &ProjectedMessage) -> bool {
    message.role == Role::User
        && matches!(message.content, ProjectedContent::Parts(_))
        && !is_request_context(message)
}

fn is_request_context(message: &ProjectedMessage) -> bool {
    message.message_id.starts_with("request-context:")
}

fn history_prefix_hash(history: &[ProjectedMessage]) -> u64 {
    let mut hasher = DefaultHasher::new();
    serde_json::to_vec(history)
        .unwrap_or_default()
        .hash(&mut hasher);
    hasher.finish()
}

fn summary_message(summary: &str, suffix: u64) -> ProjectedMessage {
    ProjectedMessage {
        message_id: format!("runtime:summary:run-inference:{suffix}"),
        role: Role::User,
        content: ProjectedContent::Parts(vec![ContentPart::Text {
            text: format!("<conversation_summary>\n{summary}\n</conversation_summary>"),
        }]),
    }
}

fn retained_context_in_tail(tail: &[ProjectedMessage]) -> Option<ProjectedMessage> {
    tail.iter()
        .rfind(|message| is_request_context(message))
        .cloned()
}

fn without_request_context(messages: &[ProjectedMessage]) -> Vec<ProjectedMessage> {
    messages
        .iter()
        .filter(|message| !is_request_context(message))
        .cloned()
        .collect()
}

fn compacted_history(
    context: Option<ProjectedMessage>,
    summary: &str,
    suffix: u64,
    tail: Vec<ProjectedMessage>,
) -> Vec<ProjectedMessage> {
    let tail = without_request_context(&tail);
    let mut history = Vec::with_capacity(tail.len() + 2);
    history.extend(context);
    history.push(summary_message(summary, suffix));
    history.extend(tail);
    history
}

fn cached_history(
    history: &[ProjectedMessage],
    cached: &CachedCompaction,
) -> Option<Vec<ProjectedMessage>> {
    if history.len() < cached.prefix_len
        || history_prefix_hash(&history[..cached.prefix_len]) != cached.prefix_hash
    {
        return None;
    }
    let tail = &history[cached.prefix_len..];
    let context = retained_context_in_tail(tail).or_else(|| cached.retained_context.clone());
    Some(compacted_history(
        context,
        &cached.summary,
        cached.prefix_hash,
        tail.to_vec(),
    ))
}

fn request_estimate(request: &ModelRequest) -> u64 {
    crate::model::estimate_context_tokens(&request.prompt, &request.history)
}

async fn compact_invocation(
    registry: &TransportRegistry,
    state: &RunInferenceState,
    mut invocation: ModelInvocation,
    force: bool,
    cancellation: &CancellationToken,
) -> Result<Option<ModelInvocation>> {
    let request_id = invocation.run_id.clone();
    let mut applied_cache = false;
    if let Some(cached) = state.cached_compaction(&request_id).await {
        if let Some(history) = cached_history(&invocation.request.history, &cached) {
            invocation.request.history = history;
            applied_cache = true;
        }
    }

    let estimated = request_estimate(&invocation.request);
    let Some(window) = invocation.request.model.context_window_tokens else {
        if force {
            return Err(Error::Protocol(
                "provider rejected the context as over-limit, but the model has no context window configured"
                    .into(),
            ));
        }
        return Ok(applied_cache.then_some(invocation));
    };
    let budget = crate::run::compaction::context_budget(window);
    let limit = crate::run::compaction::context_limit(window);
    let already_compacted = applied_cache
        || crate::run::compaction::has_compaction_summary(&invocation.request.history);
    let should_compact = estimated > budget && (!already_compacted || estimated > limit);
    if !should_compact && !force {
        return Ok(applied_cache.then_some(invocation));
    }

    let Some(plan) = compaction_plan(&invocation.request.history) else {
        if !force {
            return Ok(applied_cache.then_some(invocation));
        }
        return Err(Error::Protocol(format!(
            "context overflow: provider rejected estimated input {estimated} tokens, but there is no earlier turn to compact"
        )));
    };
    tracing::info!(
        call_id = %invocation.call_id,
        estimated,
        budget,
        limit,
        forced = force,
        "RunInference automatic compaction started"
    );
    let prefix_hash = history_prefix_hash(&invocation.request.history[..plan.prefix_len]);
    let summary_history = crate::run::compaction::compaction_history(
        plan.compactable.clone(),
        invocation.request.model.context_window_tokens,
    );
    let mut model = invocation.request.model.clone();
    model.max_output_tokens = Some(crate::run::compaction::OUTPUT_TOKENS);
    model.reasoning.enabled = false;
    model.reasoning.effort = None;
    let summary_invocation = ModelInvocation {
        call_id: format!("{}:compaction:{prefix_hash:016x}", invocation.call_id),
        run_id: invocation.run_id.clone(),
        conversation_id: invocation.conversation_id.clone(),
        provider_call_index: invocation.provider_call_index.saturating_add(1),
        request: ModelRequest {
            prompt: PromptSpec {
                instructions: crate::run::compaction::INSTRUCTIONS.into(),
                tools: Vec::new(),
            },
            model,
            history: summary_history,
        },
    };

    let provider = registry.conversations().dependencies().provider.clone();
    let cycle_cancellation = cancellation.child_token();
    let (silent_events, mut discarded_events) = tokio::sync::mpsc::channel(256);
    let drain = tokio::spawn(async move { while discarded_events.recv().await.is_some() {} });
    let result = crate::run::consume_model_cycle(
        provider.stream(summary_invocation, cycle_cancellation),
        &silent_events,
        cancellation,
    )
    .await;
    drop(silent_events);
    let _ = drain.await;
    if cancellation.is_cancelled() {
        return Err(Error::Provider("run was cancelled".into()));
    }
    let summary = match result {
        Ok(cycle) if cycle.calls.is_empty() && !cycle.text.trim().is_empty() => {
            cycle.text.trim().to_string()
        }
        Ok(_) => crate::run::compaction::projected_fallback_summary(&plan.compactable),
        Err(failure) => {
            tracing::warn!(
                error = ?failure.failure,
                "RunInference automatic compaction failed; using fallback summary"
            );
            crate::run::compaction::projected_fallback_summary(&plan.compactable)
        }
    };
    invocation.request.history = compacted_history(
        plan.retained_context.clone(),
        &summary,
        prefix_hash,
        plan.tail,
    );
    let compacted_estimate = request_estimate(&invocation.request);
    if compacted_estimate > limit {
        return Err(Error::Protocol(format!(
            "context overflow after compaction: estimated input {compacted_estimate} tokens exceeds the final input limit {limit} tokens"
        )));
    }
    tracing::info!(
        call_id = %invocation.call_id,
        compacted_estimate,
        budget,
        limit,
        "RunInference automatic compaction completed"
    );
    state
        .store_compaction(
            &request_id,
            CachedCompaction {
                prefix_len: plan.prefix_len,
                prefix_hash,
                retained_context: plan.retained_context,
                summary,
            },
        )
        .await;
    Ok(Some(invocation))
}

async fn resolve_requested_model(
    store: &crate::store::Store,
    requested: Option<&ai::InferenceRequestedModel>,
    conversation_id: Option<&str>,
    fallback: Option<&ai::InferenceRequestedModel>,
) -> Result<Option<ai::InferenceRequestedModel>> {
    if let Some(requested) = requested.filter(|model| model.model_id != "default") {
        if let Some(configured) = store
            .resolve_model(&requested.model_id, conversation_id)
            .await?
        {
            let mut model = requested.clone();
            model.model_id = configured.model_hash;
            return Ok(Some(model));
        }
        return Ok(Some(requested.clone()));
    }

    if let Some(fallback) = fallback {
        let mut model = requested.cloned().unwrap_or_else(|| fallback.clone());
        model.model_id = fallback.model_id.clone();
        return Ok(Some(model));
    }

    let mut model = requested.cloned().unwrap_or_default();
    model.model_id = store
        .resolve_model("default", conversation_id)
        .await?
        .map(|model| model.model_hash)
        .unwrap_or_else(|| "default".into());
    Ok(Some(model.clone()))
}

fn decompress_stream_request(
    request: &ai::RunInferenceInvokeModel,
) -> Result<ai::InferenceStreamRequest> {
    use std::io::Read;

    let compressed = request
        .compressed_request
        .as_ref()
        .ok_or_else(|| Error::Protocol("RunInference invoke_model has no request".into()))?;
    let data = match ai::run_inference_request_encoding::Encoding::try_from(compressed.encoding) {
        Ok(ai::run_inference_request_encoding::Encoding::Zstd) => {
            zstd::stream::decode_all(compressed.data.as_slice()).map_err(|error| {
                Error::Protocol(format!("cannot zstd-decode invoke_model: {error}"))
            })?
        }
        Ok(ai::run_inference_request_encoding::Encoding::Gzip) => {
            let mut decoder = flate2::read::GzDecoder::new(compressed.data.as_slice());
            let mut data = Vec::new();
            decoder.read_to_end(&mut data).map_err(|error| {
                Error::Protocol(format!("cannot gzip-decode invoke_model: {error}"))
            })?;
            data
        }
        _ => {
            return Err(Error::Protocol(format!(
                "unsupported invoke_model encoding: {}",
                compressed.encoding
            )))
        }
    };
    ai::InferenceStreamRequest::decode(data.as_slice())
        .map_err(|error| Error::Protocol(format!("cannot decode invoke_model request: {error}")))
}

fn model_spec(
    requested: Option<&ai::InferenceRequestedModel>,
    model_id: Option<&str>,
    fallback: Option<&ai::InferenceRequestedModel>,
) -> Result<ModelSpec> {
    let requested = requested.or(fallback);
    let model_id = requested
        .map(|model| model.model_id.as_str())
        .filter(|model| !model.is_empty())
        .or(model_id)
        .filter(|model| !model.is_empty())
        .ok_or_else(|| Error::Protocol("RunInference request has no model".into()))?;
    let mut spec = ModelSpec::new(model_id);
    if let Some(requested) = requested {
        for parameter in &requested.parameters {
            match parameter.id.as_str() {
                "effort" | "reasoning" => {
                    let effort = parameter.value.trim();
                    spec.reasoning.effort =
                        (effort != "none" && !effort.is_empty()).then(|| effort.to_string());
                    spec.reasoning.enabled |= spec.reasoning.effort.is_some();
                }
                "thinking" => spec.reasoning.enabled |= parameter.value == "true",
                "fast" => {
                    if parameter.value == "true" {
                        spec.latency = ModelLatency::Fast;
                    }
                }
                "context" => {
                    if let Some(tokens) = crate::model::parse_token_count(&parameter.value) {
                        spec.context_window_tokens = Some(tokens);
                    }
                }
                _ => {}
            }
        }
    }
    Ok(spec)
}

fn convert_messages(messages: &[ai::InferenceCoreMessage]) -> Result<Vec<ProjectedMessage>> {
    let mut output = Vec::with_capacity(messages.len());
    for (index, message) in messages.iter().enumerate() {
        let role = match message.role {
            1 => Role::User,
            2 => Role::Assistant,
            3 => Role::Tool,
            4 => Role::System,
            _ => Role::System,
        };
        let message_id = message
            .model_provider_message_id
            .clone()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| format!("cursor-inference-{index}"));
        if role == Role::Tool {
            let Some(ai::inference_core_message::Content::ToolContent(tool_content)) =
                message.content.as_ref()
            else {
                continue;
            };
            for (part_index, part) in tool_content.parts.iter().enumerate() {
                output.push(ProjectedMessage {
                    message_id: format!("{message_id}-tool-{part_index}"),
                    role: Role::Tool,
                    content: ProjectedContent::ToolResult(tool_result(part)?),
                });
            }
            continue;
        }
        if role == Role::Assistant {
            let thinking = message
                .reasoning_parts
                .iter()
                .filter(|part| !part.is_redacted)
                .map(|part| part.text.as_str())
                .collect::<String>();
            let calls = message
                .tool_calls
                .iter()
                .enumerate()
                .map(|(index, call)| ToolCallContent {
                    index,
                    call_id: call.tool_call_id.clone(),
                    name: call.tool_name.clone(),
                    arguments: tool_arguments(call),
                })
                .collect();
            let text = message_text(message)?;
            output.push(ProjectedMessage {
                message_id,
                role,
                content: ProjectedContent::Assistant {
                    text,
                    thinking,
                    replay_state: None,
                    calls,
                },
            });
            continue;
        }
        let parts = message_parts(message)?;
        output.push(ProjectedMessage {
            message_id,
            role,
            content: ProjectedContent::Parts(parts),
        });
    }
    Ok(output)
}

fn message_text(message: &ai::InferenceCoreMessage) -> Result<String> {
    match message.content.as_ref() {
        Some(ai::inference_core_message::Content::Text(text)) => Ok(text.clone()),
        Some(ai::inference_core_message::Content::Parts(parts)) => {
            let mut text = String::new();
            for part in &parts.parts {
                if let Some(ai::inference_content_part::Part::Text(part)) = part.part.as_ref() {
                    text.push_str(&part.text);
                }
            }
            Ok(text)
        }
        Some(ai::inference_core_message::Content::ToolContent(_)) | None => Ok(String::new()),
    }
}

fn message_parts(message: &ai::InferenceCoreMessage) -> Result<Vec<ContentPart>> {
    let mut parts = match message.content.as_ref() {
        Some(ai::inference_core_message::Content::Text(text)) => {
            vec![ContentPart::Text { text: text.clone() }]
        }
        Some(ai::inference_core_message::Content::Parts(parts)) => parts
            .parts
            .iter()
            .filter_map(content_part)
            .collect::<Result<Vec<_>>>()?,
        Some(ai::inference_core_message::Content::ToolContent(_)) | None => Vec::new(),
    };
    if parts.is_empty() {
        parts.push(ContentPart::Text {
            text: String::new(),
        });
    }
    Ok(parts)
}

fn content_part(part: &ai::InferenceContentPart) -> Option<Result<ContentPart>> {
    match part.part.as_ref()? {
        ai::inference_content_part::Part::Text(text) => Some(Ok(ContentPart::Text {
            text: text.text.clone(),
        })),
        ai::inference_content_part::Part::Image(image) => image_content(image).transpose(),
        ai::inference_content_part::Part::File(_) => None,
    }
}

fn image_content(image: &ai::InferenceImagePart) -> Result<Option<ContentPart>> {
    use base64::Engine;

    let data = image.data.trim();
    if data.is_empty() {
        return Ok(None);
    }
    let (mime_type, encoded) = if let Some(rest) = data.strip_prefix("data:") {
        let (header, encoded) = rest
            .split_once(',')
            .ok_or_else(|| Error::Protocol("Cursor image data URL has no payload".into()))?;
        let header_lower = header.to_ascii_lowercase();
        let marker = header_lower
            .find(";base64")
            .ok_or_else(|| Error::Protocol("Cursor image data URL is not base64".into()))?;
        let media_type = &header[..marker];
        (
            if media_type.is_empty() {
                image
                    .mime_type
                    .clone()
                    .unwrap_or_else(|| "image/png".into())
            } else {
                media_type.to_string()
            },
            encoded,
        )
    } else {
        (
            image
                .mime_type
                .clone()
                .unwrap_or_else(|| "image/png".into()),
            data,
        )
    };
    let encoded = encoded
        .chars()
        .filter(|character| !character.is_ascii_whitespace())
        .collect::<String>();
    let data = base64::engine::general_purpose::STANDARD
        .decode(encoded.as_bytes())
        .map_err(|error| Error::Protocol(format!("cannot decode Cursor image data: {error}")))?;
    if data.is_empty() {
        return Ok(None);
    }
    Ok(Some(ContentPart::Image { mime_type, data }))
}

fn tool_result(part: &ai::InferenceToolResultPart) -> Result<ToolResultContent> {
    let value = part.result.as_ref().map(value_to_json).unwrap_or_default();
    let content = match &value {
        serde_json::Value::String(text) => text.clone(),
        _ => value.to_string(),
    };
    Ok(ToolResultContent {
        call_id: part.tool_call_id.clone(),
        name: part.tool_name.clone(),
        content,
        is_error: part.is_error,
        image: None,
        provider_parts: part
            .experimental_content
            .iter()
            .filter_map(content_part)
            .collect::<Result<Vec<_>>>()?,
    })
}

fn tool_arguments(call: &ai::InferenceToolCall) -> serde_json::Value {
    if let Some(raw) = call
        .raw_tool_call_args
        .as_deref()
        .filter(|value| !value.trim().is_empty())
    {
        if let Ok(value) = serde_json::from_str(raw) {
            return value;
        }
    }
    call.args
        .as_ref()
        .map(struct_to_json)
        .unwrap_or_else(|| serde_json::json!({}))
}

fn convert_tools(tools: &[ai::InferenceAgentTool]) -> Vec<ToolDefinition> {
    tools
        .iter()
        .map(|tool| ToolDefinition {
            name: tool.name.clone(),
            description: tool.description.clone(),
            parameters: convert_tool_parameters(tool.parameters.as_ref()),
        })
        .collect()
}

fn convert_tool_parameters(parameters: Option<&prost_types::Struct>) -> serde_json::Value {
    let parameters = parameters
        .map(struct_to_json)
        .unwrap_or_else(|| serde_json::json!({"type": "object"}));
    unwrap_cursor_json_schema(parameters)
}

fn unwrap_cursor_json_schema(parameters: serde_json::Value) -> serde_json::Value {
    let Some(object) = parameters.as_object() else {
        return parameters;
    };
    if object.len() != 1 {
        return parameters;
    }
    ["jsonSchema", "json_schema"]
        .into_iter()
        .find_map(|key| object.get(key).filter(|schema| schema.is_object()).cloned())
        .unwrap_or(parameters)
}

async fn run_invocation(
    registry: TransportRegistry,
    handle: TransportHandle,
    state: RunInferenceState,
    invocation_id: String,
    mut invocation: ModelInvocation,
    cancellation: CancellationToken,
) {
    let mut tool_state = HashMap::<usize, ToolState>::new();
    let mut error = None;
    emit_server(
        &handle,
        &invocation_response(
            &invocation_id,
            ai::InferenceStreamResponse {
                response: Some(ai::inference_stream_response::Response::InvocationId(
                    ai::InferenceInvocationIdInfo {
                        invocation_id: invocation_id.clone(),
                    },
                )),
            },
        ),
    );
    let heartbeat = tokio::spawn(emit_heartbeats(handle.clone(), cancellation.clone()));
    let provider = registry.conversations().dependencies().provider.clone();
    let mut compacted = false;
    match compact_invocation(&registry, &state, invocation.clone(), false, &cancellation).await {
        Ok(Some(compacted_invocation)) => {
            invocation = compacted_invocation;
            compacted = true;
        }
        Ok(None) => {}
        Err(compaction_error) => error = Some(compaction_error.to_string()),
    }

    while error.is_none() && !cancellation.is_cancelled() {
        let stream = provider.stream(invocation.clone(), cancellation.clone());
        futures_util::pin_mut!(stream);
        let mut cycle_error = None;
        loop {
            tokio::select! {
                _ = cancellation.cancelled() => break,
                event = stream.next() => {
                    let Some(event) = event else {
                        break;
                    };
                    match event {
                        Ok(event) => {
                            for message in response_messages(
                                &invocation_id,
                                &event,
                                &mut tool_state,
                                invocation.request.model.context_window_tokens,
                            ) {
                                emit_server(&handle, &message);
                            }
                        }
                        Err(event_error) => {
                            cycle_error = Some(event_error);
                            break;
                        }
                    }
                }
            }
        }
        if cancellation.is_cancelled() {
            break;
        }
        let Some(cycle_error) = cycle_error else {
            break;
        };
        let message = cycle_error.to_string();
        if !compacted && crate::run::compaction::is_context_overflow(&message) {
            tracing::warn!(
                call_id = %invocation.call_id,
                "RunInference provider rejected the prompt as over-limit; compacting and retrying"
            );
            match compact_invocation(&registry, &state, invocation.clone(), true, &cancellation)
                .await
            {
                Ok(Some(compacted_invocation)) => {
                    invocation = compacted_invocation;
                    // The failed attempt already owns a persisted LLM call under
                    // the original id. Give the compacted retry a distinct id.
                    invocation.call_id = format!("{}:retry-1", invocation.call_id);
                    invocation.provider_call_index =
                        invocation.provider_call_index.saturating_add(2);
                    compacted = true;
                    tool_state.clear();
                    continue;
                }
                Ok(None) => {}
                Err(compaction_error) => error = Some(compaction_error.to_string()),
            }
        }
        if error.is_none() {
            error = Some(message);
        }
    }
    heartbeat.abort();
    let _ = heartbeat.await;
    let end = ai::RunInferenceInvocationEnd {
        invocation_id: invocation_id.clone(),
        error: error.map(|message| ai::RunInferenceInvocationError { code: 13, message }),
        delta_refused: None,
    };
    emit_server(
        &handle,
        &ai::RunInferenceServerMessage {
            message: Some(ai::run_inference_server_message::Message::InvocationEnd(
                end,
            )),
        },
    );
    state
        .remove_invocation(handle.request_id(), &invocation_id)
        .await;
}

async fn emit_heartbeats(handle: TransportHandle, cancellation: CancellationToken) {
    let mut heartbeat = tokio::time::interval(HEARTBEAT_INTERVAL);
    heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    heartbeat.tick().await;
    loop {
        tokio::select! {
            _ = cancellation.cancelled() => break,
            _ = heartbeat.tick() => emit_server(&handle, &heartbeat_message()),
        }
    }
}

fn heartbeat_message() -> ai::RunInferenceServerMessage {
    ai::RunInferenceServerMessage {
        message: Some(ai::run_inference_server_message::Message::Heartbeat(
            ai::RunInferenceHeartbeat {
                accepts_speculative_invocations: false,
            },
        )),
    }
}

#[derive(Default)]
struct ToolState {
    call_id: String,
    name: String,
    args: String,
}

fn response_messages(
    invocation_id: &str,
    event: &crate::provider::ModelEvent,
    tool_state: &mut HashMap<usize, ToolState>,
    context_window_tokens: Option<u64>,
) -> Vec<ai::RunInferenceServerMessage> {
    use crate::provider::ModelEvent;
    let response =
        |response: ai::InferenceStreamResponse| invocation_response(invocation_id, response);
    match event {
        ModelEvent::Start { .. } | ModelEvent::Done(_) | ModelEvent::ProviderReplayState(_) => {
            Vec::new()
        }
        ModelEvent::TextDelta(text) => {
            vec![response(ai::InferenceStreamResponse {
                response: Some(ai::inference_stream_response::Response::TextPart(
                    ai::InferenceTextStreamPart {
                        text: text.clone(),
                        is_final: false,
                    },
                )),
            })]
        }
        ModelEvent::TextEnd => {
            vec![response(ai::InferenceStreamResponse {
                response: Some(ai::inference_stream_response::Response::TextPart(
                    ai::InferenceTextStreamPart {
                        text: String::new(),
                        is_final: true,
                    },
                )),
            })]
        }
        ModelEvent::ThinkingDelta(text) => {
            vec![response(ai::InferenceStreamResponse {
                response: Some(ai::inference_stream_response::Response::ThinkingPart(
                    ai::InferenceThinkingStreamPart {
                        text: text.clone(),
                        signature: None,
                        is_final: false,
                    },
                )),
            })]
        }
        ModelEvent::ThinkingStart | ModelEvent::ThinkingEnd => {
            vec![response(ai::InferenceStreamResponse {
                response: Some(ai::inference_stream_response::Response::ThinkingPart(
                    ai::InferenceThinkingStreamPart {
                        text: String::new(),
                        signature: None,
                        is_final: matches!(event, ModelEvent::ThinkingEnd),
                    },
                )),
            })]
        }
        ModelEvent::ToolCallStart {
            index,
            call_id,
            name,
        } => {
            tool_state.insert(
                *index,
                ToolState {
                    call_id: call_id.clone(),
                    name: name.clone(),
                    args: String::new(),
                },
            );
            vec![response(tool_call_part(*index, call_id, name, "", false))]
        }
        ModelEvent::ToolCallArgumentsDelta { index, delta } => {
            let Some(state) = tool_state.get_mut(index) else {
                return Vec::new();
            };
            state.args.push_str(delta);
            vec![response(tool_call_part(
                *index,
                &state.call_id,
                &state.name,
                &state.args,
                false,
            ))]
        }
        ModelEvent::ToolCallEnd { index } => {
            let Some(state) = tool_state.remove(index) else {
                return Vec::new();
            };
            vec![response(tool_call_part(
                *index,
                &state.call_id,
                &state.name,
                &state.args,
                true,
            ))]
        }
        ModelEvent::Usage(usage) => usage_responses(usage, context_window_tokens)
            .into_iter()
            .map(response)
            .collect(),
        ModelEvent::TextStart => Vec::new(),
    }
}

fn tool_call_part(
    index: usize,
    call_id: &str,
    name: &str,
    args: &str,
    is_complete: bool,
) -> ai::InferenceStreamResponse {
    ai::InferenceStreamResponse {
        response: Some(ai::inference_stream_response::Response::ToolCallPart(
            ai::InferenceToolCallStreamPart {
                tool_call_id: call_id.into(),
                tool_name: name.into(),
                args: args.into(),
                is_complete,
                tool_index: Some(index as i32),
            },
        )),
    }
}

fn usage_responses(
    usage: &Usage,
    context_window_tokens: Option<u64>,
) -> [ai::InferenceStreamResponse; 2] {
    let count = |value: Option<u64>| value.unwrap_or_default().min(i32::MAX as u64) as i32;
    let context_input_tokens = usage.context_input_tokens.or(usage.input_tokens);
    let output_tokens = count(usage.output_tokens);
    let prompt_tokens = count(context_input_tokens);
    let total_tokens = count(usage.total_tokens).max(prompt_tokens.saturating_add(output_tokens));
    [
        ai::InferenceStreamResponse {
            response: Some(ai::inference_stream_response::Response::Usage(
                ai::InferenceUsageInfo {
                    prompt_tokens,
                    completion_tokens: output_tokens,
                    total_tokens: Some(total_tokens),
                },
            )),
        },
        ai::InferenceStreamResponse {
            response: Some(ai::inference_stream_response::Response::ExtendedUsage(
                ai::InferenceExtendedUsageInfo {
                    input_tokens: prompt_tokens,
                    output_tokens,
                    cache_read_tokens: count(usage.cache_read_tokens),
                    cache_write_tokens: count(usage.cache_write_tokens),
                    max_tokens: count(context_window_tokens),
                    reasoning_tokens: usage.reasoning_tokens.map(|value| count(Some(value))),
                    context_input_tokens: context_input_tokens.map(|value| count(Some(value))),
                },
            )),
        },
    ]
}

fn invocation_response(
    invocation_id: &str,
    response: ai::InferenceStreamResponse,
) -> ai::RunInferenceServerMessage {
    ai::RunInferenceServerMessage {
        message: Some(
            ai::run_inference_server_message::Message::InvocationResponse(
                ai::RunInferenceInvocationResponse {
                    invocation_id: invocation_id.into(),
                    response: Some(response),
                },
            ),
        ),
    }
}

fn emit_server(handle: &TransportHandle, message: &ai::RunInferenceServerMessage) {
    if let Ok(frame) = connect::encode_message(message) {
        handle.emit_frame(frame);
    }
}

fn finish_stream(handle: &TransportHandle) {
    handle.emit_frame(connect::encode_end_stream());
    handle.close_output();
    handle.close_transport();
}

pub async fn sse(
    State(registry): State<TransportRegistry>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|error| Error::Protocol(format!("cannot read RunInferenceSSE body: {error}")))?;
    let request: ai::BidiRequestId = connect::decode_unary(&body)?;
    let handle = registry.get_or_create(&request.request_id).await?;
    let mut receiver = handle.subscribe();
    let body = stream! {
        let mut guard = StreamGuard::new(handle.clone());
        while let Some(frame) = receiver.recv().await {
            let terminal = frame
                .first()
                .is_some_and(|flags| flags & END_STREAM_FLAG != 0);
            yield Ok::<Bytes, Infallible>(frame);
            if terminal {
                guard.done();
                break;
            }
        }
    };
    let mut response = Response::new(Body::from_stream(body));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    Ok(response)
}

pub async fn poll(
    State(registry): State<TransportRegistry>,
    request: Request<Body>,
) -> Result<Response<Body>> {
    let body = to_bytes(request.into_body(), usize::MAX)
        .await
        .map_err(|error| Error::Protocol(format!("cannot read RunInferencePoll body: {error}")))?;
    let request: ai::BidiPollRequest = connect::decode_unary(&body)?;
    let request_id = request
        .request_id
        .as_ref()
        .map(|id| id.request_id.as_str())
        .filter(|id| !id.is_empty())
        .ok_or_else(|| Error::Protocol("RunInferencePoll request_id is required".into()))?;
    let handle = registry.get_or_create(request_id).await?;
    let mut receiver = handle.subscribe();
    let body = stream! {
        let mut guard = StreamGuard::new(handle.clone());
        let mut seqno = 1_i64;
        while let Some(frame) = receiver.recv().await {
            let terminal = frame
                .first()
                .is_some_and(|flags| flags & END_STREAM_FLAG != 0);
            let data = if terminal {
                String::new()
            } else {
                frame_payload(&frame).map(hex::encode).unwrap_or_default()
            };
            let response = ai::BidiPollResponse {
                seqno,
                data,
                eof: terminal,
            };
            match connect::encode_message(&response) {
                Ok(frame) => yield Ok::<Bytes, Infallible>(frame),
                Err(_) => break,
            }
            if terminal {
                guard.done();
                break;
            }
            seqno = seqno.saturating_add(1);
        }
    };
    let mut response = Response::new(Body::from_stream(body));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/proto"),
    );
    response
        .headers_mut()
        .insert("connect-protocol-version", HeaderValue::from_static("1"));
    Ok(response)
}

fn frame_payload(frame: &Bytes) -> Option<Vec<u8>> {
    connect::decode_frames(frame)
        .ok()?
        .into_iter()
        .find_map(|(flags, payload)| (flags & END_STREAM_FLAG == 0).then(|| payload.to_vec()))
}

struct StreamGuard {
    handle: TransportHandle,
    done: bool,
}

impl StreamGuard {
    fn new(handle: TransportHandle) -> Self {
        Self {
            handle,
            done: false,
        }
    }

    fn done(&mut self) {
        self.done = true;
    }
}

impl Drop for StreamGuard {
    fn drop(&mut self) {
        if !self.done {
            let handle = self.handle.clone();
            tokio::spawn(async move {
                handle.disconnect().await;
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cursor::prompting::{PromptAssets, PromptCompiler},
        model::{ModelConfigInput, ModelType, OPENAI_CHAT_ENDPOINT},
        provider::{FinishReason, ModelEvent, Provider, ProviderStream},
        store::Store,
    };
    use prost_types::{value::Kind, Struct, Value as ProstValue};
    use std::{
        collections::BTreeMap,
        io::Write,
        sync::atomic::{AtomicUsize, Ordering},
    };

    struct PendingProvider;

    impl Provider for PendingProvider {
        fn stream(
            &self,
            _invocation: ModelInvocation,
            _cancellation: CancellationToken,
        ) -> ProviderStream {
            Box::pin(futures_util::stream::pending())
        }
    }

    struct SummaryProvider {
        invocations: Arc<tokio::sync::Mutex<Vec<ModelInvocation>>>,
    }

    impl Provider for SummaryProvider {
        fn stream(
            &self,
            invocation: ModelInvocation,
            _cancellation: CancellationToken,
        ) -> ProviderStream {
            let invocations = self.invocations.clone();
            Box::pin(async_stream::stream! {
                invocations.lock().await.push(invocation);
                yield Ok(ModelEvent::Start {
                    model_call_id: "summary-call".into(),
                });
                yield Ok(ModelEvent::TextStart);
                yield Ok(ModelEvent::TextDelta("durable summary".into()));
                yield Ok(ModelEvent::TextEnd);
                yield Ok(ModelEvent::Done(FinishReason::Stop));
            })
        }
    }

    struct OverflowThenSummaryProvider {
        invocations: Arc<tokio::sync::Mutex<Vec<ModelInvocation>>>,
        calls: Arc<AtomicUsize>,
    }

    impl Provider for OverflowThenSummaryProvider {
        fn stream(
            &self,
            invocation: ModelInvocation,
            _cancellation: CancellationToken,
        ) -> ProviderStream {
            let invocations = self.invocations.clone();
            let calls = self.calls.clone();
            Box::pin(async_stream::stream! {
                let call = calls.fetch_add(1, Ordering::SeqCst);
                invocations.lock().await.push(invocation);
                match call {
                    0 => yield Err(crate::Error::Provider(
                        "OpenAI Responses 400 Bad Request: {\"error\":{\"message\":\
                         \"Input tokens exceed the model context limit 1048568. Please shorten the input.\",\
                         \"type\":\"invalid_request_error\",\"code\":\"400001\"}}"
                            .into(),
                    )),
                    1 => {
                        yield Ok(ModelEvent::Start {
                            model_call_id: "summary-call".into(),
                        });
                        yield Ok(ModelEvent::TextStart);
                        yield Ok(ModelEvent::TextDelta("durable summary".into()));
                        yield Ok(ModelEvent::TextEnd);
                        yield Ok(ModelEvent::Done(FinishReason::Stop));
                    }
                    _ => {
                        yield Ok(ModelEvent::Start {
                            model_call_id: "answer-call".into(),
                        });
                        yield Ok(ModelEvent::TextStart);
                        yield Ok(ModelEvent::TextDelta("answer after compaction".into()));
                        yield Ok(ModelEvent::TextEnd);
                        yield Ok(ModelEvent::Done(FinishReason::Stop));
                    }
                }
            })
        }
    }

    fn text_message(id: &str, role: Role, text: &str) -> ProjectedMessage {
        ProjectedMessage {
            message_id: id.into(),
            role,
            content: ProjectedContent::Parts(vec![ContentPart::Text { text: text.into() }]),
        }
    }

    fn model_input() -> ModelConfigInput {
        ModelConfigInput {
            sort_order: 0,
            display_name: "Test Model".into(),
            group_name: None,
            model_type: ModelType::OpenAi,
            base_url: "https://example.com/v1/chat/completions".into(),
            use_full_url: true,
            api_key: "test-key".into(),
            tooltip_data: "Test Model".into(),
            model_id: "test-model".into(),
            reasoning_effort: None,
            openai_endpoint: OPENAI_CHAT_ENDPOINT.into(),
            openai_extra_params_enabled: false,
            openai_extra_params: serde_json::json!({}),
            custom_headers_enabled: false,
            custom_headers: serde_json::json!({}),
            anthropic_extra_params_enabled: false,
            anthropic_extra_params: serde_json::json!({}),
            context_window_tokens: None,
            max_completion_tokens: None,
            anthropic_max_tokens: None,
            anthropic_thinking_effort: None,
            thinking_budget_tokens: None,
        }
    }

    #[tokio::test]
    async fn resolves_run_inference_model_alias_to_the_configured_hash() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let configured = store.create_model(&model_input()).await.unwrap();
        let requested = ai::InferenceRequestedModel {
            model_id: "test-model".into(),
            ..Default::default()
        };

        let resolved =
            resolve_requested_model(&store, Some(&requested), Some("conversation"), None)
                .await
                .unwrap()
                .expect("resolved model");

        assert_eq!(resolved.model_id, configured.model_hash);
    }

    #[tokio::test]
    async fn run_inference_inherits_the_configured_context_window() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let mut input = model_input();
        input.context_window_tokens = Some(1_000_000);
        let configured = store.create_model(&input).await.unwrap();
        let assets = PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let registry = TransportRegistry::new(
            store,
            Arc::new(PendingProvider),
            PromptCompiler::new(assets),
        );
        let request = ai::RunInferenceInvokeModel {
            invocation_id: "invocation".into(),
            request: Some(ai::InferenceStreamRequest {
                messages: Vec::new(),
                tools: Vec::new(),
                model_id: Some(configured.model_hash.clone()),
                requested_model: Some(ai::InferenceRequestedModel {
                    model_id: "test-model".into(),
                    ..Default::default()
                }),
                conversation_id: Some("conversation".into()),
            }),
            ..Default::default()
        };

        let invocation = build_invocation(&registry, "run", &request, None)
            .await
            .unwrap();
        assert_eq!(
            invocation.request.model.context_window_tokens,
            Some(1_000_000)
        );
        registry.shutdown().await;
    }

    #[test]
    fn usage_reports_context_usage_and_window_to_cursor() {
        let usage = Usage {
            input_tokens: Some(355_861),
            context_input_tokens: Some(355_861),
            output_tokens: Some(125),
            total_tokens: Some(355_986),
            cache_read_tokens: Some(355_584),
            cache_write_tokens: Some(0),
            reasoning_tokens: Some(64),
        };
        let messages = response_messages(
            "invocation",
            &ModelEvent::Usage(usage),
            &mut HashMap::new(),
            Some(1_000_000),
        );
        assert_eq!(messages.len(), 2);

        let usage_message = messages[0]
            .message
            .as_ref()
            .and_then(|message| match message {
                ai::run_inference_server_message::Message::InvocationResponse(response) => {
                    response.response.as_ref()
                }
                _ => None,
            })
            .and_then(|response| match response.response.as_ref() {
                Some(ai::inference_stream_response::Response::Usage(usage)) => Some(usage),
                _ => None,
            })
            .expect("standard usage response");
        assert_eq!(usage_message.prompt_tokens, 355_861);
        assert_eq!(usage_message.completion_tokens, 125);
        assert_eq!(usage_message.total_tokens, Some(355_986));

        let extended_message = messages[1]
            .message
            .as_ref()
            .and_then(|message| match message {
                ai::run_inference_server_message::Message::InvocationResponse(response) => {
                    response.response.as_ref()
                }
                _ => None,
            })
            .and_then(|response| match response.response.as_ref() {
                Some(ai::inference_stream_response::Response::ExtendedUsage(usage)) => Some(usage),
                _ => None,
            })
            .expect("extended usage response");
        assert_eq!(extended_message.input_tokens, 355_861);
        assert_eq!(extended_message.context_input_tokens, Some(355_861));
        assert_eq!(extended_message.output_tokens, 125);
        assert_eq!(extended_message.cache_read_tokens, 355_584);
        assert_eq!(extended_message.reasoning_tokens, Some(64));
        assert_eq!(extended_message.max_tokens, 1_000_000);
    }

    #[tokio::test]
    async fn default_run_inference_model_inherits_the_plugin_fallback() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        store.create_model(&model_input()).await.unwrap();
        let requested = ai::InferenceRequestedModel {
            model_id: "default".into(),
            ..Default::default()
        };
        let fallback = ai::InferenceRequestedModel {
            model_id: "plugin:example/provider/model".into(),
            ..Default::default()
        };

        let resolved = resolve_requested_model(
            &store,
            Some(&requested),
            Some("conversation"),
            Some(&fallback),
        )
        .await
        .unwrap()
        .expect("resolved model");

        assert_eq!(resolved.model_id, fallback.model_id);
    }

    #[tokio::test]
    async fn emits_heartbeats_while_the_provider_is_waiting() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let assets = PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let registry = TransportRegistry::new(
            store,
            Arc::new(PendingProvider),
            PromptCompiler::new(assets),
        );
        let handle = registry.get_or_create("heartbeat-run").await.unwrap();
        let mut output = handle.subscribe();
        let cancellation = CancellationToken::new();
        let invocation = ModelInvocation {
            call_id: "call".into(),
            run_id: "run".into(),
            conversation_id: "conversation".into(),
            provider_call_index: 0,
            request: ModelRequest {
                prompt: PromptSpec {
                    instructions: String::new(),
                    tools: Vec::new(),
                },
                model: ModelSpec::new("test-model"),
                history: Vec::new(),
            },
        };
        let task = tokio::spawn(run_invocation(
            registry.clone(),
            handle,
            RunInferenceState::default(),
            "invocation".into(),
            invocation,
            cancellation.clone(),
        ));

        let invocation_id = tokio::time::timeout(std::time::Duration::from_secs(1), output.recv())
            .await
            .unwrap()
            .unwrap();
        let (_, payload) = connect::decode_frames(&invocation_id)
            .unwrap()
            .pop()
            .unwrap();
        let message = ai::RunInferenceServerMessage::decode(payload).unwrap();
        assert!(matches!(
            message.message,
            Some(ai::run_inference_server_message::Message::InvocationResponse(_))
        ));

        let heartbeat = tokio::time::timeout(std::time::Duration::from_secs(1), output.recv())
            .await
            .unwrap()
            .unwrap();
        let (_, payload) = connect::decode_frames(&heartbeat).unwrap().pop().unwrap();
        let message = ai::RunInferenceServerMessage::decode(payload).unwrap();
        assert!(matches!(
            message.message,
            Some(ai::run_inference_server_message::Message::Heartbeat(_))
        ));

        cancellation.cancel();
        task.await.unwrap();
        registry.shutdown().await;
    }

    #[tokio::test]
    async fn run_inference_reuses_a_cached_compaction_above_the_trigger() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let assets = PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let invocations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let registry = TransportRegistry::new(
            store,
            Arc::new(SummaryProvider {
                invocations: invocations.clone(),
            }),
            PromptCompiler::new(assets),
        );
        let state = RunInferenceState::default();
        let history = vec![text_message("current-user", Role::User, &"x".repeat(1_600))];
        let cached = CachedCompaction {
            prefix_len: 0,
            prefix_hash: history_prefix_hash(&[]),
            retained_context: None,
            summary: "s".repeat(2_000),
        };
        let already_compacted = cached_history(&history, &cached).unwrap();
        state.store_compaction("run", cached).await;

        let mut model = ModelSpec::new("test-model");
        model.context_window_tokens = Some(1_000);
        let invocation = ModelInvocation {
            call_id: "invocation".into(),
            run_id: "run".into(),
            conversation_id: "conversation".into(),
            provider_call_index: 0,
            request: ModelRequest {
                prompt: PromptSpec {
                    instructions: String::new(),
                    tools: Vec::new(),
                },
                model,
                history,
            },
        };
        let estimated =
            crate::model::estimate_context_tokens(&invocation.request.prompt, &already_compacted);
        assert!(estimated > crate::run::compaction::context_budget(1_000));
        assert!(estimated <= crate::run::compaction::context_limit(1_000));

        let compacted = compact_invocation(
            &registry,
            &state,
            invocation,
            false,
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .expect("cached compaction must be applied");
        assert_eq!(compacted.request.history, already_compacted);
        assert!(invocations.lock().await.is_empty());
        registry.shutdown().await;
    }

    #[tokio::test]
    async fn run_inference_preflight_compaction_reuses_the_cached_summary() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let assets = PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let invocations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let registry = TransportRegistry::new(
            store,
            Arc::new(SummaryProvider {
                invocations: invocations.clone(),
            }),
            PromptCompiler::new(assets),
        );
        let state = RunInferenceState::default();
        let history = vec![
            text_message("old-user", Role::User, &"x".repeat(2_000)),
            text_message("old-assistant", Role::Assistant, &"y".repeat(2_000)),
            text_message("request-context:latest", Role::User, "current rules"),
            text_message("current-user", Role::User, "finish the task"),
            text_message("current-assistant", Role::Assistant, "working"),
        ];
        let mut model = ModelSpec::new("test-model");
        model.context_window_tokens = Some(1_000);
        let invocation = ModelInvocation {
            call_id: "invocation".into(),
            run_id: "run".into(),
            conversation_id: "conversation".into(),
            provider_call_index: 0,
            request: ModelRequest {
                prompt: PromptSpec {
                    instructions: String::new(),
                    tools: Vec::new(),
                },
                model,
                history: history.clone(),
            },
        };

        let compacted = compact_invocation(
            &registry,
            &state,
            invocation,
            false,
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .expect("request must be compacted");
        assert_eq!(
            compacted.request.history[0].message_id,
            "request-context:latest"
        );
        assert!(compacted.request.history[1]
            .message_id
            .starts_with("runtime:summary:run-inference:"));
        assert_eq!(compacted.request.history.len(), 4);
        let summarized = invocations.lock().await;
        assert_eq!(summarized.len(), 1);
        assert_eq!(
            summarized[0].request.prompt.instructions,
            crate::run::compaction::INSTRUCTIONS
        );
        assert!(summarized[0].request.prompt.tools.is_empty());
        assert_eq!(
            summarized[0].request.history.last().unwrap().role,
            Role::User
        );
        drop(summarized);

        let mut next_history = history;
        next_history.push(text_message("new-tool", Role::Tool, "latest result"));
        let invocation = ModelInvocation {
            call_id: "next-invocation".into(),
            run_id: "run".into(),
            conversation_id: "conversation".into(),
            provider_call_index: 0,
            request: ModelRequest {
                prompt: PromptSpec {
                    instructions: String::new(),
                    tools: Vec::new(),
                },
                model: compacted.request.model,
                history: next_history,
            },
        };
        let compacted_again = compact_invocation(
            &registry,
            &state,
            invocation,
            false,
            &CancellationToken::new(),
        )
        .await
        .unwrap()
        .expect("cached summary must be reused");
        assert_eq!(invocations.lock().await.len(), 1);
        assert_eq!(
            compacted_again.request.history.last().unwrap().message_id,
            "new-tool"
        );
        registry.shutdown().await;
    }

    #[tokio::test]
    async fn run_inference_compacts_after_the_new_provider_context_error() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let assets = PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let invocations = Arc::new(tokio::sync::Mutex::new(Vec::new()));
        let provider = Arc::new(OverflowThenSummaryProvider {
            invocations: invocations.clone(),
            calls: Arc::new(AtomicUsize::new(0)),
        });
        let registry = TransportRegistry::new(store, provider, PromptCompiler::new(assets));
        let handle = registry.get_or_create("overflow-run").await.unwrap();
        let mut output = handle.subscribe();
        let mut model = ModelSpec::new("test-model");
        model.context_window_tokens = Some(1_000);
        let invocation = ModelInvocation {
            call_id: "invocation".into(),
            run_id: "overflow-run".into(),
            conversation_id: "conversation".into(),
            provider_call_index: 0,
            request: ModelRequest {
                prompt: PromptSpec {
                    instructions: String::new(),
                    tools: Vec::new(),
                },
                model,
                history: vec![
                    text_message("old-user", Role::User, "old request"),
                    text_message("old-assistant", Role::Assistant, "old answer"),
                    text_message("request-context:latest", Role::User, "current rules"),
                    text_message("current-user", Role::User, "continue"),
                ],
            },
        };
        let state = RunInferenceState::default();
        let task = tokio::spawn(run_invocation(
            registry.clone(),
            handle,
            state,
            "invocation".into(),
            invocation,
            CancellationToken::new(),
        ));

        let end = loop {
            let frame = tokio::time::timeout(std::time::Duration::from_secs(1), output.recv())
                .await
                .unwrap()
                .unwrap();
            let (_, payload) = connect::decode_frames(&frame).unwrap().pop().unwrap();
            let message = ai::RunInferenceServerMessage::decode(payload).unwrap();
            if let Some(ai::run_inference_server_message::Message::InvocationEnd(end)) =
                message.message
            {
                break end;
            }
        };
        assert!(end.error.is_none());
        task.await.unwrap();
        let invocations = invocations.lock().await;
        assert_eq!(invocations.len(), 3);
        assert_eq!(invocations[2].call_id, "invocation:retry-1");
        assert!(invocations[1].request.prompt.tools.is_empty());
        assert!(invocations[2].request.history.iter().any(|message| {
            message
                .message_id
                .starts_with("runtime:summary:run-inference:")
        }));
        registry.shutdown().await;
    }

    #[tokio::test]
    async fn forwards_client_heartbeats_to_the_sse_stream() {
        let directory = tempfile::tempdir().unwrap();
        let store = Store::connect(&format!(
            "sqlite://{}",
            directory.path().join("test.db").display()
        ))
        .await
        .unwrap();
        let assets = PromptAssets::load(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("prompt/cursor")
                .as_path(),
        )
        .unwrap();
        let registry = TransportRegistry::new(
            store,
            Arc::new(PendingProvider),
            PromptCompiler::new(assets),
        );
        let request_id = "client-heartbeat";
        let handle = registry.get_or_create(request_id).await.unwrap();
        let mut output = handle.subscribe();

        append(
            &registry,
            &RunInferenceState::default(),
            request_id.into(),
            1,
            ai::RunInferenceClientMessage {
                message: Some(ai::run_inference_client_message::Message::ClientHeartbeat(
                    ai::RunInferenceClientHeartbeat {},
                )),
            },
            None,
        )
        .await
        .unwrap();

        let heartbeat = tokio::time::timeout(std::time::Duration::from_secs(1), output.recv())
            .await
            .unwrap()
            .unwrap();
        let (_, payload) = connect::decode_frames(&heartbeat).unwrap().pop().unwrap();
        let message = ai::RunInferenceServerMessage::decode(payload).unwrap();
        assert!(matches!(
            message.message,
            Some(ai::run_inference_server_message::Message::Heartbeat(_))
        ));

        registry.shutdown().await;
    }

    fn compressed_gzip(request: &ai::InferenceStreamRequest) -> ai::RunInferenceInvokeModel {
        let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        encoder
            .write_all(&request.encode_to_vec())
            .expect("encode stream request");
        let data = encoder.finish().expect("finish gzip");
        ai::RunInferenceInvokeModel {
            invocation_id: "invocation-1".into(),
            request: None,
            config_fingerprint: Vec::new(),
            compressed_request: Some(ai::RunInferenceCompressedRequest {
                encoding: ai::run_inference_request_encoding::Encoding::Gzip as i32,
                decoded_size: request.encoded_len() as u32,
                data,
            }),
        }
    }

    #[test]
    fn decompresses_gzip_invoke_model_request() {
        let original = ai::InferenceStreamRequest {
            messages: vec![ai::InferenceCoreMessage {
                role: 1,
                content: Some(ai::inference_core_message::Content::Text(
                    "hello byok".into(),
                )),
                tool_calls: Vec::new(),
                reasoning_parts: Vec::new(),
                model_provider_message_id: None,
            }],
            tools: Vec::new(),
            model_id: Some("2ac720b73432b262".into()),
            requested_model: None,
            conversation_id: Some("captured-conversation".into()),
        };
        let request = compressed_gzip(&original);
        let decoded = decompress_stream_request(&request).expect("gzip request must decode");
        assert_eq!(decoded.model_id.as_deref(), Some("2ac720b73432b262"));
        assert_eq!(decoded.messages.len(), 1);
        assert!(matches!(
            decoded.messages[0].content,
            Some(ai::inference_core_message::Content::Text(ref text)) if text == "hello byok"
        ));
    }

    #[test]
    fn unwraps_cursor_tool_json_schema() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {"path": {"type": "string"}},
            "required": ["path"]
        });

        assert_eq!(
            unwrap_cursor_json_schema(serde_json::json!({"jsonSchema": schema})),
            schema
        );
        assert_eq!(
            unwrap_cursor_json_schema(serde_json::json!({"json_schema": schema})),
            schema
        );
    }

    #[test]
    fn leaves_standard_tool_json_schema_unchanged() {
        let schema = serde_json::json!({
            "type": "object",
            "properties": {"path": {"type": "string"}}
        });

        assert_eq!(unwrap_cursor_json_schema(schema.clone()), schema);
    }

    #[test]
    fn cursor_tool_schema_numbers_remain_json_integers() {
        let number = |value| ProstValue {
            kind: Some(Kind::NumberValue(value)),
        };
        let schema = Struct {
            fields: BTreeMap::from([
                (
                    "type".into(),
                    ProstValue {
                        kind: Some(Kind::StringValue("object".into())),
                    },
                ),
                (
                    "properties".into(),
                    ProstValue {
                        kind: Some(Kind::StructValue(Struct {
                            fields: BTreeMap::from([(
                                "todos".into(),
                                ProstValue {
                                    kind: Some(Kind::StructValue(Struct {
                                        fields: BTreeMap::from([("minItems".into(), number(2.0))]),
                                    })),
                                },
                            )]),
                        })),
                    },
                ),
            ]),
        };
        let tools = convert_tools(&[ai::InferenceAgentTool {
            name: "TodoWrite".into(),
            description: String::new(),
            parameters: Some(schema),
        }]);

        assert_eq!(
            tools[0].parameters.to_string(),
            r#"{"properties":{"todos":{"minItems":2}},"type":"object"}"#
        );
    }

    #[test]
    fn decodes_cursor_image_data_url() {
        let image = ai::InferenceImagePart {
            data: "data:image/png;base64,aGVsbG8=".into(),
            mime_type: Some("image/jpeg".into()),
        };

        assert!(matches!(
            image_content(&image).expect("image must decode"),
            Some(ContentPart::Image { mime_type, data })
                if mime_type == "image/png" && data == b"hello"
        ));
    }

    #[test]
    fn decodes_cursor_raw_base64_image() {
        let image = ai::InferenceImagePart {
            data: "aGVsbG8=".into(),
            mime_type: Some("image/webp".into()),
        };

        assert!(matches!(
            image_content(&image).expect("image must decode"),
            Some(ContentPart::Image { mime_type, data })
                if mime_type == "image/webp" && data == b"hello"
        ));
    }

    #[test]
    fn skips_empty_cursor_image() {
        let image = ai::InferenceImagePart {
            data: "data:image/jpeg;base64,".into(),
            mime_type: Some("image/jpeg".into()),
        };

        assert!(image_content(&image)
            .expect("empty image is valid")
            .is_none());
    }

    #[test]
    fn rejects_malformed_cursor_image() {
        let image = ai::InferenceImagePart {
            data: "data:image/jpeg;base64,not base64".into(),
            mime_type: Some("image/jpeg".into()),
        };

        assert!(matches!(image_content(&image), Err(Error::Protocol(_))));
    }
}
