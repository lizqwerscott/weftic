//! Wire transports: our chat types in, OpenAI-shaped JSON out.
//!
//! Two APIs are supported: Chat Completions (the portable one) and Responses
//! (which accepts images inside a tool result, and is what DeepSeek's own
//! models speak). Everything provider-specific lives in this file.

use std::collections::{BTreeMap, VecDeque};
use std::pin::Pin;

use async_openai::Client;
use async_openai::config::OpenAIConfig;
use async_openai::types::chat::{
    ChatCompletionRequestMessage, CreateChatCompletionRequestArgs,
    CreateChatCompletionStreamResponse,
};
use async_openai::types::responses::{
    CreateResponse, CreateResponseArgs, InputItem, InputParam, OutputItem, ResponseError,
    ResponseErrorCode, ResponseStreamEvent,
};
use async_openai::types::stream::StreamResponse;
use futures::{Stream, StreamExt, stream};
use serde::Deserialize;
use serde_json::{Value, json};

use super::types::*;
use super::{ChatEventStream, Error, Result};

/// Which OpenAI-shaped API a provider speaks.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Api {
    /// `POST /chat/completions`.
    #[default]
    ChatCompletions,
    /// `POST /responses` — required for images inside tool results.
    Responses,
}

/// A configured provider endpoint.
pub struct Transport {
    client: Client<OpenAIConfig>,
    api: Api,
    base_url: String,
    api_key: Option<String>,
}

impl Transport {
    pub fn new(base_url: impl Into<String>, api_key: Option<String>, api: Api) -> Self {
        let base_url = base_url.into();
        let mut config = OpenAIConfig::new().with_api_base(base_url.clone());
        if let Some(api_key) = &api_key {
            config = config.with_api_key(api_key.clone());
        }
        Self {
            client: Client::with_config(config),
            api,
            base_url,
            api_key,
        }
    }

    pub fn api(&self) -> Api {
        self.api
    }

    /// The provider's file store, when this API has one. Chat Completions cannot
    /// address an uploaded file, so only Responses answers `Some`.
    pub fn files_client(&self) -> Option<crate::llm::files::FilesClient> {
        (self.api == Api::Responses).then(|| {
            crate::llm::files::FilesClient::new(self.base_url.clone(), self.api_key.clone())
        })
    }

    /// Start a streamed completion.
    pub async fn stream<'a>(
        &'a self,
        model: &'a str,
        request: ChatRequest,
        options: &ChatOptions,
    ) -> Result<ChatEventStream<'a>> {
        let options = options.clone();
        match self.api {
            Api::ChatCompletions => {
                let body = build_chat_request(model, request, &options)?;
                // Raw JSON chunks: this SDK's chat types have no
                // `reasoning_content` field, so the thinking is read from the
                // wire in `ChatAccumulator` before the typed decode drops it.
                let inner = self
                    .client
                    .chat()
                    .create_stream_byot::<Value, Value>(body)
                    .await?;
                Ok(Box::pin(chat_events(inner, options)))
            }
            Api::Responses => {
                let body = build_response_request(model, request, &options)?;
                // Raw JSON events: a type the pinned SDK does not know about
                // must not fail the call, so decoding happens in
                // `lenient_events` where an unreadable event can be skipped.
                let inner = self
                    .client
                    .responses()
                    .create_stream_byot::<CreateResponse, Value>(body)
                    .await?;
                Ok(Box::pin(response_events(
                    Box::pin(lenient_events(inner)),
                    options,
                )))
            }
        }
    }
}

// region:    --- Chat Completions request

/// The request body as raw JSON: the typed message types cannot carry
/// `reasoning_content`, so the messages are re-attached after the builder
/// serializes everything else.
fn build_chat_request(model: &str, request: ChatRequest, options: &ChatOptions) -> Result<Value> {
    let mut messages: Vec<Value> = Vec::new();
    if let Some(system) = &request.system {
        messages.push(json!({ "role": "system", "content": system }));
    }
    for message in request.messages {
        messages.extend(chat_message_values(message)?);
    }
    // Validation only: unknown keys (`reasoning_content`) are ignored here and
    // the raw array is put back into the body below.
    let typed: Vec<ChatCompletionRequestMessage> =
        serde_json::from_value(Value::Array(messages.clone()))?;

    let mut builder = CreateChatCompletionRequestArgs::default();
    builder.model(model.to_string());
    builder.messages(typed);
    builder.stream(true);
    builder.stream_options(async_openai::types::chat::ChatCompletionStreamOptions {
        include_usage: Some(true),
        ..Default::default()
    });

    if let Some(temperature) = options.temperature {
        builder.temperature(temperature as f32);
    }
    if let Some(max_tokens) = options.max_tokens {
        builder.max_completion_tokens(max_tokens);
    }
    if let Some(top_p) = options.top_p {
        builder.top_p(top_p as f32);
    }
    if let Some(effort) = options.reasoning_effort {
        builder.reasoning_effort(chat_effort(effort));
    }
    if let Some(tools) = &request.tools {
        let tools: Vec<async_openai::types::chat::ChatCompletionTools> =
            serde_json::from_value(Value::Array(tools.iter().map(chat_tool_value).collect()))?;
        builder.tools(tools);
    }

    let mut body = serde_json::to_value(
        builder
            .build()
            .map_err(|error| Error::invalid(error.to_string()))?,
    )?;
    body["messages"] = Value::Array(messages);
    Ok(body)
}

fn chat_effort(effort: ReasoningEffort) -> async_openai::types::chat::ReasoningEffort {
    use async_openai::types::chat::ReasoningEffort as ChatEffort;
    match effort {
        ReasoningEffort::None => ChatEffort::None,
        ReasoningEffort::Minimal => ChatEffort::Minimal,
        ReasoningEffort::Low => ChatEffort::Low,
        ReasoningEffort::Medium => ChatEffort::Medium,
        ReasoningEffort::High | ReasoningEffort::XHigh | ReasoningEffort::Max => ChatEffort::High,
        ReasoningEffort::Budget(_) => ChatEffort::High,
    }
}

/// One message may expand into several wire messages: a tool turn carries one
/// message per tool result.
fn chat_message_values(message: ChatMessage) -> Result<Vec<Value>> {
    match message.role {
        ChatRole::System => Ok(vec![json!({
            "role": "system",
            "content": message.content.joined_texts(),
        })]),
        ChatRole::User => {
            let mut parts = Vec::new();
            for part in message.content {
                match part {
                    ContentPart::Text(text) => parts.push(json!({ "type": "text", "text": text })),
                    ContentPart::Binary(binary) if binary.is_image() => {
                        // An upload is named by id, which this API cannot do;
                        // the engine keeps uploads on the Responses path.
                        if binary.file_id().is_some() {
                            return Err(Error::invalid(
                                "chat completions cannot address an uploaded file; send the bytes",
                            ));
                        }
                        parts.push(json!({
                            "type": "image_url",
                            "image_url": { "url": binary.into_url() },
                        }))
                    }
                    ContentPart::Binary(binary) => {
                        return Err(Error::invalid(format!(
                            "chat completions cannot carry {} input",
                            binary.content_type
                        )));
                    }
                    _ => {}
                }
            }
            Ok(vec![json!({ "role": "user", "content": parts })])
        }
        ChatRole::Assistant => {
            let mut texts = Vec::new();
            let mut calls = Vec::new();
            let mut reasoning = Vec::new();
            for part in message.content {
                match part {
                    ContentPart::Text(text) => texts.push(text),
                    ContentPart::ReasoningContent(text) => reasoning.push(text),
                    ContentPart::ToolCall(call) => calls.push(json!({
                        "id": call.call_id,
                        "type": "function",
                        "function": {
                            "name": call.fn_name,
                            "arguments": arguments_json(&call.fn_arguments),
                        },
                    })),
                    _ => {}
                }
            }

            let content = if texts.is_empty() {
                Value::Null
            } else {
                Value::String(texts.join(""))
            };
            let mut value = json!({ "role": "assistant", "content": content });
            if !reasoning.is_empty() {
                // A thinking model's next turn must see the reasoning it
                // produced; DeepSeek's chat API rejects the tool loop outright
                // when it is missing. Providers that never emit it (so nothing
                // is stored) never get the key either.
                value["reasoning_content"] = Value::String(reasoning.join(""));
            }
            if !calls.is_empty() {
                value["tool_calls"] = Value::Array(calls);
            }
            Ok(vec![value])
        }
        ChatRole::Tool => {
            let mut messages = Vec::new();
            for response in message.content.into_tool_responses() {
                messages.push(json!({
                    "role": "tool",
                    "tool_call_id": response.call_id,
                    "content": response.content,
                }));
            }
            Ok(messages)
        }
    }
}

fn chat_tool_value(tool: &Tool) -> Value {
    json!({
        "type": "function",
        "function": {
            "name": tool.name.as_str(),
            "description": tool.description,
            "parameters": tool.schema.clone().unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
            "strict": tool.strict,
        },
    })
}

fn arguments_json(arguments: &Value) -> String {
    match arguments {
        Value::String(text) => text.clone(),
        other => serde_json::to_string(other).unwrap_or_else(|_| "{}".to_string()),
    }
}

// endregion: --- Chat Completions request

// region:    --- Chat Completions stream

#[derive(Default)]
struct PendingCall {
    id: String,
    name: String,
    arguments: String,
}

#[derive(Default)]
struct ChatAccumulator {
    text: String,
    reasoning: String,
    calls: BTreeMap<u32, PendingCall>,
    usage: Option<Usage>,
    stop: Option<StopReason>,
    response_id: Option<String>,
}

impl ChatAccumulator {
    fn absorb(&mut self, chunk: Value, out: &mut VecDeque<Result<ChatStreamEvent>>) {
        // Read before the typed decode: this SDK's chat types have no field for
        // it, so the accumulated reasoning would otherwise be thrown away.
        if let Some(reasoning) = chunk_reasoning(&chunk) {
            self.reasoning.push_str(&reasoning);
            out.push_back(Ok(ChatStreamEvent::ReasoningChunk(StreamChunk {
                content: reasoning,
            })));
        }

        let chunk: CreateChatCompletionStreamResponse = match serde_json::from_value(chunk) {
            Ok(chunk) => chunk,
            Err(error) => {
                out.push_back(Err(Error::from(error)));
                return;
            }
        };

        if !chunk.id.is_empty() {
            self.response_id = Some(chunk.id.clone());
        }
        if let Some(usage) = chunk.usage {
            self.usage = Some(usage_from_chat(usage));
        }

        for choice in chunk.choices {
            if let Some(content) = choice.delta.content
                && !content.is_empty()
            {
                self.text.push_str(&content);
                out.push_back(Ok(ChatStreamEvent::Chunk(StreamChunk { content })));
            }
            if let Some(calls) = choice.delta.tool_calls {
                for call in calls {
                    let entry = self.calls.entry(call.index).or_default();
                    if let Some(id) = call.id {
                        entry.id = id;
                    }
                    if let Some(function) = call.function {
                        if let Some(name) = function.name {
                            entry.name.push_str(&name);
                        }
                        if let Some(arguments) = function.arguments {
                            entry.arguments.push_str(&arguments);
                            out.push_back(Ok(ChatStreamEvent::ToolCallArgsChunk(
                                ToolCallArgsChunk {
                                    index: call.index as usize,
                                    name: entry.name.clone(),
                                    delta: arguments,
                                },
                            )));
                        }
                    }
                }
            }
            if let Some(reason) = choice.finish_reason {
                self.stop = Some(stop_from_chat(reason));
            }
        }
    }

    fn finish(&mut self, out: &mut VecDeque<Result<ChatStreamEvent>>) {
        let calls: Vec<ToolCall> = self
            .calls
            .values()
            .filter(|call| !call.name.is_empty())
            .map(|call| ToolCall {
                call_id: call.id.clone(),
                fn_name: call.name.clone(),
                fn_arguments: parse_arguments(&call.arguments),
                thought_signatures: None,
            })
            .collect();

        if !calls.is_empty() && !matches!(self.stop, Some(StopReason::ToolCall(_))) {
            self.stop = Some(StopReason::ToolCall("tool_calls".to_string()));
        }

        for call in &calls {
            out.push_back(Ok(ChatStreamEvent::ToolCallChunk(ToolCallChunk {
                tool_call: call.clone(),
            })));
        }

        out.push_back(Ok(ChatStreamEvent::End(StreamEnd {
            captured_usage: self.usage.clone(),
            captured_stop_reason: self.stop.clone(),
            captured_content: (!self.text.is_empty())
                .then(|| MessageContent::from_text(&self.text)),
            captured_reasoning_content: (!self.reasoning.is_empty())
                .then(|| self.reasoning.clone()),
            captured_response_id: self.response_id.clone(),
            tool_calls: calls,
            thought_signatures: Vec::new(),
        })));
    }
}

/// The model's thinking carried by one streamed chunk. Providers disagree on
/// the key: `reasoning_content` for DeepSeek, llama.cpp, vLLM, Kimi and GLM,
/// `reasoning` for OpenRouter-shaped gateways.
fn chunk_reasoning(chunk: &Value) -> Option<String> {
    let choices = chunk.get("choices")?.as_array()?;
    let mut reasoning = String::new();
    for choice in choices {
        let delta = &choice["delta"];
        for key in ["reasoning_content", "reasoning"] {
            if let Some(text) = delta.get(key).and_then(Value::as_str) {
                reasoning.push_str(text);
            }
        }
    }
    (!reasoning.is_empty()).then_some(reasoning)
}

fn chat_events(
    inner: StreamResponse<Value>,
    _options: ChatOptions,
) -> impl Stream<Item = Result<ChatStreamEvent>> {
    struct State {
        acc: ChatAccumulator,
        out: VecDeque<Result<ChatStreamEvent>>,
        done: bool,
    }

    let state = State {
        acc: ChatAccumulator::default(),
        out: VecDeque::new(),
        done: false,
    };

    stream::unfold((inner, state), |(mut inner, mut state)| async move {
        loop {
            if let Some(event) = state.out.pop_front() {
                return Some((event, (inner, state)));
            }
            if state.done {
                return None;
            }
            match inner.next().await {
                Some(Ok(chunk)) => state.acc.absorb(chunk, &mut state.out),
                Some(Err(error)) => {
                    state.done = true;
                    state.out.push_back(Err(Error::from(error)));
                }
                None => {
                    state.done = true;
                    state.acc.finish(&mut state.out);
                }
            }
        }
    })
}

fn usage_from_chat(usage: async_openai::types::chat::CompletionUsage) -> Usage {
    Usage {
        prompt_tokens: Some(usage.prompt_tokens as i32),
        prompt_tokens_details: usage
            .prompt_tokens_details
            .map(|details| PromptTokensDetails {
                cached_tokens: details.cached_tokens.map(|tokens| tokens as i32),
                audio_tokens: details.audio_tokens.map(|tokens| tokens as i32),
                ..Default::default()
            }),
        completion_tokens: Some(usage.completion_tokens as i32),
        completion_tokens_details: usage.completion_tokens_details.map(|details| {
            CompletionTokensDetails {
                accepted_prediction_tokens: details
                    .accepted_prediction_tokens
                    .map(|tokens| tokens as i32),
                rejected_prediction_tokens: details
                    .rejected_prediction_tokens
                    .map(|tokens| tokens as i32),
                reasoning_tokens: details.reasoning_tokens.map(|tokens| tokens as i32),
                audio_tokens: details.audio_tokens.map(|tokens| tokens as i32),
            }
        }),
        total_tokens: Some(usage.total_tokens as i32),
    }
}

fn stop_from_chat(reason: async_openai::types::chat::FinishReason) -> StopReason {
    use async_openai::types::chat::FinishReason;
    match reason {
        FinishReason::Stop => StopReason::Completed("stop".to_string()),
        FinishReason::Length => StopReason::MaxTokens("length".to_string()),
        FinishReason::ToolCalls => StopReason::ToolCall("tool_calls".to_string()),
        FinishReason::ContentFilter => StopReason::ContentFilter("content_filter".to_string()),
        FinishReason::FunctionCall => StopReason::ToolCall("function_call".to_string()),
    }
}

fn parse_arguments(arguments: &str) -> Value {
    if arguments.is_empty() {
        return Value::Object(Default::default());
    }
    serde_json::from_str(arguments).unwrap_or_else(|_| Value::String(arguments.to_string()))
}

// endregion: --- Chat Completions stream

// region:    --- Responses request

fn build_response_request(
    model: &str,
    request: ChatRequest,
    options: &ChatOptions,
) -> Result<async_openai::types::responses::CreateResponse> {
    let mut items: Vec<Value> = Vec::new();
    for message in request.messages {
        items.extend(response_input_values(message)?);
    }
    repair_legacy_call_ids(&mut items);
    let input_items: Vec<InputItem> = serde_json::from_value(Value::Array(items))?;

    let mut builder = CreateResponseArgs::default();
    builder.model(model.to_string());
    builder.input(InputParam::Items(input_items));
    builder.stream(true);
    builder.store(false);

    if let Some(system) = &request.system {
        builder.instructions(system.clone());
    }
    if let Some(max_tokens) = options.max_tokens {
        builder.max_output_tokens(max_tokens);
    }
    if let Some(temperature) = options.temperature {
        builder.temperature(temperature as f32);
    }
    if let Some(effort) = options.reasoning_effort.and_then(response_effort) {
        let reasoning: async_openai::types::responses::Reasoning =
            serde_json::from_value(json!({ "effort": effort }))?;
        builder.reasoning(reasoning);
    }
    if let Some(tools) = &request.tools {
        let tools: Vec<async_openai::types::responses::Tool> = serde_json::from_value(
            Value::Array(tools.iter().map(response_tool_value).collect()),
        )?;
        builder.tools(tools);
    }

    builder
        .build()
        .map_err(|error| Error::invalid(error.to_string()))
}

/// Transcripts written before the stream accumulator kept the provider's
/// `call_id` hold tool calls with an empty id. The Responses API rejects an
/// empty `call_id`, which would poison every later request that replays such a
/// history, so pair each legacy call with its output using a stable synthetic
/// id. Calls that already have an id are left untouched.
fn repair_legacy_call_ids(items: &mut [Value]) {
    let mut pending: VecDeque<String> = VecDeque::new();
    let mut seq = 0usize;
    for item in items {
        match item.get("type").and_then(Value::as_str) {
            Some("function_call") => {
                if item
                    .get("call_id")
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty)
                {
                    seq += 1;
                    let id = format!("call_legacy_{seq}");
                    item["call_id"] = Value::String(id.clone());
                    pending.push_back(id);
                }
            }
            Some("function_call_output") => {
                if item
                    .get("call_id")
                    .and_then(Value::as_str)
                    .is_none_or(str::is_empty)
                    && let Some(id) = pending.pop_front()
                {
                    item["call_id"] = Value::String(id);
                }
            }
            _ => {}
        }
    }
}

fn response_effort(effort: ReasoningEffort) -> Option<&'static str> {
    match effort {
        ReasoningEffort::None => Some("none"),
        ReasoningEffort::Minimal => Some("minimal"),
        ReasoningEffort::Low => Some("low"),
        ReasoningEffort::Medium => Some("medium"),
        ReasoningEffort::High => Some("high"),
        ReasoningEffort::XHigh => Some("xhigh"),
        ReasoningEffort::Max => Some("max"),
        ReasoningEffort::Budget(_) => None,
    }
}

fn response_tool_value(tool: &Tool) -> Value {
    json!({
        "type": "function",
        "name": tool.name.as_str(),
        "description": tool.description,
        "parameters": tool.schema.clone().unwrap_or_else(|| json!({ "type": "object", "properties": {} })),
        "strict": tool.strict,
    })
}

/// One image the provider should look at. An upload is named by `file_id`; the
/// bytes are named by `image_url`, which is either the original URL or a data
/// URL. The two are mutually exclusive on the wire, so exactly one goes out.
fn response_image_value(binary: Binary) -> Value {
    if let Some(file_id) = binary.file_id().map(str::to_string) {
        return json!({
            "type": "input_image",
            "file_id": file_id,
            "detail": "auto",
        });
    }
    json!({
        "type": "input_image",
        "image_url": binary.into_url(),
        "detail": "auto",
    })
}

/// One attachment inside a `function_call_output`. The Responses API takes
/// images and files there, which is why a tool no longer needs a detour
/// through a synthetic user message.
fn response_attachment_value(part: ContentPart) -> Option<Value> {
    match part {
        ContentPart::Text(text) => Some(json!({ "type": "input_text", "text": text })),
        ContentPart::Binary(binary) if binary.is_image() => Some(response_image_value(binary)),
        ContentPart::Binary(binary) => Some(json!({
            "type": "input_file",
            "filename": binary.name.clone().unwrap_or_else(|| "attachment".to_string()),
            "file_data": binary.into_url(),
        })),
        _ => None,
    }
}

/// A tool turn expands into one `function_call_output` item per result.
fn response_input_values(message: ChatMessage) -> Result<Vec<Value>> {
    match message.role {
        ChatRole::System | ChatRole::User => {
            let role = if message.role == ChatRole::System {
                "system"
            } else {
                "user"
            };
            let mut parts = Vec::new();
            let mut only_text = true;
            let mut text = String::new();
            for part in message.content {
                match part {
                    ContentPart::Text(content) => {
                        text.push_str(&content);
                        parts.push(json!({ "type": "input_text", "text": content }));
                    }
                    ContentPart::Binary(binary) if binary.is_image() => {
                        only_text = false;
                        parts.push(response_image_value(binary));
                    }
                    ContentPart::Binary(binary) => {
                        only_text = false;
                        parts.push(json!({
                            "type": "input_file",
                            "file_data": binary.into_url(),
                        }));
                    }
                    _ => {}
                }
            }

            let content = if only_text {
                Value::String(text)
            } else {
                Value::Array(parts)
            };
            Ok(vec![
                json!({ "type": "message", "role": role, "content": content }),
            ])
        }
        ChatRole::Assistant => {
            let mut items = Vec::new();
            let mut text = String::new();
            for part in message.content {
                match part {
                    ContentPart::Text(content) => text.push_str(&content),
                    ContentPart::ToolCall(call) => items.push(json!({
                        "type": "function_call",
                        "call_id": call.call_id,
                        "name": call.fn_name,
                        "arguments": arguments_json(&call.fn_arguments),
                    })),
                    _ => {}
                }
            }
            if !text.is_empty() {
                items.insert(
                    0,
                    json!({ "type": "message", "role": "assistant", "content": text }),
                );
            }
            Ok(items)
        }
        ChatRole::Tool => {
            let mut items = Vec::new();
            for response in message.content.into_tool_responses() {
                let output = if response.attachments.is_empty() {
                    json!(response.content)
                } else {
                    let mut parts = vec![json!({ "type": "input_text", "text": response.content })];
                    for attachment in response.attachments {
                        if let Some(value) = response_attachment_value(attachment) {
                            parts.push(value);
                        }
                    }
                    json!(parts)
                };
                items.push(json!({
                    "type": "function_call_output",
                    "call_id": response.call_id,
                    "output": output,
                }));
            }
            Ok(items)
        }
    }
}

// endregion: --- Responses request

// region:    --- Responses stream

#[derive(Default)]
struct ResponseCall {
    call_id: String,
    name: String,
    arguments: String,
}

#[derive(Default)]
struct ResponseAccumulator {
    text: String,
    reasoning: String,
    calls: BTreeMap<u32, ResponseCall>,
    usage: Option<Usage>,
    stop: Option<StopReason>,
    response_id: Option<String>,
}

impl ResponseAccumulator {
    fn absorb(&mut self, event: ResponseStreamEvent, out: &mut VecDeque<Result<ChatStreamEvent>>) {
        match event {
            ResponseStreamEvent::ResponseOutputItemAdded(event) => {
                if let OutputItem::FunctionCall(call) = event.item {
                    let entry = self.calls.entry(event.output_index).or_default();
                    entry.call_id = call.call_id;
                    entry.name = call.name;
                }
            }
            ResponseStreamEvent::ResponseOutputItemDone(event) => match event.item {
                OutputItem::FunctionCall(call) => {
                    let entry = self.calls.entry(event.output_index).or_default();
                    entry.call_id = call.call_id;
                    entry.name = call.name;
                    entry.arguments = call.arguments;
                }
                OutputItem::Message(message) if self.text.is_empty() => {
                    for content in message.content {
                        if let async_openai::types::responses::OutputMessageContent::OutputText(
                            text,
                        ) = content
                        {
                            self.text.push_str(&text.text);
                        }
                    }
                }
                _ => {}
            },
            ResponseStreamEvent::ResponseOutputTextDelta(event) => {
                if !event.delta.is_empty() {
                    self.text.push_str(&event.delta);
                    out.push_back(Ok(ChatStreamEvent::Chunk(StreamChunk {
                        content: event.delta,
                    })));
                }
            }
            ResponseStreamEvent::ResponseReasoningSummaryTextDelta(event) => {
                if !event.delta.is_empty() {
                    self.reasoning.push_str(&event.delta);
                    out.push_back(Ok(ChatStreamEvent::ReasoningChunk(StreamChunk {
                        content: event.delta,
                    })));
                }
            }
            ResponseStreamEvent::ResponseReasoningTextDelta(event) => {
                if !event.delta.is_empty() {
                    self.reasoning.push_str(&event.delta);
                    out.push_back(Ok(ChatStreamEvent::ReasoningChunk(StreamChunk {
                        content: event.delta,
                    })));
                }
            }
            ResponseStreamEvent::ResponseFunctionCallArgumentsDelta(event) => {
                let entry = self.calls.entry(event.output_index).or_default();
                entry.arguments.push_str(&event.delta);
                out.push_back(Ok(ChatStreamEvent::ToolCallArgsChunk(ToolCallArgsChunk {
                    index: event.output_index as usize,
                    name: entry.name.clone(),
                    delta: event.delta,
                })));
            }
            ResponseStreamEvent::ResponseFunctionCallArgumentsDone(event) => {
                let entry = self.calls.entry(event.output_index).or_default();
                entry.arguments = event.arguments;
            }
            ResponseStreamEvent::ResponseCompleted(event) => {
                self.response_id = Some(event.response.id.clone());
                self.usage = event.response.usage.map(usage_from_response);
            }
            ResponseStreamEvent::ResponseIncomplete(event) => {
                self.response_id = Some(event.response.id.clone());
                self.usage = event.response.usage.map(usage_from_response);
                self.stop = Some(StopReason::MaxTokens("incomplete".to_string()));
            }
            ResponseStreamEvent::ResponseFailed(event) => {
                out.push_back(Err(response_failure(event.response.error)));
            }
            ResponseStreamEvent::ResponseError(event) => {
                // The provider reported a problem mid-stream. Reporting it as
                // a stream error (retryable) keeps the real reason instead of
                // letting the answer end empty and be read as "said nothing".
                let code = event.code.as_deref().unwrap_or("unknown");
                out.push_back(Err(Error::stream(format!(
                    "provider reported a stream error ({code}): {}",
                    event.message
                ))));
            }
            _ => {}
        }
    }

    fn finish(&mut self, out: &mut VecDeque<Result<ChatStreamEvent>>) {
        let calls: Vec<ToolCall> = self
            .calls
            .values()
            .filter(|call| !call.name.is_empty())
            .enumerate()
            .map(|(index, call)| ToolCall {
                // The provider's call id is what ties the next request's
                // `function_call_output` to this call; dropping it makes the
                // follow-up request invalid. Only synthesize one when the
                // stream never supplied it.
                call_id: if call.call_id.is_empty() {
                    format!("call_{index}")
                } else {
                    call.call_id.clone()
                },
                fn_name: call.name.clone(),
                fn_arguments: parse_arguments(&call.arguments),
                thought_signatures: None,
            })
            .collect();

        if !calls.is_empty() && self.stop.is_none() {
            self.stop = Some(StopReason::ToolCall("tool_calls".to_string()));
        }

        for call in &calls {
            out.push_back(Ok(ChatStreamEvent::ToolCallChunk(ToolCallChunk {
                tool_call: call.clone(),
            })));
        }

        out.push_back(Ok(ChatStreamEvent::End(StreamEnd {
            captured_usage: self.usage.clone(),
            captured_stop_reason: self.stop.clone(),
            captured_content: (!self.text.is_empty())
                .then(|| MessageContent::from_text(&self.text)),
            captured_reasoning_content: (!self.reasoning.is_empty())
                .then(|| self.reasoning.clone()),
            captured_response_id: self.response_id.clone(),
            tool_calls: calls,
            thought_signatures: Vec::new(),
        })));
    }
}

/// The error for a `response.failed` event. The provider names a reason and
/// that reason decides whether repeating the request could help (see
/// `Error::is_retryable`); dropping it would make every failure look transient.
fn response_failure(error: Option<ResponseError>) -> Error {
    match error {
        Some(error) => Error::api(None, Some(provider_code(&error.code)), error.message),
        None => Error::api(None, None, "response failed"),
    }
}

/// The provider's code in the spelling it uses on the wire.
fn provider_code(code: &ResponseErrorCode) -> String {
    match serde_json::to_value(code) {
        Ok(Value::String(code)) => code,
        _ => "unknown".to_string(),
    }
}

/// Decode the provider's stream one event at a time, skipping what this SDK
/// version cannot read. The event vocabulary is the provider's to grow: an
/// unknown event type (or a known type whose payload drifted) is logged and
/// dropped instead of failing the whole call, which is what the typed stream
/// from the SDK does.
fn lenient_events(inner: StreamResponse<Value>) -> impl Stream<Item = Result<ResponseStreamEvent>> {
    inner.filter_map(|event| async move {
        let value = match event {
            Ok(value) => value,
            Err(error) => return Some(Err(Error::from(error))),
        };
        match serde_json::from_value::<ResponseStreamEvent>(value.clone()) {
            Ok(event) => Some(Ok(event)),
            Err(error) => {
                let kind = value
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or("<no type>");
                tracing::warn!(
                    target: "llm",
                    event = kind,
                    "skipping an unreadable response stream event: {error}"
                );
                None
            }
        }
    })
}

fn response_events(
    inner: Pin<Box<dyn Stream<Item = Result<ResponseStreamEvent>> + Send>>,
    _options: ChatOptions,
) -> impl Stream<Item = Result<ChatStreamEvent>> {
    struct State {
        acc: ResponseAccumulator,
        out: VecDeque<Result<ChatStreamEvent>>,
        done: bool,
    }

    let state = State {
        acc: ResponseAccumulator::default(),
        out: VecDeque::new(),
        done: false,
    };

    stream::unfold((inner, state), |(mut inner, mut state)| async move {
        loop {
            if let Some(event) = state.out.pop_front() {
                return Some((event, (inner, state)));
            }
            if state.done {
                return None;
            }
            match inner.next().await {
                Some(Ok(event)) => state.acc.absorb(event, &mut state.out),
                Some(Err(error)) => {
                    state.done = true;
                    state.out.push_back(Err(error));
                }
                None => {
                    state.done = true;
                    state.acc.finish(&mut state.out);
                }
            }
        }
    })
}

fn usage_from_response(usage: async_openai::types::responses::ResponseUsage) -> Usage {
    Usage {
        prompt_tokens: Some(usage.input_tokens as i32),
        prompt_tokens_details: Some(PromptTokensDetails {
            cached_tokens: Some(usage.input_tokens_details.cached_tokens as i32),
            ..Default::default()
        }),
        completion_tokens: Some(usage.output_tokens as i32),
        completion_tokens_details: Some(CompletionTokensDetails {
            reasoning_tokens: Some(usage.output_tokens_details.reasoning_tokens as i32),
            ..Default::default()
        }),
        total_tokens: Some(usage.total_tokens as i32),
    }
}

// endregion: --- Responses stream

#[cfg(test)]
mod tests {
    use super::*;

    fn image_result(attachments: Vec<ContentPart>) -> ChatMessage {
        let call = ToolCall {
            call_id: "call-1".to_string(),
            fn_name: "read_media".to_string(),
            fn_arguments: json!({ "media": "in-1.png" }),
            thought_signatures: None,
        };
        let response =
            ToolResponse::from_tool_call(&call, "attached 64x64.png").with_attachments(attachments);
        ChatMessage::tool(response)
    }

    #[test]
    fn a_tool_image_rides_inside_the_function_call_output() {
        let image = ContentPart::from_binary_base64("image/png", "ZmFrZQ==", None);
        let message = image_result(vec![image]);

        let items = response_input_values(message).expect("items");

        assert_eq!(
            items.len(),
            1,
            "one function_call_output expected: {items:?}"
        );
        let item = &items[0];
        assert_eq!(item["type"], "function_call_output");
        assert_eq!(item["call_id"], "call-1");
        let output = item["output"]
            .as_array()
            .expect("the output is a content array");
        assert_eq!(output.len(), 2, "text plus one image: {output:?}");
        assert_eq!(output[0]["type"], "input_text");
        assert_eq!(output[0]["text"], "attached 64x64.png");
        assert_eq!(output[1]["type"], "input_image");
        assert_eq!(output[1]["image_url"], "data:image/png;base64,ZmFrZQ==");
        assert_eq!(output[1]["detail"], "auto");
    }

    #[test]
    fn a_text_only_tool_result_stays_a_plain_string() {
        let message = image_result(Vec::new());

        let items = response_input_values(message).expect("items");

        assert_eq!(items[0]["output"], "attached 64x64.png");
    }

    #[test]
    fn the_chat_completions_path_keeps_tool_results_text_only() {
        let image = ContentPart::from_binary_base64("image/png", "ZmFrZQ==", None);
        let message = image_result(vec![image]);

        let values = chat_message_values(message).expect("values");

        assert_eq!(values.len(), 1, "one tool message per call id: {values:?}");
        assert_eq!(values[0]["role"], "tool");
        assert_eq!(values[0]["content"], "attached 64x64.png");
    }
    #[test]
    fn an_uploaded_image_is_named_by_its_file_id() {
        let image = ContentPart::from_binary_file_id("image/png", "file-api-abc", None);
        let message = image_result(vec![image]);

        let items = response_input_values(message).expect("items");

        let output = items[0]["output"]
            .as_array()
            .expect("the output is a content array");
        assert_eq!(output[1]["type"], "input_image");
        assert_eq!(output[1]["file_id"], "file-api-abc");
        assert_eq!(output[1]["detail"], "auto");
        assert_eq!(
            output[1].get("image_url"),
            None,
            "file_id and image_url are mutually exclusive: {output:?}"
        );
    }

    #[test]
    fn a_user_message_can_name_an_upload_too() {
        let image = ContentPart::from_binary_file_id("image/png", "file-api-abc", None);
        let message = ChatMessage::user(MessageContent::from_parts(vec![
            ContentPart::from_text("what is this"),
            image,
        ]));

        let items = response_input_values(message).expect("items");

        let content = items[0]["content"].as_array().expect("parts");
        assert_eq!(content[0]["type"], "input_text");
        assert_eq!(content[1]["type"], "input_image");
        assert_eq!(content[1]["file_id"], "file-api-abc");
    }

    #[test]
    fn chat_completions_refuses_an_upload_it_cannot_address() {
        let image = ContentPart::from_binary_file_id("image/png", "file-api-abc", None);
        let message = ChatMessage::user(MessageContent::from_parts(vec![image]));

        let error = chat_message_values(message).expect_err("no file ids on this API");

        assert_eq!(
            error.to_string(),
            "invalid request: chat completions cannot address an uploaded file; send the bytes"
        );
    }

    #[test]
    fn a_streamed_tool_call_keeps_the_provider_call_id() {
        let mut acc = ResponseAccumulator::default();
        let mut out = VecDeque::new();
        acc.absorb(
            ResponseStreamEvent::ResponseOutputItemDone(
                async_openai::types::responses::ResponseOutputItemDoneEvent {
                    sequence_number: 1,
                    output_index: 0,
                    item: OutputItem::FunctionCall(
                        async_openai::types::responses::FunctionToolCall {
                            arguments: "{\"command\":\"ls\"}".to_string(),
                            call_id: "call_00_abc".to_string(),
                            namespace: None,
                            name: "bash".to_string(),
                            id: Some("fc_1".to_string()),
                            status: None,
                            caller: None,
                            r#async: None,
                        },
                    ),
                },
            ),
            &mut out,
        );
        acc.finish(&mut out);

        let calls: Vec<ToolCall> = out
            .into_iter()
            .filter_map(|event| match event.expect("event") {
                ChatStreamEvent::ToolCallChunk(chunk) => Some(chunk.tool_call),
                _ => None,
            })
            .collect();
        assert_eq!(calls.len(), 1, "one tool call expected: {calls:?}");
        assert_eq!(calls[0].call_id, "call_00_abc");
        assert_eq!(calls[0].fn_name, "bash");
    }

    #[tokio::test]
    async fn an_unknown_stream_event_is_skipped_not_fatal() {
        let inner: StreamResponse<Value> = Box::pin(stream::iter(vec![
            Ok(json!({ "type": "response.future.anything", "sequence_number": 1 })),
            Ok(json!({
                "type": "response.output_text.delta",
                "sequence_number": 2,
                "item_id": "msg_1",
                "output_index": 0,
                "content_index": 0,
                "delta": "hi",
            })),
        ]));

        let events: Vec<Result<ResponseStreamEvent>> = lenient_events(inner).collect().await;

        assert_eq!(events.len(), 1, "the unknown event is dropped: {events:?}");
        match events.into_iter().next().expect("one event") {
            Ok(ResponseStreamEvent::ResponseOutputTextDelta(delta)) => {
                assert_eq!(delta.delta, "hi")
            }
            other => panic!("expected a text delta, got {other:?}"),
        }
    }

    #[test]
    fn a_provider_error_event_is_a_retryable_stream_error() {
        let mut acc = ResponseAccumulator::default();
        let mut out = VecDeque::new();

        acc.absorb(
            ResponseStreamEvent::ResponseError(
                async_openai::types::responses::ResponseErrorEvent {
                    sequence_number: 1,
                    code: Some("server_error".to_string()),
                    message: "upstream exploded".to_string(),
                    param: None,
                },
            ),
            &mut out,
        );

        let error = out
            .pop_front()
            .expect("one event")
            .expect_err("a mid-stream error event must not be dropped");
        assert_eq!(
            error.to_string(),
            "stream error: provider reported a stream error (server_error): upstream exploded"
        );
        assert!(error.is_retryable(), "a broken stream is worth retrying");
    }

    #[test]
    fn a_failed_response_names_the_provider_code() {
        let error = response_failure(Some(ResponseError {
            code: ResponseErrorCode::InvalidPrompt,
            message: "prompt rejected".to_string(),
            misalignment: None,
            param: None,
            r#type: None,
        }));

        assert_eq!(
            error.to_string(),
            "api error (code invalid_prompt): prompt rejected"
        );
        assert!(!error.is_retryable(), "a rejected prompt fails again");
    }

    #[test]
    fn a_transient_failed_response_stays_retryable() {
        let error = response_failure(Some(ResponseError {
            code: ResponseErrorCode::ServerError,
            message: "upstream died".to_string(),
            misalignment: None,
            param: None,
            r#type: None,
        }));

        assert_eq!(
            error.to_string(),
            "api error (code server_error): upstream died"
        );
        assert!(error.is_retryable());
    }

    #[test]
    fn a_failed_response_without_a_reason_is_transient() {
        let error = response_failure(None);

        assert_eq!(error.to_string(), "api error: response failed");
        assert!(error.is_retryable());
    }

    #[test]
    fn legacy_empty_call_ids_are_paired_with_their_outputs() {
        let mut items = vec![
            json!({ "type": "function_call", "call_id": "", "name": "bash", "arguments": "{}" }),
            json!({ "type": "function_call_output", "call_id": "", "output": "ok" }),
            json!({ "type": "function_call", "call_id": "call_real", "name": "bash", "arguments": "{}" }),
            json!({ "type": "function_call_output", "call_id": "call_real", "output": "ok" }),
        ];

        repair_legacy_call_ids(&mut items);

        assert_eq!(items[0]["call_id"], "call_legacy_1");
        assert_eq!(items[1]["call_id"], "call_legacy_1");
        assert_eq!(items[2]["call_id"], "call_real");
        assert_eq!(items[3]["call_id"], "call_real");
    }

    #[test]
    fn a_chat_stream_carries_the_model_reasoning() {
        let mut acc = ChatAccumulator::default();
        let mut out = VecDeque::new();

        acc.absorb(
            json!({
                "id": "c1", "object": "chat.completion.chunk", "created": 1, "model": "bonsai",
                "choices": [{"index": 0, "delta": {"reasoning_content": "先想想"}}],
            }),
            &mut out,
        );
        acc.absorb(
            json!({
                "id": "c1", "object": "chat.completion.chunk", "created": 1, "model": "bonsai",
                "choices": [{"index": 0, "delta": {"content": "答案"}, "finish_reason": "stop"}],
            }),
            &mut out,
        );
        acc.finish(&mut out);

        let events: Vec<ChatStreamEvent> = out
            .into_iter()
            .map(|event| event.expect("a stream event"))
            .collect();
        let reasoning: Vec<&str> = events
            .iter()
            .filter_map(|event| match event {
                ChatStreamEvent::ReasoningChunk(chunk) => Some(chunk.content.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(reasoning, vec!["先想想"]);

        let end = events
            .iter()
            .find_map(|event| match event {
                ChatStreamEvent::End(end) => Some(end),
                _ => None,
            })
            .expect("an end event");
        assert_eq!(end.captured_reasoning_content.as_deref(), Some("先想想"));
        assert_eq!(
            end.captured_content
                .as_ref()
                .map(|text| text.texts().join("")),
            Some("答案".to_string())
        );
    }

    #[test]
    fn a_chat_stream_hands_out_tool_arguments_as_they_arrive() {
        let mut acc = ChatAccumulator::default();
        let mut out = VecDeque::new();

        acc.absorb(
            json!({
                "id": "c1", "object": "chat.completion.chunk", "created": 1, "model": "bonsai",
                "choices": [{"index": 0, "delta": {"tool_calls": [{
                    "index": 0, "id": "call_1",
                    "function": {"name": "message", "arguments": "{\"text\":\"你"},
                }]}}],
            }),
            &mut out,
        );

        let chunk = out
            .into_iter()
            .find_map(|event| match event.expect("a stream event") {
                ChatStreamEvent::ToolCallArgsChunk(chunk) => Some(chunk),
                _ => None,
            })
            .expect("the arguments fragment was handed out");
        assert_eq!(chunk.name, "message");
        assert_eq!(chunk.delta, "{\"text\":\"你");
    }

    #[test]
    fn a_responses_stream_hands_out_tool_arguments_as_they_arrive() {
        let mut acc = ResponseAccumulator::default();
        let mut out = VecDeque::new();

        let added: ResponseStreamEvent = serde_json::from_value(json!({
            "type": "response.output_item.added",
            "sequence_number": 1,
            "output_index": 0,
            "item": {
                "type": "function_call", "id": "fc_1", "call_id": "call_1",
                "name": "message", "arguments": "", "status": "in_progress",
            },
        }))
        .unwrap();
        acc.absorb(added, &mut out);

        let delta: ResponseStreamEvent = serde_json::from_value(json!({
            "type": "response.function_call_arguments.delta",
            "item_id": "fc_1",
            "output_index": 0,
            "delta": "{\"text\":\"你",
            "sequence_number": 2,
        }))
        .unwrap();
        acc.absorb(delta, &mut out);

        let chunk = out
            .into_iter()
            .find_map(|event| match event.expect("a stream event") {
                ChatStreamEvent::ToolCallArgsChunk(chunk) => Some(chunk),
                _ => None,
            })
            .expect("the arguments fragment was handed out");
        assert_eq!(chunk.name, "message");
        assert_eq!(chunk.delta, "{\"text\":\"你");
    }

    #[test]
    fn an_openrouter_gateway_spells_reasoning_differently() {
        let mut acc = ChatAccumulator::default();
        let mut out = VecDeque::new();

        acc.absorb(
            json!({
                "id": "c1", "object": "chat.completion.chunk", "created": 1, "model": "bonsai",
                "choices": [{"index": 0, "delta": {"reasoning": "想想"}}],
            }),
            &mut out,
        );
        acc.finish(&mut out);

        let end = out
            .into_iter()
            .find_map(|event| match event.expect("a stream event") {
                ChatStreamEvent::End(end) => Some(end),
                _ => None,
            })
            .expect("an end event");
        assert_eq!(end.captured_reasoning_content.as_deref(), Some("想想"));
    }

    #[test]
    fn a_chat_request_replays_the_reasoning_of_an_assistant_turn() {
        let call = ToolCall {
            call_id: "call-1".to_string(),
            fn_name: "bash".to_string(),
            fn_arguments: json!({ "command": "date" }),
            thought_signatures: None,
        };
        let message = ChatMessage::assistant(MessageContent::from_parts(vec![
            ContentPart::ReasoningContent("先查时间".to_string()),
            ContentPart::ToolCall(call),
        ]));
        let request = ChatRequest::new(vec![message]);

        let body = build_chat_request("bonsai", request, &ChatOptions::default()).expect("a body");

        assert_eq!(body["messages"][0]["reasoning_content"], "先查时间");
        assert_eq!(
            body["messages"][0]["tool_calls"][0]["function"]["name"],
            "bash"
        );
    }

    #[test]
    fn an_assistant_turn_without_reasoning_has_no_reasoning_field() {
        let body = build_chat_request(
            "bonsai",
            ChatRequest::new(vec![ChatMessage::assistant("好的")]),
            &ChatOptions::default(),
        )
        .expect("a body");

        assert!(
            body["messages"][0].get("reasoning_content").is_none(),
            "no reasoning was captured, so none is sent: {}",
            body["messages"][0]
        );
    }
}
