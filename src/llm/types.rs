//! Chat types shared by the model transports.
//!
//! The shape mirrors the vocabulary the engine already speaks — roles, multipart
//! content (text, binary, tool call, tool response, reasoning) and a stream of
//! events — so the engine and the session layer stay independent of any one
//! wire format. The transports in [`super::transport`] map these types onto the
//! OpenAI Chat Completions and Responses APIs.

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;

pub const CACHE_1H: u32 = 3600;

// region:    --- Binary

/// Binary payload attached to a message (e.g. an image or a PDF).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Binary {
    /// MIME type, such as `image/png` or `application/pdf`.
    pub content_type: String,
    /// Where the bytes come from.
    pub source: BinarySource,
    /// Optional display name or filename.
    pub name: Option<String>,
}

/// Origin of a binary payload.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum BinarySource {
    /// A URL the provider can fetch itself.
    Url(String),
    /// The base64 payload, shared so a large image is not copied per request.
    Base64(Arc<str>),
    /// A `media://` handle: the bytes stay in the media store, and only the
    /// request that shows the image reads them back. History and traces keep
    /// this string alone, so one 8 MiB picture costs 60 bytes per turn instead
    /// of being copied into every step.
    Media(String),
    /// The provider's own id for bytes it already holds (`file-api-...`). The
    /// request names the file instead of carrying it, which is the cheapest
    /// form a picture can take on the wire.
    FileId(String),
}

impl Binary {
    pub fn new(
        content_type: impl Into<String>,
        source: BinarySource,
        name: Option<String>,
    ) -> Self {
        Self {
            content_type: content_type.into(),
            source,
            name,
        }
    }

    pub fn from_base64(
        content_type: impl Into<String>,
        content: impl Into<Arc<str>>,
        name: Option<String>,
    ) -> Self {
        Self::new(content_type, BinarySource::Base64(content.into()), name)
    }

    pub fn from_url(
        content_type: impl Into<String>,
        url: impl Into<String>,
        name: Option<String>,
    ) -> Self {
        Self::new(content_type, BinarySource::Url(url.into()), name)
    }

    /// Point at bytes the media store already holds. Nothing is read here: the
    /// store is the single owner, and a request resolves the handle only when
    /// the model is about to look at the picture.
    pub fn from_media(
        content_type: impl Into<String>,
        uri: impl Into<String>,
        name: Option<String>,
    ) -> Self {
        Self::new(content_type, BinarySource::Media(uri.into()), name)
    }

    /// Point at an upload the provider already holds. Only a Responses-shaped
    /// provider has one, and only after `media::materialize_media` uploaded it.
    pub fn from_file_id(
        content_type: impl Into<String>,
        file_id: impl Into<String>,
        name: Option<String>,
    ) -> Self {
        Self::new(content_type, BinarySource::FileId(file_id.into()), name)
    }

    /// The provider's file id, when the bytes were uploaded rather than inlined.
    pub fn file_id(&self) -> Option<&str> {
        match &self.source {
            BinarySource::FileId(file_id) => Some(file_id),
            _ => None,
        }
    }

    /// The `media://` handle, when this binary has not been read back yet.
    pub fn media_uri(&self) -> Option<&str> {
        match &self.source {
            BinarySource::Media(uri) => Some(uri),
            _ => None,
        }
    }

    pub fn is_image(&self) -> bool {
        self.content_type.starts_with("image/")
    }

    pub fn is_audio(&self) -> bool {
        self.content_type.starts_with("audio/")
    }

    pub fn is_pdf(&self) -> bool {
        self.content_type == "application/pdf"
    }

    /// The payload as a URL the provider can accept: the URL itself, or a
    /// `data:` URL carrying the base64 bytes.
    pub fn into_url(self) -> String {
        match self.source {
            BinarySource::Url(url) => url,
            BinarySource::Base64(base64) => {
                format!("data:{};base64,{base64}", self.content_type)
            }
            // An unresolved handle has no wire form. Callers materialize it
            // first; reaching here means the request skipped that step, and a
            // `media://` string must never be sent to a provider as a URL.
            BinarySource::Media(uri) => format!("media://unresolved/{uri}"),
            // A file id is named in a field of its own; it is not a URL, and no
            // caller should reach here with one.
            BinarySource::FileId(file_id) => format!("file-api://{file_id}"),
        }
    }

    /// Approximate in-memory size, in bytes.
    pub fn size(&self) -> usize {
        self.content_type.len()
            + match &self.source {
                BinarySource::Url(url) => url.len(),
                BinarySource::Base64(base64) => base64.len(),
                BinarySource::Media(uri) => uri.len(),
                BinarySource::FileId(file_id) => file_id.len(),
            }
            + self.name.as_ref().map(String::len).unwrap_or_default()
    }
}

// endregion: --- Binary

// region:    --- ContentPart

/// One part of a message: text, binary payload, tool call, tool response,
/// reasoning or a provider thought signature.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ContentPart {
    Text(String),
    Binary(Binary),
    ToolCall(ToolCall),
    ToolResponse(ToolResponse),
    /// Opaque provider blob that must be echoed back verbatim.
    ThoughtSignature(String),
    /// Reasoning text a thinking model produced.
    ReasoningContent(String),
    Custom(CustomPart),
}

/// A provider-specific blob we do not interpret.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CustomPart {
    pub data: Value,
}

impl ContentPart {
    pub fn from_text(text: impl Into<String>) -> ContentPart {
        ContentPart::Text(text.into())
    }

    pub fn from_binary_base64(
        content_type: impl Into<String>,
        base64: impl Into<Arc<str>>,
        name: Option<String>,
    ) -> ContentPart {
        ContentPart::Binary(Binary::from_base64(content_type, base64, name))
    }

    pub fn from_binary_url(
        content_type: impl Into<String>,
        url: impl Into<String>,
        name: Option<String>,
    ) -> ContentPart {
        ContentPart::Binary(Binary::from_url(content_type, url, name))
    }

    /// A reference to bytes the media store owns; see [`BinarySource::Media`].
    pub fn from_binary_media(
        content_type: impl Into<String>,
        uri: impl Into<String>,
        name: Option<String>,
    ) -> ContentPart {
        ContentPart::Binary(Binary::from_media(content_type, uri, name))
    }

    /// A reference to an upload the provider already holds; see
    /// [`BinarySource::FileId`].
    pub fn from_binary_file_id(
        content_type: impl Into<String>,
        file_id: impl Into<String>,
        name: Option<String>,
    ) -> ContentPart {
        ContentPart::Binary(Binary::from_file_id(content_type, file_id, name))
    }

    pub fn as_text(&self) -> Option<&str> {
        match self {
            ContentPart::Text(text) => Some(text),
            _ => None,
        }
    }

    pub fn into_text(self) -> Option<String> {
        match self {
            ContentPart::Text(text) => Some(text),
            _ => None,
        }
    }

    pub fn as_tool_call(&self) -> Option<&ToolCall> {
        match self {
            ContentPart::ToolCall(call) => Some(call),
            _ => None,
        }
    }

    pub fn into_tool_call(self) -> Option<ToolCall> {
        match self {
            ContentPart::ToolCall(call) => Some(call),
            _ => None,
        }
    }

    pub fn as_tool_response(&self) -> Option<&ToolResponse> {
        match self {
            ContentPart::ToolResponse(response) => Some(response),
            _ => None,
        }
    }

    pub fn into_tool_response(self) -> Option<ToolResponse> {
        match self {
            ContentPart::ToolResponse(response) => Some(response),
            _ => None,
        }
    }

    pub fn as_binary(&self) -> Option<&Binary> {
        match self {
            ContentPart::Binary(binary) => Some(binary),
            _ => None,
        }
    }

    pub fn into_binary(self) -> Option<Binary> {
        match self {
            ContentPart::Binary(binary) => Some(binary),
            _ => None,
        }
    }

    pub fn as_thought_signature(&self) -> Option<&str> {
        match self {
            ContentPart::ThoughtSignature(signature) => Some(signature),
            _ => None,
        }
    }

    pub fn into_thought_signature(self) -> Option<String> {
        match self {
            ContentPart::ThoughtSignature(signature) => Some(signature),
            _ => None,
        }
    }

    pub fn as_reasoning_content(&self) -> Option<&str> {
        match self {
            ContentPart::ReasoningContent(reasoning) => Some(reasoning),
            _ => None,
        }
    }

    pub fn into_reasoning_content(self) -> Option<String> {
        match self {
            ContentPart::ReasoningContent(reasoning) => Some(reasoning),
            _ => None,
        }
    }

    pub fn as_custom(&self) -> Option<&CustomPart> {
        match self {
            ContentPart::Custom(custom) => Some(custom),
            _ => None,
        }
    }

    pub fn into_custom(self) -> Option<CustomPart> {
        match self {
            ContentPart::Custom(custom) => Some(custom),
            _ => None,
        }
    }

    pub fn is_text(&self) -> bool {
        matches!(self, ContentPart::Text(_))
    }

    pub fn is_binary(&self) -> bool {
        matches!(self, ContentPart::Binary(_))
    }

    pub fn is_image(&self) -> bool {
        matches!(self, ContentPart::Binary(binary) if binary.is_image())
    }

    pub fn is_tool_call(&self) -> bool {
        matches!(self, ContentPart::ToolCall(_))
    }

    pub fn is_tool_response(&self) -> bool {
        matches!(self, ContentPart::ToolResponse(_))
    }

    pub fn is_thought_signature(&self) -> bool {
        matches!(self, ContentPart::ThoughtSignature(_))
    }

    pub fn is_reasoning_content(&self) -> bool {
        matches!(self, ContentPart::ReasoningContent(_))
    }

    /// Approximate in-memory size, in bytes.
    pub fn size(&self) -> usize {
        match self {
            ContentPart::Text(text) => text.len(),
            ContentPart::Binary(binary) => binary.size(),
            ContentPart::ToolCall(call) => call.size(),
            ContentPart::ToolResponse(response) => response.size(),
            ContentPart::ThoughtSignature(signature) | ContentPart::ReasoningContent(signature) => {
                signature.len()
            }
            ContentPart::Custom(custom) => custom.data.to_string().len(),
        }
    }
}

impl From<String> for ContentPart {
    fn from(text: String) -> Self {
        ContentPart::Text(text)
    }
}

impl From<&String> for ContentPart {
    fn from(text: &String) -> Self {
        ContentPart::Text(text.clone())
    }
}

impl From<&str> for ContentPart {
    fn from(text: &str) -> Self {
        ContentPart::Text(text.to_string())
    }
}

impl From<Binary> for ContentPart {
    fn from(binary: Binary) -> Self {
        ContentPart::Binary(binary)
    }
}

impl From<ToolCall> for ContentPart {
    fn from(call: ToolCall) -> Self {
        ContentPart::ToolCall(call)
    }
}

impl From<ToolResponse> for ContentPart {
    fn from(response: ToolResponse) -> Self {
        ContentPart::ToolResponse(response)
    }
}

impl From<CustomPart> for ContentPart {
    fn from(custom: CustomPart) -> Self {
        ContentPart::Custom(custom)
    }
}

// endregion: --- ContentPart

// region:    --- ToolCall / ToolResponse

/// A tool invocation the model asked for.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolCall {
    pub call_id: String,
    pub fn_name: String,
    pub fn_arguments: Value,
    pub thought_signatures: Option<Vec<String>>,
}

impl ToolCall {
    /// Approximate in-memory size, in bytes.
    pub fn size(&self) -> usize {
        self.call_id.len()
            + self.fn_name.len()
            + self.fn_arguments.to_string().len()
            + self
                .thought_signatures
                .as_ref()
                .map(|signatures| signatures.iter().map(String::len).sum::<usize>())
                .unwrap_or_default()
    }
}

/// The result of a tool call, sent back to the model.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ToolResponse {
    pub call_id: String,
    pub fn_name: Option<String>,
    pub content: String,
    /// Pixels or files the tool produced. A chat-completions tool message is
    /// text only, so the engine can move these into their own user message;
    /// a responses `function_call_output` carries them inline.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attachments: Vec<ContentPart>,
}

impl ToolResponse {
    pub fn new(call_id: impl Into<String>, content: impl Into<String>) -> Self {
        Self {
            call_id: call_id.into(),
            fn_name: None,
            content: content.into(),
            attachments: Vec::new(),
        }
    }

    pub fn from_tool_call(call: &ToolCall, content: impl Into<String>) -> Self {
        Self {
            call_id: call.call_id.clone(),
            fn_name: Some(call.fn_name.clone()),
            content: content.into(),
            attachments: Vec::new(),
        }
    }

    pub fn with_fn_name(mut self, fn_name: impl Into<String>) -> Self {
        self.fn_name = Some(fn_name.into());
        self
    }

    pub fn with_attachments(mut self, attachments: Vec<ContentPart>) -> Self {
        self.attachments = attachments;
        self
    }

    pub fn has_attachments(&self) -> bool {
        !self.attachments.is_empty()
    }

    /// Approximate in-memory size, in bytes.
    pub fn size(&self) -> usize {
        self.call_id.len()
            + self.fn_name.as_ref().map(String::len).unwrap_or_default()
            + self.content.len()
            + self
                .attachments
                .iter()
                .map(ContentPart::size)
                .sum::<usize>()
    }
}

// endregion: --- ToolCall / ToolResponse

// region:    --- MessageContent

/// Ordered parts of one message.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct MessageContent {
    parts: Vec<ContentPart>,
}

impl MessageContent {
    pub fn from_text(text: impl Into<String>) -> Self {
        Self {
            parts: vec![ContentPart::Text(text.into())],
        }
    }

    pub fn from_parts(parts: Vec<ContentPart>) -> Self {
        Self { parts }
    }

    pub fn from_tool_calls(calls: Vec<ToolCall>) -> Self {
        Self {
            parts: calls.into_iter().map(ContentPart::ToolCall).collect(),
        }
    }

    pub fn from_tool_responses(responses: Vec<ToolResponse>) -> Self {
        Self {
            parts: responses
                .into_iter()
                .map(ContentPart::ToolResponse)
                .collect(),
        }
    }

    pub fn parts(&self) -> &Vec<ContentPart> {
        &self.parts
    }

    pub fn parts_mut(&mut self) -> &mut Vec<ContentPart> {
        &mut self.parts
    }

    pub fn into_parts(self) -> Vec<ContentPart> {
        self.parts
    }

    pub fn iter(&self) -> std::slice::Iter<'_, ContentPart> {
        self.parts.iter()
    }

    pub fn iter_mut(&mut self) -> std::slice::IterMut<'_, ContentPart> {
        self.parts.iter_mut()
    }

    pub fn append(mut self, part: impl Into<ContentPart>) -> Self {
        self.parts.push(part.into());
        self
    }

    pub fn push(&mut self, part: impl Into<ContentPart>) {
        self.parts.push(part.into());
    }

    pub fn insert(&mut self, index: usize, part: impl Into<ContentPart>) {
        self.parts.insert(index, part.into());
    }

    pub fn prepend(mut self, part: impl Into<ContentPart>) -> Self {
        self.parts.insert(0, part.into());
        self
    }

    /// Put the given parts in front of this content.
    pub fn extend_front(&mut self, mut parts: Vec<ContentPart>) {
        parts.append(&mut self.parts);
        self.parts = parts;
    }

    /// This content followed by `other`.
    pub fn extended(mut self, other: MessageContent) -> Self {
        self.parts.extend(other.parts);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.parts.is_empty()
    }

    pub fn len(&self) -> usize {
        self.parts.len()
    }

    /// Approximate in-memory size, in bytes.
    pub fn size(&self) -> usize {
        self.parts.iter().map(ContentPart::size).sum()
    }

    pub fn texts(&self) -> Vec<&str> {
        self.parts.iter().filter_map(ContentPart::as_text).collect()
    }

    pub fn into_texts(self) -> Vec<String> {
        self.parts
            .into_iter()
            .filter_map(ContentPart::into_text)
            .collect()
    }

    pub fn binaries(&self) -> Vec<&Binary> {
        self.parts
            .iter()
            .filter_map(ContentPart::as_binary)
            .collect()
    }

    pub fn into_binaries(self) -> Vec<Binary> {
        self.parts
            .into_iter()
            .filter_map(ContentPart::into_binary)
            .collect()
    }

    pub fn tool_calls(&self) -> Vec<&ToolCall> {
        self.parts
            .iter()
            .filter_map(ContentPart::as_tool_call)
            .collect()
    }

    pub fn into_tool_calls(self) -> Vec<ToolCall> {
        self.parts
            .into_iter()
            .filter_map(ContentPart::into_tool_call)
            .collect()
    }

    pub fn tool_responses(&self) -> Vec<&ToolResponse> {
        self.parts
            .iter()
            .filter_map(ContentPart::as_tool_response)
            .collect()
    }

    pub fn into_tool_responses(self) -> Vec<ToolResponse> {
        self.parts
            .into_iter()
            .filter_map(ContentPart::into_tool_response)
            .collect()
    }

    pub fn thought_signatures(&self) -> Vec<&str> {
        self.parts
            .iter()
            .filter_map(ContentPart::as_thought_signature)
            .collect()
    }

    pub fn into_thought_signatures(self) -> Vec<String> {
        self.parts
            .into_iter()
            .filter_map(ContentPart::into_thought_signature)
            .collect()
    }

    pub fn reasoning_contents(&self) -> Vec<&str> {
        self.parts
            .iter()
            .filter_map(ContentPart::as_reasoning_content)
            .collect()
    }

    pub fn into_reasoning_contents(self) -> Vec<String> {
        self.parts
            .into_iter()
            .filter_map(ContentPart::into_reasoning_content)
            .collect()
    }

    pub fn custom_parts(&self) -> Vec<&CustomPart> {
        self.parts
            .iter()
            .filter_map(ContentPart::as_custom)
            .collect()
    }

    pub fn into_custom_parts(self) -> Vec<CustomPart> {
        self.parts
            .into_iter()
            .filter_map(ContentPart::into_custom)
            .collect()
    }

    pub fn joined_reasoning_content(&self) -> Option<String> {
        let contents = self.reasoning_contents();
        if contents.is_empty() {
            None
        } else {
            Some(contents.join("\n"))
        }
    }

    pub fn is_text_empty(&self) -> bool {
        self.texts().iter().all(|text| text.is_empty())
    }

    pub fn first_text(&self) -> Option<&str> {
        self.parts.iter().find_map(ContentPart::as_text)
    }

    pub fn into_first_text(self) -> Option<String> {
        self.parts.into_iter().find_map(ContentPart::into_text)
    }

    pub fn first_reasoning_content(&self) -> Option<&str> {
        self.parts
            .iter()
            .find_map(ContentPart::as_reasoning_content)
    }

    pub fn into_first_reasoning_content(self) -> Option<String> {
        self.parts
            .into_iter()
            .find_map(ContentPart::into_reasoning_content)
    }

    pub fn first_thought_signature(&self) -> Option<&str> {
        self.parts
            .iter()
            .find_map(ContentPart::as_thought_signature)
    }

    pub fn into_first_thought_signature(self) -> Option<String> {
        self.parts
            .into_iter()
            .find_map(ContentPart::into_thought_signature)
    }

    pub fn joined_texts(&self) -> String {
        self.texts().join("")
    }

    pub fn into_joined_texts(self) -> String {
        self.into_texts().join("")
    }

    pub fn is_text_only(&self) -> bool {
        !self.parts.is_empty() && self.parts.iter().all(ContentPart::is_text)
    }

    pub fn contains_text(&self) -> bool {
        self.parts.iter().any(ContentPart::is_text)
    }

    pub fn contains_binary(&self) -> bool {
        self.parts.iter().any(ContentPart::is_binary)
    }

    pub fn contains_image(&self) -> bool {
        self.parts.iter().any(ContentPart::is_image)
    }

    pub fn contains_tool_call(&self) -> bool {
        self.parts.iter().any(ContentPart::is_tool_call)
    }

    pub fn contains_tool_response(&self) -> bool {
        self.parts.iter().any(ContentPart::is_tool_response)
    }

    pub fn contains_thought_signature(&self) -> bool {
        self.parts.iter().any(ContentPart::is_thought_signature)
    }

    pub fn contains_reasoning_content(&self) -> bool {
        self.parts.iter().any(ContentPart::is_reasoning_content)
    }
}

impl IntoIterator for MessageContent {
    type Item = ContentPart;
    type IntoIter = std::vec::IntoIter<ContentPart>;

    fn into_iter(self) -> Self::IntoIter {
        self.parts.into_iter()
    }
}

impl<'a> IntoIterator for &'a MessageContent {
    type Item = &'a ContentPart;
    type IntoIter = std::slice::Iter<'a, ContentPart>;

    fn into_iter(self) -> Self::IntoIter {
        self.parts.iter()
    }
}

impl From<String> for MessageContent {
    fn from(text: String) -> Self {
        MessageContent::from_text(text)
    }
}

impl From<&String> for MessageContent {
    fn from(text: &String) -> Self {
        MessageContent::from_text(text)
    }
}

impl From<&str> for MessageContent {
    fn from(text: &str) -> Self {
        MessageContent::from_text(text)
    }
}

impl From<ContentPart> for MessageContent {
    fn from(part: ContentPart) -> Self {
        Self { parts: vec![part] }
    }
}

impl From<Binary> for MessageContent {
    fn from(binary: Binary) -> Self {
        Self {
            parts: vec![ContentPart::Binary(binary)],
        }
    }
}

impl From<Vec<ContentPart>> for MessageContent {
    fn from(parts: Vec<ContentPart>) -> Self {
        Self { parts }
    }
}

impl From<Vec<ToolCall>> for MessageContent {
    fn from(calls: Vec<ToolCall>) -> Self {
        MessageContent::from_tool_calls(calls)
    }
}

impl From<ToolCall> for MessageContent {
    fn from(call: ToolCall) -> Self {
        MessageContent::from_tool_calls(vec![call])
    }
}

impl From<ToolResponse> for MessageContent {
    fn from(response: ToolResponse) -> Self {
        MessageContent::from_tool_responses(vec![response])
    }
}

impl From<Vec<ToolResponse>> for MessageContent {
    fn from(responses: Vec<ToolResponse>) -> Self {
        MessageContent::from_tool_responses(responses)
    }
}

// endregion: --- MessageContent

// region:    --- Role / Message

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ChatRole {
    // Roles saved before the transport swap were written in the old casing.
    // Transcripts and traces are read back long after they were written, so a
    // stored history must keep decoding.
    #[serde(alias = "System")]
    System,
    #[serde(alias = "User")]
    User,
    #[serde(alias = "Assistant")]
    Assistant,
    #[serde(alias = "Tool")]
    Tool,
}

impl std::fmt::Display for ChatRole {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::System => write!(f, "System"),
            Self::User => write!(f, "User"),
            Self::Assistant => write!(f, "Assistant"),
            Self::Tool => write!(f, "Tool"),
        }
    }
}

/// Provider-side cache hint attached to a message.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct MessageOptions {
    pub cache_control: Option<CacheControl>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheControl {
    pub cache_type: CacheType,
    pub ttl: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum CacheType {
    Ephemeral,
}

/// One message of a conversation.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: ChatRole,
    pub content: MessageContent,
    pub options: Option<MessageOptions>,
}

impl ChatMessage {
    pub fn new(role: ChatRole, content: impl Into<MessageContent>) -> Self {
        Self {
            role,
            content: content.into(),
            options: None,
        }
    }

    pub fn system(content: impl Into<MessageContent>) -> Self {
        Self::new(ChatRole::System, content)
    }

    pub fn user(content: impl Into<MessageContent>) -> Self {
        Self::new(ChatRole::User, content)
    }

    pub fn assistant(content: impl Into<MessageContent>) -> Self {
        Self::new(ChatRole::Assistant, content)
    }

    pub fn tool(content: impl Into<MessageContent>) -> Self {
        Self::new(ChatRole::Tool, content)
    }

    /// Approximate in-memory size, in bytes.
    pub fn size(&self) -> usize {
        self.content.size()
    }

    pub fn with_options(mut self, options: MessageOptions) -> Self {
        self.options = Some(options);
        self
    }

    /// Attach reasoning text a thinking model produced for this turn.
    pub fn with_reasoning_content(mut self, reasoning_content: Option<String>) -> Self {
        if let Some(reasoning) = reasoning_content {
            self.content.push(ContentPart::ReasoningContent(reasoning));
        }
        self
    }

    /// An assistant message carrying tool calls plus the signatures the
    /// provider wants echoed back with them.
    pub fn assistant_tool_calls_with_thoughts(
        tool_calls: Vec<ToolCall>,
        thought_signatures: Vec<String>,
    ) -> Self {
        let parts: Vec<ContentPart> = tool_calls
            .into_iter()
            .zip(
                thought_signatures
                    .into_iter()
                    .chain(std::iter::repeat(String::new())),
            )
            .flat_map(|(call, signature)| {
                let mut parts = Vec::with_capacity(2);
                if !signature.is_empty() {
                    parts.push(ContentPart::ThoughtSignature(signature));
                }
                parts.push(ContentPart::ToolCall(call));
                parts
            })
            .collect();
        Self::assistant(MessageContent::from_parts(parts))
    }
}

impl From<Vec<ToolCall>> for ChatMessage {
    fn from(calls: Vec<ToolCall>) -> Self {
        ChatMessage::assistant(MessageContent::from_tool_calls(calls))
    }
}

impl From<ToolResponse> for ChatMessage {
    fn from(response: ToolResponse) -> Self {
        ChatMessage::tool(MessageContent::from_tool_responses(vec![response]))
    }
}

impl From<Vec<ToolResponse>> for ChatMessage {
    fn from(responses: Vec<ToolResponse>) -> Self {
        ChatMessage::tool(MessageContent::from_tool_responses(responses))
    }
}

// endregion: --- Role / Message

// region:    --- Tools

#[derive(Debug, Clone)]
pub enum ToolName {
    Custom(String),
    WebSearch,
}

/// Stored histories name a tool with a plain string, which is also the wire
/// shape; only a provider tool keeps a tag. Reading accepts both, so traces and
/// transcripts written either way stay readable.
impl Serialize for ToolName {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ToolName {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Bare(String),
            Tagged(Tag),
        }

        #[derive(Deserialize)]
        enum Tag {
            Custom(String),
            WebSearch,
        }

        Ok(match Repr::deserialize(deserializer)? {
            Repr::Bare(name) => ToolName::Custom(name),
            Repr::Tagged(Tag::Custom(name)) => ToolName::Custom(name),
            Repr::Tagged(Tag::WebSearch) => ToolName::WebSearch,
        })
    }
}

impl ToolName {
    pub fn as_str(&self) -> &str {
        match self {
            ToolName::Custom(name) => name,
            ToolName::WebSearch => "web_search",
        }
    }
}

impl From<String> for ToolName {
    fn from(name: String) -> Self {
        ToolName::Custom(name)
    }
}

impl From<&str> for ToolName {
    fn from(name: &str) -> Self {
        ToolName::Custom(name.to_string())
    }
}

/// A tool the model may call, described as JSON Schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tool {
    pub name: ToolName,
    pub description: String,
    pub schema: Option<Value>,
    pub strict: Option<bool>,
    pub config: Option<Value>,
}

impl Tool {
    pub fn new(name: impl Into<ToolName>) -> Self {
        Self {
            name: name.into(),
            description: String::new(),
            schema: None,
            strict: None,
            config: None,
        }
    }

    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    pub fn with_schema(mut self, schema: impl Into<Value>) -> Self {
        self.schema = Some(schema.into());
        self
    }

    pub fn with_strict(mut self, strict: bool) -> Self {
        self.strict = Some(strict);
        self
    }
}

// endregion: --- Tools

// region:    --- Request

/// One model call: system prompt, history and the available tools.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ChatRequest {
    pub system: Option<String>,
    pub messages: Vec<ChatMessage>,
    pub tools: Option<Vec<Tool>>,
    pub previous_response_id: Option<String>,
    pub store: Option<bool>,
}

impl ChatRequest {
    pub fn new(messages: Vec<ChatMessage>) -> Self {
        Self {
            messages,
            ..Default::default()
        }
    }

    pub fn from_system(system: impl Into<String>) -> Self {
        Self {
            system: Some(system.into()),
            ..Default::default()
        }
    }

    pub fn from_user(user: impl Into<MessageContent>) -> Self {
        Self::new(vec![ChatMessage::user(user)])
    }

    pub fn from_messages(messages: Vec<ChatMessage>) -> Self {
        Self::new(messages)
    }

    pub fn with_system(mut self, system: impl Into<String>) -> Self {
        self.system = Some(system.into());
        self
    }

    pub fn append_message(mut self, message: ChatMessage) -> Self {
        self.messages.push(message);
        self
    }

    pub fn append_messages<M: Into<ChatMessage>>(
        mut self,
        messages: impl IntoIterator<Item = M>,
    ) -> Self {
        self.messages.extend(messages.into_iter().map(Into::into));
        self
    }

    pub fn with_tools(mut self, tools: Vec<Tool>) -> Self {
        self.tools = Some(tools);
        self
    }

    pub fn append_tool(mut self, tool: Tool) -> Self {
        self.tools.get_or_insert_with(Vec::new).push(tool);
        self
    }

    pub fn with_previous_response_id(mut self, response_id: impl Into<String>) -> Self {
        self.previous_response_id = Some(response_id.into());
        self
    }

    pub fn with_store(mut self, store: bool) -> Self {
        self.store = Some(store);
        self
    }

    pub fn iter_systems(&self) -> impl Iterator<Item = &str> {
        self.system.iter().map(String::as_str)
    }

    pub fn join_systems(&self) -> String {
        self.system.clone().unwrap_or_default()
    }

    pub fn combine_systems(&self) -> Option<String> {
        self.system.clone()
    }
}

impl From<Vec<ChatMessage>> for ChatRequest {
    fn from(messages: Vec<ChatMessage>) -> Self {
        ChatRequest::new(messages)
    }
}

// endregion: --- Request

// region:    --- Options

/// How much reasoning a thinking model may spend.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReasoningEffort {
    None,
    Minimal,
    Low,
    Medium,
    High,
    XHigh,
    Max,
    Budget(u32),
}

impl ReasoningEffort {
    pub fn from_keyword(keyword: &str) -> Option<Self> {
        match keyword.trim().to_ascii_lowercase().as_str() {
            "none" | "off" | "disabled" => Some(Self::None),
            "minimal" => Some(Self::Minimal),
            "low" => Some(Self::Low),
            "medium" | "mid" => Some(Self::Medium),
            "high" => Some(Self::High),
            "xhigh" | "x-high" | "extra-high" => Some(Self::XHigh),
            "max" => Some(Self::Max),
            other => other.parse::<u32>().ok().map(Self::Budget),
        }
    }

    /// The keyword a provider expects, if this effort has one.
    pub fn as_keyword(&self) -> Option<&'static str> {
        match self {
            Self::None => Some("none"),
            Self::Minimal => Some("minimal"),
            Self::Low => Some("low"),
            Self::Medium => Some("medium"),
            Self::High => Some("high"),
            Self::XHigh => Some("xhigh"),
            Self::Max => Some("max"),
            Self::Budget(_) => None,
        }
    }

    pub fn budget(&self) -> Option<u32> {
        match self {
            Self::Budget(tokens) => Some(*tokens),
            _ => None,
        }
    }
}

/// Per-call knobs and capture switches. Capture flags are on by default: the
/// engine reads what the stream accumulated, so turning them off would silently
/// drop content.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatOptions {
    pub temperature: Option<f64>,
    pub max_tokens: Option<u32>,
    pub top_p: Option<f64>,
    pub stop_sequences: Option<Vec<String>>,
    pub reasoning_effort: Option<ReasoningEffort>,
    pub tool_choice: Option<String>,
    pub response_format: Option<Value>,
    pub seed: Option<u64>,
    pub prompt_cache_key: Option<String>,
    pub capture_content: bool,
    pub capture_tool_calls: bool,
    pub capture_usage: bool,
    pub capture_reasoning_content: bool,
    pub capture_thought_signatures: bool,
}

impl Default for ChatOptions {
    fn default() -> Self {
        Self {
            temperature: None,
            max_tokens: None,
            top_p: None,
            stop_sequences: None,
            reasoning_effort: None,
            tool_choice: None,
            response_format: None,
            seed: None,
            prompt_cache_key: None,
            capture_content: true,
            capture_tool_calls: true,
            capture_usage: true,
            capture_reasoning_content: true,
            capture_thought_signatures: true,
        }
    }
}

impl ChatOptions {
    pub fn with_temperature(mut self, temperature: f64) -> Self {
        self.temperature = Some(temperature);
        self
    }

    pub fn with_max_tokens(mut self, max_tokens: u32) -> Self {
        self.max_tokens = Some(max_tokens);
        self
    }

    pub fn with_top_p(mut self, top_p: f64) -> Self {
        self.top_p = Some(top_p);
        self
    }

    pub fn with_stop_sequences(mut self, stop_sequences: Vec<String>) -> Self {
        self.stop_sequences = Some(stop_sequences);
        self
    }

    pub fn with_reasoning_effort(mut self, effort: ReasoningEffort) -> Self {
        self.reasoning_effort = Some(effort);
        self
    }

    pub fn with_tool_choice(mut self, tool_choice: impl Into<String>) -> Self {
        self.tool_choice = Some(tool_choice.into());
        self
    }

    pub fn with_response_format(mut self, format: Value) -> Self {
        self.response_format = Some(format);
        self
    }

    pub fn with_seed(mut self, seed: u64) -> Self {
        self.seed = Some(seed);
        self
    }

    pub fn with_capture_content(mut self, capture: bool) -> Self {
        self.capture_content = capture;
        self
    }

    pub fn with_capture_tool_calls(mut self, capture: bool) -> Self {
        self.capture_tool_calls = capture;
        self
    }

    pub fn with_capture_usage(mut self, capture: bool) -> Self {
        self.capture_usage = capture;
        self
    }

    pub fn with_capture_reasoning_content(mut self, capture: bool) -> Self {
        self.capture_reasoning_content = capture;
        self
    }

    pub fn with_capture_thought_signatures(mut self, capture: bool) -> Self {
        self.capture_thought_signatures = capture;
        self
    }
}

// endregion: --- Options

// region:    --- Usage

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Usage {
    pub prompt_tokens: Option<i32>,
    pub prompt_tokens_details: Option<PromptTokensDetails>,
    pub completion_tokens: Option<i32>,
    pub completion_tokens_details: Option<CompletionTokensDetails>,
    pub total_tokens: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PromptTokensDetails {
    pub cache_creation_tokens: Option<i32>,
    pub cache_creation_details: Option<CacheCreationDetails>,
    pub cached_tokens: Option<i32>,
    pub audio_tokens: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CacheCreationDetails {
    pub ephemeral_5m_tokens: Option<i32>,
    pub ephemeral_1h_tokens: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CompletionTokensDetails {
    pub accepted_prediction_tokens: Option<i32>,
    pub rejected_prediction_tokens: Option<i32>,
    pub reasoning_tokens: Option<i32>,
    pub audio_tokens: Option<i32>,
}

impl Usage {
    pub fn is_empty(&self) -> bool {
        self.prompt_tokens.is_none()
            && self.completion_tokens.is_none()
            && self.total_tokens.is_none()
    }

    /// One-line form for logs and traces.
    pub fn compact_details(&self) -> String {
        let mut parts = Vec::new();
        if let Some(prompt) = self.prompt_tokens {
            parts.push(format!("prompt={prompt}"));
        }
        if let Some(cached) = self
            .prompt_tokens_details
            .as_ref()
            .and_then(|details| details.cached_tokens)
        {
            parts.push(format!("cached={cached}"));
        }
        if let Some(completion) = self.completion_tokens {
            parts.push(format!("completion={completion}"));
        }
        if let Some(reasoning) = self
            .completion_tokens_details
            .as_ref()
            .and_then(|details| details.reasoning_tokens)
        {
            parts.push(format!("reasoning={reasoning}"));
        }
        if let Some(total) = self.total_tokens {
            parts.push(format!("total={total}"));
        }
        if parts.is_empty() {
            "usage=unknown".to_string()
        } else {
            parts.join(" ")
        }
    }
}

// endregion: --- Usage

// region:    --- StopReason

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum StopReason {
    Completed(String),
    MaxTokens(String),
    ToolCall(String),
    ContentFilter(String),
    StopSequence(String),
    Other(String),
}

impl StopReason {
    pub fn as_str(&self) -> &str {
        match self {
            StopReason::Completed(reason)
            | StopReason::MaxTokens(reason)
            | StopReason::ToolCall(reason)
            | StopReason::ContentFilter(reason)
            | StopReason::StopSequence(reason)
            | StopReason::Other(reason) => reason,
        }
    }

    pub fn is_tool_call(&self) -> bool {
        matches!(self, StopReason::ToolCall(_))
    }
}

impl From<String> for StopReason {
    fn from(reason: String) -> Self {
        let lower = reason.to_ascii_lowercase();
        if lower.contains("tool_call") || lower.contains("tool_calls") || lower == "tool_use" {
            StopReason::ToolCall(reason)
        } else if lower.contains("max_tokens") || lower.contains("length") {
            StopReason::MaxTokens(reason)
        } else if lower.contains("content_filter") || lower.contains("safety") {
            StopReason::ContentFilter(reason)
        } else if lower.contains("stop_sequence") {
            StopReason::StopSequence(reason)
        } else if lower.contains("stop") || lower.contains("end_turn") || lower == "completed" {
            StopReason::Completed(reason)
        } else {
            StopReason::Other(reason)
        }
    }
}

impl From<&str> for StopReason {
    fn from(reason: &str) -> Self {
        StopReason::from(reason.to_string())
    }
}

// endregion: --- StopReason

// region:    --- Stream

#[derive(Debug, Clone)]
pub struct StreamChunk {
    pub content: String,
}

#[derive(Debug, Clone)]
pub struct ToolCallChunk {
    pub tool_call: ToolCall,
}

/// One streamed fragment of a tool call's argument JSON, exactly as the
/// provider wrote it. `name` is what the stream has revealed so far: some
/// providers send it in the first fragment only, so it can still be empty.
#[derive(Debug, Clone)]
pub struct ToolCallArgsChunk {
    /// Which call in this response the fragment belongs to. Providers stream
    /// parallel calls interleaved, so the arguments of two calls can alternate.
    pub index: usize,
    pub name: String,
    pub delta: String,
}

/// What a finished stream adds up to.
#[derive(Debug, Clone, Default)]
pub struct StreamEnd {
    pub captured_usage: Option<Usage>,
    pub captured_stop_reason: Option<StopReason>,
    pub captured_content: Option<MessageContent>,
    pub captured_reasoning_content: Option<String>,
    pub captured_response_id: Option<String>,
    pub tool_calls: Vec<ToolCall>,
    pub thought_signatures: Vec<String>,
}

impl StreamEnd {
    pub fn captured_texts(&self) -> Vec<&str> {
        self.captured_content
            .as_ref()
            .map(MessageContent::texts)
            .unwrap_or_default()
    }

    pub fn captured_first_text(&self) -> Option<&str> {
        self.captured_content
            .as_ref()
            .and_then(MessageContent::first_text)
    }

    /// The assistant content of this reply: the streamed text plus every tool
    /// call, as the engine stores it in the transcript.
    pub fn merged_content(&self) -> MessageContent {
        let mut content = self.captured_content.clone().unwrap_or_default();
        for call in &self.tool_calls {
            content.push(ContentPart::ToolCall(call.clone()));
        }
        content
    }

    pub fn captured_tool_calls(&self) -> Vec<&ToolCall> {
        self.tool_calls.iter().collect()
    }

    pub fn captured_into_tool_calls(self) -> Vec<ToolCall> {
        self.tool_calls
    }

    pub fn captured_thought_signatures(&self) -> Vec<&str> {
        self.thought_signatures.iter().map(String::as_str).collect()
    }

    pub fn captured_into_thought_signatures(self) -> Vec<String> {
        self.thought_signatures
    }

    /// The assistant message that carries this turn's tool calls back into
    /// the transcript.
    pub fn into_assistant_message_for_tool_use(self) -> ChatMessage {
        if self.tool_calls.is_empty() {
            ChatMessage::assistant(self.captured_content.unwrap_or_default())
        } else {
            ChatMessage::assistant_tool_calls_with_thoughts(
                self.tool_calls,
                self.thought_signatures,
            )
        }
    }
}

/// One event of a streamed completion.
#[derive(Debug, Clone)]
pub enum ChatStreamEvent {
    Start,
    Chunk(StreamChunk),
    ReasoningChunk(StreamChunk),
    ThoughtSignatureChunk(StreamChunk),
    ToolCallChunk(ToolCallChunk),
    /// A fragment of the arguments of the tool call being streamed. A tool may
    /// show it to the user before the call completes (Telegram drafts do).
    ToolCallArgsChunk(ToolCallArgsChunk),
    End(StreamEnd),
}

// endregion: --- Stream
