//! Channel capabilities: what a channel can do, independent of transport.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamMode {
    Off,
    Draft,
    InPlace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplyMode {
    Automatic,
    MessageTool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelCapabilities {
    pub stream: StreamMode,
    pub reply: ReplyMode,
    /// Whether the channel renders markdown in outgoing text. The prompt tells
    /// the model either way, so this is not only a send-side switch.
    pub markdown: bool,
}

impl ChannelCapabilities {
    pub const fn new(stream: StreamMode, reply: ReplyMode) -> Self {
        Self {
            stream,
            reply,
            markdown: false,
        }
    }

    pub const fn with_markdown(mut self, markdown: bool) -> Self {
        self.markdown = markdown;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn capabilities_carry_both_axes() {
        let capabilities = ChannelCapabilities::new(StreamMode::InPlace, ReplyMode::Automatic);

        assert_eq!(capabilities.stream, StreamMode::InPlace);
        assert_eq!(capabilities.reply, ReplyMode::Automatic);
        assert!(!capabilities.markdown);
    }

    #[test]
    fn markdown_is_opt_in() {
        let capabilities =
            ChannelCapabilities::new(StreamMode::Off, ReplyMode::MessageTool).with_markdown(true);

        assert!(capabilities.markdown);
    }
}
