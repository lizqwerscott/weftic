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

/// What the channel does with outgoing text. Declared by the channel and read
/// by the prompt, so the model writes text the channel can actually show —
/// declaring a format only on the send side would let the model produce
/// markers the reader then sees literally.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TextFormat {
    /// No rendering at all: markers would be shown verbatim.
    Plain,
    /// Markdown without GFM tables (QQ renders a restricted subset).
    Markdown,
    /// GitHub-Flavored Markdown: headings, tables and fences, plus Telegram's
    /// rich-message extensions.
    Rich,
}

impl TextFormat {
    /// Whether the channel renders markdown markers at all.
    pub fn markdown(self) -> bool {
        self != TextFormat::Plain
    }

    /// Whether the channel renders GFM tables (`| a | b |` + a separator row).
    /// Tables are the one GFM feature QQ lacks, so they gate prompts separately.
    pub fn tables(self) -> bool {
        matches!(self, TextFormat::Rich)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChannelCapabilities {
    pub stream: StreamMode,
    pub reply: ReplyMode,
    pub format: TextFormat,
}

impl ChannelCapabilities {
    pub const fn new(stream: StreamMode, reply: ReplyMode) -> Self {
        Self {
            stream,
            reply,
            format: TextFormat::Plain,
        }
    }

    pub const fn with_format(mut self, format: TextFormat) -> Self {
        self.format = format;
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
        assert_eq!(capabilities.format, TextFormat::Plain);
    }

    #[test]
    fn text_format_is_opt_in() {
        let capabilities = ChannelCapabilities::new(StreamMode::Off, ReplyMode::MessageTool)
            .with_format(TextFormat::Markdown);

        assert_eq!(capabilities.format, TextFormat::Markdown);
        assert!(capabilities.format.markdown());
        assert!(!capabilities.format.tables());
    }

    #[test]
    fn rich_text_renders_tables_and_plain_does_not() {
        assert!(TextFormat::Rich.markdown());
        assert!(TextFormat::Rich.tables());
        assert!(!TextFormat::Plain.markdown());
        assert!(!TextFormat::Plain.tables());
    }
}
