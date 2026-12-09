//! The Telegram side of a sticker-set import: expand a set and fetch its bytes.
//!
//! The kind mapping mirrors the inbound adapter exactly (`is_video` → webm,
//! `is_animated` → tgs, else webp), so a sticker that already arrived with a
//! message keeps the same media id and is not downloaded twice.

use std::sync::Arc;

use crate::channel::telegram::client::{SetSticker, TelegramClient};
use crate::event::MediaForm;
use crate::stickers::import::{ImportedSet, ImportedSticker, SourceFuture, StickerSource};

pub struct TelegramStickerSource {
    client: Arc<TelegramClient>,
}

impl TelegramStickerSource {
    pub fn new(client: Arc<TelegramClient>) -> Arc<Self> {
        Arc::new(Self { client })
    }
}

impl StickerSource for TelegramStickerSource {
    fn platform(&self) -> &'static str {
        "telegram"
    }

    fn fetch_set<'a>(&'a self, set_name: &'a str) -> SourceFuture<'a, ImportedSet> {
        Box::pin(async move {
            let set = self.client.get_sticker_set(set_name).await?;
            let title = Some(set.title).filter(|title| !title.is_empty());
            let stickers = set
                .stickers
                .iter()
                .map(|sticker| {
                    let (mime, form) = kind_of(sticker);
                    ImportedSticker {
                        key: sticker.file_unique_id.clone(),
                        file_id: sticker.file_id.clone(),
                        emoji: sticker.emoji.clone(),
                        mime: mime.to_string(),
                        form,
                    }
                })
                .collect();

            Ok(ImportedSet {
                name: set.name,
                title,
                stickers,
            })
        })
    }

    fn download<'a>(&'a self, file_id: &'a str) -> SourceFuture<'a, Vec<u8>> {
        Box::pin(async move {
            let path = self.client.get_file(file_id).await?;
            self.client.download_file(&path).await
        })
    }
}

/// A sticker is a static webp, an animated `.tgs`, or a video `.webm`. The
/// inbound adapter uses this same mapping; a divergence would store one sticker
/// twice under two media ids.
fn kind_of(sticker: &SetSticker) -> (&'static str, MediaForm) {
    if sticker.is_video {
        ("video/webm", MediaForm::Motion)
    } else if sticker.is_animated {
        ("application/x-tgsticker", MediaForm::Animated)
    } else {
        ("image/webp", MediaForm::Still)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sticker(video: bool, animated: bool) -> SetSticker {
        SetSticker {
            file_id: "file".to_string(),
            file_unique_id: "unique".to_string(),
            emoji: Some("😅".to_string()),
            is_animated: animated,
            is_video: video,
        }
    }

    #[test]
    fn the_set_kind_matches_what_the_adapter_saw() {
        assert_eq!(
            kind_of(&sticker(false, false)),
            ("image/webp", MediaForm::Still)
        );
        assert_eq!(
            kind_of(&sticker(false, true)),
            ("application/x-tgsticker", MediaForm::Animated)
        );
        assert_eq!(
            kind_of(&sticker(true, false)),
            ("video/webm", MediaForm::Motion)
        );
        assert_eq!(
            kind_of(&sticker(true, true)),
            ("video/webm", MediaForm::Motion),
            "a video sticker wins over the animated flag"
        );
    }
}
