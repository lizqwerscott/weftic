//! Rendering outgoing text for channels that cannot parse markdown.
//!
//! The model writes GFM because the channel it answers on renders it (see
//! [`TextFormat`](crate::channel::capabilities::TextFormat)). When a send has to
//! fall back to plain text — a Telegram rich send Telegram rejected, or a draft
//! preview — the markers must go: a reader should never see `**bold**`.

/// Render `markdown` as readable plain text by dropping the block markers
/// (fences, headings, blockquotes, table rules) and the inline ones (emphasis,
/// code spans, link targets). Fenced code keeps its body verbatim.
pub fn to_plain_text(markdown: &str) -> String {
    let mut out = String::with_capacity(markdown.len() + 16);
    let mut in_fence = false;

    for line in markdown.split('\n') {
        let line = line.trim_end();
        let trimmed = line.trim_start();

        if fence_marker(trimmed) {
            in_fence = !in_fence;
            continue;
        }
        if in_fence {
            out.push_str(line);
            out.push('\n');
            continue;
        }
        if is_table_rule(trimmed) || is_rule(trimmed) {
            continue;
        }

        let body = strip_block_prefix(trimmed);
        out.push_str(&inline_text(&strip_table_pipes(body)));
        out.push('\n');
    }

    out.trim_end_matches('\n').to_string()
}

/// ```` ``` ```` or `~~~`, optionally followed by a language name.
fn fence_marker(line: &str) -> bool {
    line.starts_with("```") || line.starts_with("~~~")
}

/// A table separator row such as `|---|:--:|`.
fn is_table_rule(line: &str) -> bool {
    line.starts_with('|')
        && line.ends_with('|')
        && line.len() > 2
        && line.trim_matches('|').split('|').all(|cell| {
            let cell = cell.trim();
            !cell.is_empty() && cell.chars().all(|c| c == '-' || c == ':')
        })
}

/// A horizontal rule (`---`, `***`, `___`) on its own line.
fn is_rule(line: &str) -> bool {
    let marker = line.chars().next();
    matches!(marker, Some('-' | '*' | '_'))
        && line.chars().count() >= 3
        && line.chars().all(|c| Some(c) == marker)
}

/// Drop `>` quotes and `#` heading markers; keep list bullets, which read fine.
fn strip_block_prefix(mut line: &str) -> &str {
    loop {
        if let Some(rest) = line.strip_prefix("> ") {
            line = rest.trim_start();
            continue;
        }
        if line == ">" {
            return "";
        }
        let without_hashes = line.trim_start_matches('#');
        if without_hashes.len() < line.len()
            && (without_hashes.is_empty() || without_hashes.starts_with(' '))
        {
            line = without_hashes.trim_start();
            continue;
        }
        return line;
    }
}

/// `| a | b |` reads as `a | b` without the outer pipes.
fn strip_table_pipes(line: &str) -> String {
    if line.starts_with('|') && line.ends_with('|') && line.len() > 2 {
        line[1..line.len() - 1]
            .split('|')
            .map(str::trim)
            .collect::<Vec<_>>()
            .join(" | ")
    } else {
        line.to_string()
    }
}

fn inline_text(text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut out = String::with_capacity(text.len());
    let mut i = 0;

    while i < chars.len() {
        match chars[i] {
            '\\' if chars.get(i + 1).is_some_and(|c| c.is_ascii_punctuation()) => {
                out.push(chars[i + 1]);
                i += 2;
            }
            '`' => match find_char(&chars, i + 1, '`') {
                Some(end) => {
                    out.extend(&chars[i + 1..end]);
                    i = end + 1;
                }
                None => {
                    out.push('`');
                    i += 1;
                }
            },
            '!' if chars.get(i + 1) == Some(&'[') => match link_at(&chars, i + 1) {
                Some((label, url, next)) => {
                    push_link(&mut out, &label, &url);
                    i = next;
                }
                None => {
                    out.push('!');
                    i += 1;
                }
            },
            '[' => match link_at(&chars, i) {
                Some((label, url, next)) => {
                    push_link(&mut out, &label, &url);
                    i = next;
                }
                None => {
                    out.push('[');
                    i += 1;
                }
            },
            marker @ ('*' | '_' | '~') => {
                let run = run_len(&chars, i, marker);
                let width = if run >= 2 { 2 } else { 1 };
                // A lone `_` inside a word names a symbol (`snake_case`), it
                // does not open emphasis.
                let intra_word = marker == '_' && i > 0 && chars[i - 1].is_alphanumeric();
                let close = closing_run(&chars, i + run, marker, width);
                match close.filter(|_| !intra_word) {
                    Some(close) => {
                        let inner: String = chars[i + run..close].iter().collect();
                        out.push_str(&inline_text(&inner));
                        i = close + width;
                    }
                    None => {
                        out.extend(&chars[i..i + run]);
                        i += run;
                    }
                }
            }
            other => {
                out.push(other);
                i += 1;
            }
        }
    }

    out
}

fn push_link(out: &mut String, label: &str, url: &str) {
    out.push_str(&inline_text(label));
    if !url.is_empty() {
        out.push_str(" (");
        out.push_str(url);
        out.push(')');
    }
}

/// Parse `[label](url)` or `[label][ref]` starting at `start`, returning the
/// label, the target, and the index just past the closing bracket.
fn link_at(chars: &[char], start: usize) -> Option<(String, String, usize)> {
    let close = find_char(chars, start + 1, ']')?;
    let label: String = chars[start + 1..close].iter().collect();

    match chars.get(close + 1) {
        Some('(') => {
            let end = find_char(chars, close + 2, ')')?;
            let url: String = chars[close + 2..end].iter().collect();
            Some((label, url, end + 1))
        }
        Some('[') => {
            let end = find_char(chars, close + 2, ']')?;
            Some((label, String::new(), end + 1))
        }
        _ => Some((label, String::new(), close + 1)),
    }
}

fn find_char(chars: &[char], from: usize, needle: char) -> Option<usize> {
    chars[from.min(chars.len())..]
        .iter()
        .position(|c| *c == needle)
        .map(|offset| from + offset)
}

fn run_len(chars: &[char], from: usize, marker: char) -> usize {
    chars[from..].iter().take_while(|c| **c == marker).count()
}

fn closing_run(chars: &[char], from: usize, marker: char, width: usize) -> Option<usize> {
    let mut i = from;
    while i < chars.len() {
        if chars[i] == marker && run_len(chars, i, marker) >= width {
            return Some(i);
        }
        i += 1;
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn block_markers_go_but_list_bullets_stay() {
        let plain = to_plain_text("# Title\n\n> quoted line\n\n- one\n- two\n\n---");

        assert_eq!(plain, "Title\n\nquoted line\n\n- one\n- two");
    }

    #[test]
    fn inline_markers_go() {
        assert_eq!(
            to_plain_text("a **bold** and *italic* and ~~gone~~ word"),
            "a bold and italic and gone word"
        );
    }

    #[test]
    fn inline_code_keeps_its_text() {
        assert_eq!(to_plain_text("run `cargo test` now"), "run cargo test now");
    }

    #[test]
    fn links_keep_the_target_in_parentheses() {
        assert_eq!(
            to_plain_text("see [the docs](https://example.com/a) and ![cover](tg://photo?id=x)"),
            "see the docs (https://example.com/a) and cover (tg://photo?id=x)"
        );
    }

    #[test]
    fn snake_case_names_survive() {
        assert_eq!(
            to_plain_text("edit_message_text is a fn"),
            "edit_message_text is a fn"
        );
    }

    #[test]
    fn tables_lose_their_pipes_and_rule() {
        let plain = to_plain_text("| a | **b** |\n|---|:-:|\n| 1 | 2 |");

        assert_eq!(plain, "a | b\n1 | 2");
    }

    #[test]
    fn fenced_code_keeps_its_body_verbatim() {
        let plain = to_plain_text("before\n```rust\nlet x = **1**;\n```\nafter");

        assert_eq!(plain, "before\nlet x = **1**;\nafter");
    }

    #[test]
    fn a_plain_marker_survives_when_it_has_no_partner() {
        assert_eq!(to_plain_text("2 * 3 = 6"), "2 * 3 = 6");
    }
}
