use std::fs::File;
use std::io::{BufRead, BufReader, Seek, SeekFrom};
use std::path::Path;

use serde_json::Value;

const MAX_TRANSCRIPT_SCAN_BYTES: u64 = 32 * 1024 * 1024;
const MIN_RULE_WORDS: usize = 3;
const PASTE_CLOSE: &str = "</pasted_content";

/// The last message the user typed, from a Claude Code transcript. Notifications, accepted suggestions, and
/// programmatic prompts carry another origin or source and never count.
pub(super) fn last_typed_prompt(transcript: &Path) -> Option<String> {
    let mut file = File::open(transcript).ok()?;
    let len = file.metadata().ok()?.len();
    file.seek(SeekFrom::Start(
        len.saturating_sub(MAX_TRANSCRIPT_SCAN_BYTES),
    ))
    .ok()?;
    let mut last = None;
    for line in BufReader::new(file).split(b'\n') {
        let Ok(entry) = serde_json::from_slice::<TypedEntry>(&line.ok()?) else {
            continue;
        };
        if entry.is_typed_by_user() {
            last = Some(entry);
        }
    }
    last?.text()
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct TypedEntry {
    #[serde(rename = "type")]
    kind: String,
    prompt_source: String,
    origin: Origin,
    #[serde(default)]
    is_sidechain: bool,
    message: Value,
}

#[derive(serde::Deserialize)]
struct Origin {
    kind: String,
}

impl TypedEntry {
    fn is_typed_by_user(&self) -> bool {
        self.kind == "user"
            && self.prompt_source == "typed"
            && self.origin.kind == "human"
            && !self.is_sidechain
    }

    fn text(&self) -> Option<String> {
        match self.message.get("content")? {
            Value::String(s) => Some(s.clone()),
            Value::Array(parts) => Some(
                parts
                    .iter()
                    .filter_map(|p| p.get("text").and_then(Value::as_str))
                    .collect::<Vec<_>>()
                    .join("\n"),
            ),
            _ => None,
        }
    }
}

/// Whether `value` is one or more whole consecutive sentences the user typed, ignoring case, spacing, and outer
/// punctuation. Whole sentences only: "use cents" must not match "don't use cents".
pub(super) fn is_stated_by_user(prompt: &str, value: &str) -> bool {
    let wanted = sentences(value);
    let words: usize = wanted
        .iter()
        .map(|s| s.text.split_whitespace().count())
        .sum();
    words >= MIN_RULE_WORDS
        && sentences(&without_quoted_blocks(prompt))
            .windows(wanted.len())
            .any(|run| {
                run.iter()
                    .zip(&wanted)
                    .all(|(typed, want)| !typed.is_question && typed.text == want.text)
            })
}

struct Sentence {
    text: String,
    is_question: bool,
}

fn sentences(text: &str) -> Vec<Sentence> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut chars = text.chars().peekable();
    while let Some(ch) = chars.next() {
        current.push(ch);
        let ends = match ch {
            '\n' => true,
            '.' | '!' | '?' => chars.peek().is_none_or(|next| next.is_whitespace()),
            _ => false,
        };
        if ends || chars.peek().is_none() {
            let normalized = current
                .split_whitespace()
                .collect::<Vec<_>>()
                .join(" ")
                .to_lowercase();
            let trimmed = normalized.trim_matches(|c: char| !c.is_alphanumeric());
            if !trimmed.is_empty() {
                out.push(Sentence {
                    text: trimmed.to_string(),
                    is_question: normalized.contains('?'),
                });
            }
            current.clear();
        }
    }
    out
}

/// Drop pasted blocks, code fences, and `>` quotes: text the user sent but did not necessarily say.
fn without_quoted_blocks(prompt: &str) -> String {
    let mut out = String::with_capacity(prompt.len());
    let mut rest = prompt;
    while let Some(start) = rest.find("<pasted_content") {
        out.push_str(&rest[..start]);
        out.push('\n');
        rest = rest[start..]
            .rfind(PASTE_CLOSE)
            .map_or("", |end| &rest[start + end + PASTE_CLOSE.len()..]);
    }
    out.push_str(rest);

    let mut in_fence = false;
    let mut kept = String::with_capacity(out.len());
    for line in out.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with("```") {
            in_fence = !in_fence;
        } else if !in_fence && !trimmed.starts_with('>') {
            kept.push_str(line);
        }
        kept.push('\n');
    }
    kept
}

#[cfg(test)]
mod tests {
    use super::is_stated_by_user;

    #[test]
    fn whole_typed_sentences_count() {
        let prompt =
            "ok bro, let's go. Never change a settled invoice!  Use cents\n- run the tests first";
        for value in [
            "Never change a settled invoice.",
            "never change  a settled invoice",
            "Never change a settled invoice. Use cents.",
            "Run the tests first.",
        ] {
            assert!(is_stated_by_user(prompt, value), "{value}");
        }
    }

    #[test]
    fn partial_reworded_or_unsaid_text_does_not_count() {
        for (prompt, value) in [
            ("Don't use integer cents.", "use integer cents"),
            ("If it is a refund, use integer cents.", "use integer cents"),
            (
                "Should we use integer cents?",
                "Should we use integer cents",
            ),
            (
                "Never change a settled invoice.",
                "Never edit a settled invoice.",
            ),
            ("Yes. do it.", "yes"),
            (
                "Use cents. Please run the tests.",
                "Use cents. run the tests.",
            ),
            ("", "Use integer cents."),
        ] {
            assert!(!is_stated_by_user(prompt, value), "{prompt} / {value}");
        }
    }

    #[test]
    fn pasted_quoted_and_fenced_text_does_not_count() {
        let value = "Always use integer cents.";
        for prompt in [
            "look:\n<pasted_content id=\"a\">\nAlways use integer cents.\n</pasted_content id=\"a\">\nthoughts",
            "<pasted_content>\nx </pasted_content>\nAlways use integer cents.\n</pasted_content>",
            "<pasted_content>\nAlways use integer cents.",
            "> Always use integer cents.",
            "```\nAlways use integer cents.\n```",
        ] {
            assert!(!is_stated_by_user(prompt, value), "{prompt}");
        }
        assert!(is_stated_by_user(
            "<pasted_content id=\"a\">x</pasted_content id=\"a\">\nAlways use integer cents.",
            value
        ));
    }
}
