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

/// Split on closing punctuation and blank lines. A single line break is only wrapping, and unclear endings stay
/// joined, so a fragment never passes for a sentence the user wrote.
fn sentences(text: &str) -> Vec<Sentence> {
    let mut out = Vec::new();
    let mut current = String::new();
    for line in text.lines() {
        if line.trim().is_empty() && !current.trim_end().ends_with(':') {
            push_sentence(&mut out, &mut current);
        }
        for word in line.split_whitespace() {
            current.push_str(word);
            current.push(' ');
            if ends_sentence(word) {
                push_sentence(&mut out, &mut current);
            }
        }
    }
    push_sentence(&mut out, &mut current);
    out
}

fn ends_sentence(word: &str) -> bool {
    let word = word.trim_end_matches(['"', '\'', ')', '*', '_', '`']);
    if word.ends_with(['!', '?']) {
        return true;
    }
    word.strip_suffix('.').is_some_and(|stem| {
        let stem = stem.trim_start_matches(|c: char| !c.is_alphanumeric());
        // "e.g.", "i.e.", and "..." do not end a sentence.
        let is_dotted = stem.ends_with('.') || (stem.len() <= 5 && stem.contains('.'));
        !is_dotted && !["etc", "vs", "no"].contains(&stem.to_lowercase().as_str())
    })
}

fn push_sentence(out: &mut Vec<Sentence>, current: &mut String) {
    let normalized = std::mem::take(current).to_lowercase();
    let text = normalized.trim_matches(|c: char| !c.is_alphanumeric());
    if !text.is_empty() {
        out.push(Sentence {
            text: text.to_string(),
            is_question: normalized.contains('?'),
        });
    }
}

/// Drop text the user sent but did not necessarily say as a rule: pasted blocks, code, `>` quotes, and lists,
/// whose items depend on the line that introduces them.
fn without_quoted_blocks(prompt: &str) -> String {
    let mut out = String::with_capacity(prompt.len());
    let mut rest = prompt;
    while let Some(start) = rest.find("<pasted_content") {
        out.push_str(&rest[..start]);
        out.push_str("\n\n");
        rest = rest[start..]
            .rfind(PASTE_CLOSE)
            .and_then(|end| rest[start + end..].split_once('>'))
            .map_or("", |(_, after)| after);
    }
    out.push_str(rest);

    let mut kept = String::with_capacity(out.len());
    let mut fence: Option<&str> = None;
    let mut skipping_block = false;
    let mut after_list = false;
    for line in out.lines() {
        let trimmed = line.trim();
        if let Some(open) = fence {
            if trimmed.starts_with(open) && trimmed.trim_start_matches(&open[..1]).is_empty() {
                fence = None;
            }
        } else if let Some(open) = fence_marker(trimmed) {
            fence = Some(open);
        } else if trimmed.is_empty() {
            skipping_block = false;
        } else if skipping_block
            || line.starts_with("    ")
            || line.starts_with('\t')
            || (after_list && line.starts_with(' '))
            || starts_quote_or_list(trimmed)
        {
            skipping_block = true;
            after_list = true;
        } else {
            after_list = false;
            kept.push_str(line);
        }
        kept.push('\n');
    }
    kept
}

fn fence_marker(line: &str) -> Option<&str> {
    let marker = line.chars().next().filter(|c| matches!(c, '`' | '~'))?;
    let len = line.len() - line.trim_start_matches(marker).len();
    (len >= 3).then(|| &line[..len])
}

fn starts_quote_or_list(line: &str) -> bool {
    let after_number = line.trim_start_matches(|c: char| c.is_ascii_digit());
    line.starts_with('>')
        || ["- ", "* ", "+ ", "• "].iter().any(|m| line.starts_with(m))
        || (after_number.len() < line.len()
            && (after_number.starts_with(". ") || after_number.starts_with(") ")))
}

#[cfg(test)]
mod tests {
    use super::is_stated_by_user;

    #[test]
    fn whole_typed_sentences_count() {
        let prompt =
            "ok bro, let's go. Never change a settled invoice!  Use cents\n\nrun the\ntests first";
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
    fn leading_spaces_do_not_hide_a_typed_sentence() {
        let value = "Use integer cents.";
        for prompt in [
            " Use integer cents.",
            "ok.\n\n  Use integer cents.",
            "<pasted_content id=\"a\">x</pasted_content id=\"a\"> Use integer cents.",
        ] {
            assert!(is_stated_by_user(prompt, value), "{prompt}");
        }
        assert!(!is_stated_by_user(
            "Example:\n\n    Use integer cents.",
            value
        ));
        assert!(!is_stated_by_user(
            "Example.\n\n    Use integer cents.",
            value
        ));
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
    fn text_cut_from_its_context_does_not_count() {
        let value = "Use integer cents.";
        for prompt in [
            "Don't\nuse integer cents.",
            "Don't... use integer cents.",
            "Avoid bad habits, e.g. use integer cents.",
            "Never do this:\n\nuse integer cents.",
            "Never do these:\n- skip the tests.\n- use integer cents.",
            "Never do these:\n\n1. skip the tests.\n2) use integer cents.",
            "Never do these:\n- skip the tests.\n\n  Use integer cents.",
        ] {
            assert!(!is_stated_by_user(prompt, value), "{prompt}");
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
            "Example:\n~~~text\nAlways use integer cents.\n~~~",
            "````\n```\n\nAlways use integer cents.\n````",
        ] {
            assert!(!is_stated_by_user(prompt, value), "{prompt}");
        }
        assert!(is_stated_by_user(
            "<pasted_content id=\"a\">x</pasted_content id=\"a\">\nAlways use integer cents.",
            value
        ));
    }
}
