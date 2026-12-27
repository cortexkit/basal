//! A run's text when it doesn't fit in one reply, and reading on in it.
//!
//! Everything a model sees of one reply stays within the tool-provider
//! contract's model-visible limits. A run that needs more completes all the
//! same: its first reply shows the start of the value and says how to read
//! the rest, and `codemode({run_id, offset})` returns the next piece.

use basal_core::codemode::store::{self, RunOwner, Status};
use basal_core::codemode::{READ_ON, grouped, retention::RETENTION_MS};
use cortexkit_role_tool_provider::result::{
    ContentPart, MAX_MODEL_VISIBLE_BYTES, MAX_MODEL_VISIBLE_LINES, ToolResult, text_lines,
};

use super::*;

/// How much text still fits.
#[derive(Clone, Copy)]
pub(super) struct Room {
    bytes: usize,
    lines: usize,
}

impl Room {
    pub(super) const REPLY: Self = Self::new(MAX_MODEL_VISIBLE_BYTES, MAX_MODEL_VISIBLE_LINES);

    const fn new(bytes: usize, lines: usize) -> Self {
        Self { bytes, lines }
    }

    pub(super) fn holds(self, text: &str) -> bool {
        text.len() <= self.bytes && text_lines(text) <= self.lines
    }

    pub(super) fn less(self, text: &str) -> Self {
        Self::new(
            self.bytes.saturating_sub(text.len()),
            self.lines.saturating_sub(text_lines(text)),
        )
    }

    /// The longest start of `text` that fits, never splitting a character.
    fn start(self, text: &str) -> &str {
        let Some(last_line) = self.lines.checked_sub(1) else {
            return "";
        };
        let head = basal_proto::utf8_prefix(text, self.bytes);
        match head.match_indices('\n').nth(last_line) {
            Some((at, _)) => &head[..=at],
            None => head,
        }
    }

    /// The longest end of `text` that fits, never splitting a character.
    fn end(self, text: &str) -> &str {
        let Some(last_line) = self.lines.checked_sub(1) else {
            return "";
        };
        let mut from = text.len().saturating_sub(self.bytes);
        while !text.is_char_boundary(from) {
            from += 1;
        }
        let tail = &text[from..];
        let body = tail.strip_suffix('\n').unwrap_or(tail);
        match body.rmatch_indices('\n').nth(last_line) {
            Some((at, _)) => &tail[at + 1..],
            None => tail,
        }
    }
}

/// The parts of a cut reply that aren't the value are bounded, so the value
/// gets everything they leave.
const CONSOLE: Room = Room::new(8 * 1024, 200);
const CALLS_AND_WARNINGS: Room = Room::new(4 * 1024, 80);
const ERROR: Room = Room::new(16 * 1024, 400);

/// The largest value shown as indented JSON. A larger one is compact, because
/// indentation would use up much of every reply.
const INDENTED: Room = Room::new(40_000, 1_500);

const REST_LEFT_OUT: &str = "[The rest of this part is left out.]\n";
const START_LEFT_OUT: &str = "[The start of the output is left out.]\n";

/// All a model can read of a run: the returned value, then the console
/// output. It depends only on what is stored, so an offset names the same
/// byte in every reply about the run.
pub(super) struct Readable {
    text: String,
    /// How much of `text` is the value. The console output follows.
    value_bytes: usize,
}

impl Readable {
    pub(super) fn of(run: &Value) -> Self {
        let mut text = match run.get("value") {
            None | Some(Value::Null) => String::new(),
            Some(Value::String(value)) => value.clone(),
            Some(value) => {
                let mut indented = BoundedText::new(INDENTED.bytes);
                indented.json(value, true);
                if !indented.full && INDENTED.holds(&indented.text) {
                    indented.text
                } else {
                    value.to_string()
                }
            }
        };
        let value_bytes = text.len();
        let output = run["output"].as_str().unwrap_or("");
        if !output.is_empty() {
            if !text.is_empty() {
                text.push_str(if text.ends_with('\n') { "\n" } else { "\n\n" });
            }
            text.push_str("Output:\n");
            text.push_str(output);
        }
        Self { text, value_bytes }
    }

    pub(super) fn value(&self) -> &str {
        &self.text[..self.value_bytes]
    }
}

/// The text of a first reply, by section, each ending in a line break.
pub(super) struct Sections {
    pub(super) status: String,
    /// Says that the value was too large to keep. Empty for other runs.
    pub(super) not_kept: String,
    pub(super) dollars: String,
    pub(super) error: String,
    pub(super) value: String,
    pub(super) output: String,
    pub(super) calls: String,
    pub(super) warnings: String,
}

impl Sections {
    pub(super) fn whole(&self) -> String {
        [
            self.status.as_str(),
            &self.not_kept,
            &self.dollars,
            &self.error,
            &self.value,
            &self.output,
            &self.calls,
            &self.warnings,
        ]
        .concat()
    }

    /// The reply when `whole` doesn't fit in `room`, and whether part of the
    /// readable text is missing from it.
    pub(super) fn cut(mut self, run: &Value, id: &str, room: Room) -> (String, bool) {
        let readable = Readable::of(run);
        // An earlier build stored only the head of a large value. That run has
        // no value to read on in, and its head is small enough to show whole.
        let has_value = run.get("value").is_some_and(|value| !value.is_null());
        if has_value {
            self.value = value_section(readable.value(), false);
            let whole = self.whole();
            if room.holds(&whole) {
                return (whole, false);
            }
        }
        self.error = shorten(self.error, ERROR);
        let mut console_bytes = 0;
        let output = run["output"].as_str().unwrap_or("");
        if !CONSOLE.holds(output) {
            let tail = CONSOLE.less(START_LEFT_OUT).end(output);
            console_bytes = tail.len();
            self.output = format!("\nOutput:\n{START_LEFT_OUT}{tail}");
            end_line(&mut self.output);
        }
        if !CALLS_AND_WARNINGS.holds(&format!("{}{}", self.calls, self.warnings)) {
            // Warnings may use what the calls leave, and at least half.
            let left = CALLS_AND_WARNINGS.less(&self.calls);
            self.warnings = shorten(
                self.warnings,
                Room::new(
                    left.bytes.max(CALLS_AND_WARNINGS.bytes / 2),
                    left.lines.max(CALLS_AND_WARNINGS.lines / 2),
                ),
            );
            self.calls = shorten(self.calls, CALLS_AND_WARNINGS.less(&self.warnings));
        }
        let can_read_on = run[READ_ON] == true;
        let line = |shown| size_line(&readable, shown, console_bytes, id, can_read_on);
        let mut shown = 0;
        if has_value {
            self.value = value_section("", true);
            // The line is longest when it names the largest offset.
            let left = room.less(&self.whole()).less(&line(readable.text.len()));
            shown = left.start(readable.value()).len();
            self.value = value_section(&readable.text[..shown], shown < readable.value_bytes);
        }
        let partial = shown < readable.value_bytes || console_bytes != 0;
        if partial {
            self.not_kept.push_str(&line(shown));
        }
        (self.whole(), partial)
    }
}

fn value_section(value: &str, cut: bool) -> String {
    let mut text = format!("\nReturn value{}:\n{value}", if cut { ", cut" } else { "" });
    end_line(&mut text);
    // An empty value still has its own line, as in a reply that fits.
    if value.is_empty() {
        text.push('\n');
    }
    text
}

fn end_line(text: &mut String) {
    if !text.ends_with('\n') {
        text.push('\n');
    }
}

pub(super) fn shorten(text: String, room: Room) -> String {
    if room.holds(&text) {
        return text;
    }
    // One byte for the line break after a line cut in the middle.
    let mut room = room.less(REST_LEFT_OUT);
    room.bytes = room.bytes.saturating_sub(1);
    let head = room.start(&text);
    // Prefer whole lines, unless a very long line would cost half the room.
    let end = head
        .rfind('\n')
        .map(|at| at + 1)
        .filter(|end| *end > head.len() / 2)
        .unwrap_or(head.len());
    let mut short = head[..end].to_owned();
    end_line(&mut short);
    short.push_str(REST_LEFT_OUT);
    short
}

fn next_read(id: &str, offset: usize) -> String {
    // Written out to keep the order; `json!` sorts its members.
    format!(
        "codemode({{\"run_id\":{},\"offset\":{offset}}})",
        Value::from(id)
    )
}

/// Stands directly under the status, because a harness may cut the reply
/// shorter than basal did. The offset is where the shown value ends, and the
/// words say that any other can be read too, so the line stays right.
fn size_line(
    readable: &Readable,
    shown: usize,
    console_bytes: usize,
    id: &str,
    can_read_on: bool,
) -> String {
    let count = |bytes: usize| grouped(bytes as u64);
    let shown_part = if readable.value_bytes == 0 {
        format!("last {}", count(console_bytes))
    } else {
        format!("first {}", count(shown))
    };
    let next = if can_read_on {
        format!(
            "Read on from any byte for 24 hours: {}",
            next_read(id, shown)
        )
    } else {
        "Return less to see it whole.".to_owned()
    };
    format!(
        "Large result: {} bytes, the {shown_part} are shown. {next}\n",
        count(readable.text.len())
    )
}

/// Whether a `codemode` call reads an earlier result instead of running a
/// program. A call with an `offset` but no `run_id` belongs here too, so that
/// its refusal can say what is missing.
pub(crate) fn is_read(request: &ToolCallRequest) -> bool {
    ["run_id", "offset"]
        .iter()
        .any(|field| request.arguments.get(field).is_some())
}

fn read_arguments(arguments: &Value) -> Result<(&str, u64), ErrorBody> {
    let has = |field: &str| arguments.get(field).is_some();
    let refuse = |field, message: &str| Err(crate::tool::invalid(field, message));
    if !has("run_id") {
        return if has("code") {
            refuse(
                "offset",
                "offset goes only with run_id, to read on in an earlier result.",
            )
        } else {
            refuse(
                "run_id",
                "Give code to run a program, or run_id to read on in an earlier result.",
            )
        };
    }
    if has("code") {
        return refuse(
            "run_id",
            "Give either code or run_id, not both: code runs a program, run_id reads on in an earlier result.",
        );
    }
    for field in ["limits", "description"] {
        if has(field) {
            return refuse(
                field,
                &format!("{field} goes only with code. Reading on takes run_id and offset."),
            );
        }
    }
    if arguments
        .as_object()
        .is_some_and(|fields| fields.keys().any(|key| key != "run_id" && key != "offset"))
    {
        return refuse("arguments", "Reading on takes only run_id and offset.");
    }
    let Some(id) = arguments["run_id"].as_str() else {
        return refuse(
            "run_id",
            "run_id must be text, as an earlier reply gave it.",
        );
    };
    let offset = match arguments.get("offset") {
        None => 0,
        Some(offset) => match offset.as_u64() {
            Some(offset) => offset,
            None => {
                return refuse(
                    "offset",
                    "offset must be a whole number of bytes, 0 or more.",
                );
            }
        },
    };
    Ok((id, offset))
}

impl Codemode {
    /// Reads on in a finished run's text. It only reads the store: no
    /// program starts, no scope opens and no concurrency slot is used.
    pub(crate) fn read_on(
        &self,
        context: &crate::tool::Context,
        request: &ToolCallRequest,
    ) -> Result<Value, ErrorBody> {
        self.read_on_with_origin(context, request)
            .map_err(super::InvocationRefusal::into_error)
    }

    pub(crate) fn read_on_with_origin(
        &self,
        context: &crate::tool::Context,
        request: &ToolCallRequest,
    ) -> Result<Value, super::InvocationRefusal> {
        check_pin(request)?;
        let (scope, agent_id) = runner(context)?;
        let (id, offset) = read_arguments(&request.arguments)?;
        let owner = match &agent_id {
            Some(agent_id) => RunOwner::Agent(agent_id),
            None => RunOwner::Worker(&scope.scope_ref),
        };
        // One answer for every reason, so a caller can't learn that another
        // caller's run exists.
        let not_found = || {
            ErrorBody::new(
                "run_not_found",
                "No such result. Results can be read for 24 hours.",
            )
        };
        let (status, ended_at) = match store::owned_run(&self.store, id, owner).map_err(storage)? {
            store::OwnedRun::Found(status, ended_at) => (status, ended_at),
            store::OwnedRun::Missing => return Err(not_found().into()),
            store::OwnedRun::Restored => {
                return Err(super::InvocationRefusal::Restored(not_found()));
            }
        };
        if status == Status::Running {
            return Err(ErrorBody::new(
                "run_not_finished",
                "This program is still running. Its result can be read once it has finished.",
            )
            .into());
        }
        // The sweep that prunes a run can be late, and mustn't extend the time.
        if ended_at.is_none_or(|at| self.clock.now_ms().saturating_sub(at) > RETENTION_MS) {
            return Err(not_found().into());
        }
        let run = self
            .supervisor
            .result(id)
            .map_err(storage)?
            .ok_or_else(not_found)?;
        let reply = ToolResult::new(vec![ContentPart::text(read(id, &run, offset))]);
        Ok(checked(&reply))
    }
}

pub(super) fn read(id: &str, run: &Value, offset: u64) -> String {
    let readable = Readable::of(run);
    let total = readable.text.len();
    let mut start = usize::try_from(offset).unwrap_or(total).min(total);
    while !readable.text.is_char_boundary(start) {
        start -= 1;
    }
    let count = |bytes: usize| grouped(bytes as u64);
    let mut reply = not_kept(run);
    if start == total {
        if total != 0 || reply.is_empty() {
            reply.push_str(&format!(
                "The end is reached: the text has {} bytes.\n",
                count(total)
            ));
        }
        return reply;
    }
    let line = |end: usize| {
        let range = format!(
            "Bytes {} to {} of {}",
            count(start),
            count(end),
            count(total)
        );
        if end == total {
            format!("{range} (end)\n")
        } else {
            format!("{range}. Read on: {}\n", next_read(id, end))
        }
    };
    // `total - 1` never ends the text and has as many digits as any offset
    // that doesn't, so the line for it is the longest.
    let left = Room::REPLY.less(&reply).less(&line(total - 1));
    let piece = left.start(&readable.text[start..]);
    reply.push_str(&line(start + piece.len()));
    reply.push_str(piece);
    reply
}
