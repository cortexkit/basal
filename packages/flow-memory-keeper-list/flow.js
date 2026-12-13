// Wake the owning agent with Magic Context's daily keeper decisions. The event
// body is already resolved by Basal's events_get preamble. Calls are commands
// for the agent to run later; this flow never applies or restores a memory.
const BODY_MAX = 4096;
const DETAIL_MAX = 120;

function utf8Bytes(value) {
  return value.replace(/[\u0080-\u07ff]|[\ud800-\udbff][\udc00-\udfff]|[\u0800-\uffff]/g,
    char => char.length === 2 ? 'xxxx' : char.charCodeAt(0) <= 0x7ff ? 'xx' : 'xxx').length;
}

function cut(value, bytes) {
  let out = '';
  let size = 0;
  for (const char of value) {
    const code = char.codePointAt(0);
    const next = code <= 0x7f ? 1 : code <= 0x7ff ? 2 : code <= 0xffff ? 3 : 4;
    if (size + next > bytes) break;
    out += char;
    size += next;
  }
  return out;
}

const line = value => String(value ?? '').replace(/\s+/g, ' ').trim();
function clipped(value) {
  const text = line(value);
  return utf8Bytes(text) <= DETAIL_MAX ? text : cut(text, DETAIL_MAX - 3) + '…';
}

function title(value) {
  const chars = Array.from(value);
  return chars.length <= 200 ? value : chars.slice(0, 199).join('') + '…';
}

function details(item, notes, excerpts) {
  let suffix = '';
  const extra = [];
  if (typeof item.truncated === 'string' && item.truncated) {
    extra.push(`  ${clipped(item.truncated)}`);
  } else {
    // evidence.note is the keeper's explanation. Top-level reason only says
    // why an item needs review, so it would add no useful decision context.
    if (notes) {
      const note = clipped(item.evidence?.note);
      if (note) suffix = ` — ${note}`;
    }
    if (excerpts && item.verdict === 'rewrite') {
      const replacement = clipped(item.new_text);
      if (replacement) extra.push(`  new: ${replacement}`);
    }
  }
  return { suffix, extra };
}

function proposalBlock(item, notes, excerpts) {
  const detail = details(item, notes, excerpts);
  return [
    `- ${item.id} ${line(item.verdict)}, confidence ${item.confidence}${detail.suffix}`,
    ...detail.extra,
    `  accept ctx_memory ${JSON.stringify(item.calls.accept)}`,
    `  keep ctx_memory ${JSON.stringify(item.calls.decline)}`,
  ].join('\n');
}

function changeBlock(item, notes, excerpts) {
  const detail = details(item, notes, excerpts);
  return [
    `- ${item.id} ${line(item.verdict)}, confidence ${item.confidence}${detail.suffix}`,
    ...detail.extra,
    `  restore ctx_memory ${JSON.stringify(item.calls.restore)}`,
  ].join('\n');
}

function render(proposals, changes, undecided, counts, notes, excerpts, omitted) {
  const sections = [];
  if (proposals.length) {
    sections.push(`Proposals:\n${proposals.map(item => proposalBlock(item, notes, excerpts)).join('\n')}`);
  }
  if (changes.length) {
    sections.push(`Applied changes:\n${changes.map(item => changeBlock(item, notes, excerpts)).join('\n')}`);
  }
  if (undecided.length) sections.push(`Undecided memory ids: ${undecided.map(item => item.id).join(', ')}`);
  if (omitted) {
    sections.push(`${omitted} item${omitted === 1 ? '' : 's'} did not fit; ctx_memory get shows them.`);
  }
  // Keep the original counts last, including items omitted only to fit Core's
  // digest body limit. No call is ever clipped to make a block smaller.
  sections.push(`${counts.proposals} proposals, ${counts.changes} changes, ${counts.undecided} undecided.`);
  return sections.join('\n\n');
}

const triggerValue = typeof trigger === 'string' ? JSON.parse(trigger) : trigger;
const event = triggerValue && triggerValue.event;
if (!event || event.module !== 'magic-context' || event.name !== 'memory_keeper_list' || event.version !== 1) return;
const list = event.body;
const projectId = list?.project_id;
if (typeof projectId !== 'string' || !projectId) return;

const proposals = Array.isArray(list.proposals) ? list.proposals : [];
const changes = Array.isArray(list.changes) ? list.changes : [];
const undecided = Array.isArray(list.could_not_decide) ? list.could_not_decide : [];
const counts = { proposals: proposals.length, changes: changes.length, undecided: undecided.length };
const listDate = line(list.list_date);

let body;
// Rewrite excerpts are useful only while there is room. Keeper notes are the
// next optional detail; both disappear before any decision or call does.
for (const [notes, excerpts] of [[true, true], [true, false], [false, true], [false, false]]) {
  const candidate = render(proposals, changes, undecided, counts, notes, excerpts, 0);
  if (utf8Bytes(candidate) <= BODY_MAX) {
    body = candidate;
    break;
  }
}
let omitted = 0;
if (body === undefined) {
  const shownProposals = proposals.slice();
  const shownChanges = changes.slice();
  const shownUndecided = undecided.slice();
  do {
    // Preserve applied changes while proposal commands take the most space.
    if (shownProposals.length) shownProposals.pop();
    else if (shownChanges.length) shownChanges.pop();
    else shownUndecided.pop();
    omitted += 1;
    body = render(shownProposals, shownChanges, shownUndecided, counts, false, false, omitted);
  } while (utf8Bytes(body) > BODY_MAX && (shownProposals.length || shownChanges.length || shownUndecided.length));
}

const item = {
  title: title(`Memory keeper ${line(projectId)} ${listDate}: ${counts.proposals} proposals, ${counts.changes} changes, ${counts.undecided} undecided`),
  body,
  data: { project_id: projectId, list_date: listDate },
};
try {
  await sink.digest(self.agent_id, item, 'wake', { replace_key: event.event_key });
} catch (error) {
  // Capture-only dry runs record the wake without delivering it.
  if (error.data?.code !== 'captured') throw error;
}
