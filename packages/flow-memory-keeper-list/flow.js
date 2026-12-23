// Wake the owning agent with Magic Context's daily keeper decisions. The event
// body is already resolved by Basal's events_get preamble. Calls are commands
// for the agent to run later; this flow never applies or restores a memory.
// Prefrontal strictly validates sink.digest bodies to at most 4096 UTF-8
// bytes; see the item limits in docs/script.md.
const BODY_MAX = 4096;
const DETAIL_MAX = 120;
// With a call that reads every open proposal, the first few are enough.
const PROPOSALS_WITH_OPEN = 10;
const CALL_SHAPE = 'Act on an item with ctx_memory: accept or keep a proposal as {"action":"accept"|"keep","category":"","content":"","ids":[memory, proposal]}; undo an applied change with {"action":"restore","category":"","content":"","ids":[memory, revision]}';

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

function hasTruncation(item) {
  return typeof item.truncated === 'string' && item.truncated;
}

function note(item) {
  // The keeper's explanation is evidence.note, or note on the item itself when
  // Magic Context leaves out the evidence of a long list. Top-level reason only
  // says why an item needs review and adds no useful decision context.
  return hasTruncation(item) ? '' : clipped(item.evidence?.note ?? item.note);
}

function replacement(item) {
  return !hasTruncation(item) && item.verdict === 'rewrite' ? clipped(item.new_text) : '';
}

function standardCall(call, action, memory, revision) {
  return call && typeof call === 'object' && !Array.isArray(call) && Object.keys(call).length === 4 &&
    call.action === action && call.category === '' && call.content === '' &&
    Array.isArray(call.ids) && call.ids.length === 2 && call.ids[0] === memory && call.ids[1] === revision;
}

function compactIds(item, kind) {
  if (kind === 'proposal') {
    const accept = item.calls?.accept;
    const keep = item.calls?.decline;
    if (standardCall(accept, 'accept', item.id, item.proposal_id) &&
        standardCall(keep, 'keep', item.id, item.proposal_id)) {
      // Both validated calls carry this exact pair; read it, never rebuild it.
      return accept.ids;
    }
  } else if (standardCall(item.calls?.restore, 'restore', item.id, item.archived_revision)) {
    return item.calls.restore.ids;
  }
  return null;
}

// A call the list leaves out gets no line at all. Magic Context adds a restore
// call only when a change archived a memory; a text change such as "shorten"
// has nothing to restore, so printing a line for it would show "undefined".
function callLine(call, fallback) {
  return call == null ? [] : [`  ${line(call.action || fallback)} ctx_memory ${JSON.stringify(call)}`];
}

function fullCallLines(item, kind) {
  if (kind === 'change') return callLine(item.calls?.restore, 'restore');
  return [
    ...callLine(item.calls?.accept, 'accept'),
    ...callLine(item.calls?.decline, 'keep'),
  ];
}

function block(item, kind, key, cuts) {
  const lines = [`- ${item.id} ${line(item.verdict)} (${item.confidence})`];
  const details = [];
  if (hasTruncation(item)) {
    details.push(clipped(item.truncated));
  } else {
    if (!cuts.has(`${key}:note`)) {
      const text = note(item);
      if (text) details.push(text);
    }
    if (!cuts.has(`${key}:new`)) {
      const text = replacement(item);
      if (text) details.push(`[new: ${text}]`);
    }
  }
  if (details.length) lines[0] += `: ${details.join(' ')}`;
  const ids = compactIds(item, kind);
  if (ids) lines[0] += ` — ids ${JSON.stringify(ids)}`;
  else lines.push(...fullCallLines(item, kind));
  return lines.join('\n');
}

// Newer Magic Context versions add how many proposals of the project are open,
// the listed ones included, and the ctx_memory call that shows them page by
// page. Anything but that exact form counts as missing, so that the digest
// never shows a call the agent can't make.
function openProposals(open, listed) {
  const read = open?.read;
  const valid = Number.isInteger(open?.count) && open.count >= Math.max(1, listed) &&
    read && typeof read === 'object' && !Array.isArray(read) && Object.keys(read).length === 4 &&
    read.action === 'list' && read.category === 'keeper-proposals' && read.content === '' &&
    Array.isArray(read.ids) && read.ids.length === 0;
  return valid ? { count: open.count, read } : null;
}

function openLine(open) {
  const many = open.count === 1 ? '1 proposal is open' : `${open.count} proposals are open in all`;
  return `${many}. Read ${open.count === 1 ? 'it with its text' : 'them with their texts'}: ctx_memory ${JSON.stringify(open.read)}. Answer a page, then call it again until none is left.`;
}

function render(proposals, changes, undecided, counts, cuts, omitted) {
  const sections = counts.open ? [openLine(counts.open), CALL_SHAPE] : [CALL_SHAPE];
  if (proposals.length) {
    sections.push(`Proposals:\n${proposals.map((item, index) => block(item, 'proposal', `p${index}`, cuts)).join('\n')}`);
  }
  if (changes.length) {
    sections.push(`Applied changes:\n${changes.map((item, index) => block(item, 'change', `c${index}`, cuts)).join('\n')}`);
  }
  if (undecided.length) sections.push(`Undecided memory ids: ${undecided.map(item => item.id).join(', ')}`);
  if (cuts.size) {
    sections.push(`${cuts.size} detail${cuts.size === 1 ? '' : 's'} cut to fit; ctx_memory get <id> shows them.`);
  }
  if (omitted) {
    sections.push(`${omitted} item${omitted === 1 ? '' : 's'} did not fit; ctx_memory get <id> shows them.`);
  }
  // Keep the original counts last, including items omitted only to fit Core's
  // digest body limit. No call is ever clipped to make a block smaller.
  const shown = counts.open
    ? `${proposals.length} of ${counts.open.count} open proposals shown`
    : `${counts.proposals} proposals`;
  sections.push(`${shown}, ${counts.changes} changes, ${counts.undecided} undecided.`);
  return sections.join('\n\n');
}

const triggerValue = typeof trigger === 'string' ? JSON.parse(trigger) : trigger;
const event = triggerValue && triggerValue.event;
if (!event || event.module !== 'magic-context' || event.name !== 'memory_keeper_list' || event.version !== 1) return;
const list = event.body;
const projectId = list?.project_id;
if (typeof projectId !== 'string' || !projectId) return;

const listed = Array.isArray(list.proposals) ? list.proposals : [];
const open = openProposals(list.open, listed.length);
const proposals = open ? listed.slice(0, PROPOSALS_WITH_OPEN) : listed;
const changes = Array.isArray(list.changes) ? list.changes : [];
const undecided = Array.isArray(list.could_not_decide) ? list.could_not_decide : [];
const counts = { open, proposals: listed.length, changes: changes.length, undecided: undecided.length };
const listDate = line(list.list_date);

const cuts = new Set();
let body = render(proposals, changes, undecided, counts, cuts, 0);
const entries = [
  ...proposals.map((item, index) => ({ item, key: `p${index}` })),
  ...changes.map((item, index) => ({ item, key: `c${index}` })),
];
const excerpts = entries.filter(({ item }) => replacement(item)).map(({ key }) => `${key}:new`).reverse();
const notes = entries.filter(({ item }) => note(item)).map(({ key }) => `${key}:note`).reverse();
// Cut one optional detail at a time from the end: every rewrite excerpt before
// any keeper note. Item ids, verdicts and validated call arguments stay put.
for (const key of [...excerpts, ...notes]) {
  if (utf8Bytes(body) <= BODY_MAX) break;
  cuts.add(key);
  body = render(proposals, changes, undecided, counts, cuts, 0);
}
let omitted = 0;
if (utf8Bytes(body) > BODY_MAX) {
  const shownProposals = proposals.slice();
  const shownChanges = changes.slice();
  const shownUndecided = undecided.slice();
  do {
    // This is only an emergency for malformed calls or too many bare items;
    // normal lists lose optional details above, never decisions or calls.
    if (shownProposals.length) shownProposals.pop();
    else if (shownChanges.length) shownChanges.pop();
    else shownUndecided.pop();
    omitted += 1;
    body = render(shownProposals, shownChanges, shownUndecided, counts, cuts, omitted);
  } while (utf8Bytes(body) > BODY_MAX && (shownProposals.length || shownChanges.length || shownUndecided.length));
}

const item = {
  title: title(`Memory keeper ${line(projectId)} ${listDate}: ${open ? `${open.count} open` : counts.proposals} proposals, ${counts.changes} changes, ${counts.undecided} undecided`),
  body,
  data: { project_id: projectId, list_date: listDate },
};
try {
  await sink.digest(self.agent_id, item, 'wake', { replace_key: event.event_key });
} catch (error) {
  // Capture-only dry runs record the wake without delivering it.
  if (error.data?.code !== 'captured') throw error;
}
