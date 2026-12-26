const STATE_KEY = 'check_in';
const BODY_BYTES = 4000;
const TITLE = 'Daily check-in on your reports';

function utf8Bytes(text) {
  return text.replace(/[\u0080-\u07ff]|[\ud800-\udbff][\udc00-\udfff]|[\u0800-\uffff]/g,
    char => char.length === 2 ? 'xxxx' : char.charCodeAt(0) <= 0x7ff ? 'xx' : 'xxx').length;
}

function oneLine(text) {
  return text.replace(/\s+/g, ' ').trim();
}

function overdueFor(now, eta) {
  const minutes = Math.floor((now - eta) / 60000);
  if (minutes < 1) return 'less than 1 min';
  if (minutes < 60) return `${minutes} min`;
  if (minutes < 1440) return `${Math.floor(minutes / 60)} h`;
  return `${Math.floor(minutes / 1440)} d`;
}

function ownOverdue(board, now) {
  return (board?.laneBlocks ?? [])
    .filter(lane => lane.status !== 'retired')
    .flatMap(lane => lane.items.filter(item =>
      ['pending', 'active', 'blocked'].includes(item.state) &&
      Number.isFinite(item.eta_ms) && item.eta_ms <= now));
}

function sortedSet(entries) {
  return [...new Set(entries)].sort();
}

function memberships(reports, own) {
  const byReport = [];
  for (const report of reports) {
    const overdue = sortedSet(report.overdue.map(row => row.item_id));
    const blocked = sortedSet(report.blocked.map(row => JSON.stringify([row.item_id, row.wait?.ref ?? null])));
    const asks = sortedSet(report.asks_to_person.map(row => row.ask_id));
    if (overdue.length || blocked.length || asks.length) {
      byReport.push([report.agent_id, overdue, blocked, asks]);
    }
  }
  byReport.sort(([left], [right]) => left < right ? -1 : left > right ? 1 : 0);
  return [byReport, sortedSet(own.map(item => item.id))];
}

function list(label, rows, omitted, describe) {
  return {label, rows, omitted, describe, shown: [], next: 0};
}

function overflow(list) {
  const more = list.rows.length - list.shown.length + list.omitted;
  return more ? `- ${list.label}: +${more} more` : '';
}

function render(reports, own, now) {
  const overdue = row => `${oneLine(row.text)} (${overdueFor(now, row.eta_ms)} overdue)`;
  const sections = [];
  const quiet = [];
  for (const report of reports) {
    const lists = [
      list('Changed', report.changed, report.omitted.changed, row =>
        `${oneLine(row.text)} (${row.previous_state ?? 'new'} → ${row.state})`),
      list('Overdue', report.overdue, report.omitted.overdue, overdue),
      list('Blocked', report.blocked, report.omitted.blocked, row =>
        `${oneLine(row.text)} (waiting on ${oneLine(row.wait?.label ?? 'an unspecified dependency')})`),
      list('Asks waiting on the person', report.asks_to_person, report.omitted.asks_to_person, row =>
        oneLine(row.question)),
    ].filter(section => section.rows.length || section.omitted);
    const name = oneLine(report.name);
    if (lists.length) sections.push({name, lists});
    else quiet.push(name);
  }
  const ownSection = {
    name: 'Your overdue items',
    lists: [list('Overdue', own, 0, overdue)],
  };
  let hiddenReports = 0;
  const sectionLines = ({name, lists}) => [name, ...lists.flatMap(list =>
    [...list.shown, overflow(list)].filter(Boolean))];
  const body = () => [
    ...sections.flatMap(sectionLines),
    ...(quiet.length ? [`Quiet: ${quiet.join(', ')}`] : []),
    ...(hiddenReports ? [`+${hiddenReports} more reports`] : []),
    ...(own.length ? sectionLines(ownSection) : []),
  ].join('\n') || (reports.length ? 'Nothing outstanding.' : 'No direct reports or overdue items on your board.');

  // Reserve space for headings and overflow counts before adding any item text.
  // If even the headings cannot fit, omit whole reports rather than cutting names.
  let bytes = utf8Bytes(body());
  while (bytes > BODY_BYTES) {
    if (quiet.length) quiet.pop();
    else sections.pop();
    hiddenReports++;
    bytes = utf8Bytes(body());
  }

  // Take the first line from each list before taking its next line. Each list
  // keeps a prefix and counts both server omissions and rows we leave out.
  let pending = [...sections, ...(own.length ? [ownSection] : [])].flatMap(section => section.lists);
  while (pending.length) {
    pending = pending.filter(list => {
      if (list.next === list.rows.length) return false;
      const before = overflow(list);
      const line = `- ${list.label}: ${list.describe(list.rows[list.next++])}`;
      list.shown.push(line);
      const after = overflow(list);
      const added = utf8Bytes(line) + (after ? utf8Bytes(after) + 1 : 0) - utf8Bytes(before);
      if (bytes + added > BODY_BYTES) {
        list.shown.pop();
        return false;
      }
      bytes += added;
      return true;
    });
  }
  return body();
}

async function run() {
  const agent = self.agent_id;
  const now = Date.now();
  const previous = await kv.get(STATE_KEY);
  // The due instant identifies the configured day's firing, including catch-up.
  // Unlike the wall clock, it stays the same when the firing is replayed later.
  const replaceKey = `daily-check-in:${trigger?.due ?? new Date(now).toISOString().slice(0, 10)}`;
  async function wake(body) {
    await sink.digest(agent, {title: TITLE, body}, 'wake', {replace_key: replaceKey});
  }

  let reply;
  try {
    reply = await ops.call('prefrontal', 'board.reports_check_in',
      previous ? {cursor: previous.cursor} : {});
  } catch (error) {
    const code = error.data?.code;
    if (code === 'too_many_reports') {
      const count = error.data.detail.report_count;
      const key = `too_many_reports:${count}`;
      if (await kv.get(key)) return {woke: false, refusal: code};
      await wake(`Your team is too large for the daily check-in (${count} direct reports).`);
      await kv.set(key, true);
      return {woke: true, refusal: code};
    }
    // A day without a message means that nothing has changed. A check that
    // couldn't read the reports must not look like that, so the run fails.
    throw error;
  }

  const page = await ops.call('prefrontal', 'board.read', {limit: 1});
  const board = page.boards.find(entry => entry.agent_id === agent);
  if (board?.error) {
    throw new Error(`Could not read this Fonso's own board (${board.error.code}).`);
  }
  const own = ownOverdue(board?.board, now);
  const ids = memberships(reply.reports, own);
  const woke = !previous || reply.reset || reply.reports.some(report => report.changed.length > 0) ||
    JSON.stringify(previous.ids) !== JSON.stringify(ids);
  if (woke) await wake(render(reply.reports, own, now));
  // Keep the cursor and sets together; a failed delivery must not advance either.
  await kv.set(STATE_KEY, {cursor: reply.cursor, ids});
  return {woke};
}

return await run();
