const STATE_KEY = 'mail';
const HALF_HOUR = 30 * 60 * 1000;
const DAY = 24 * 60 * 60 * 1000;
const MAX_NOTICES = 20;
const MAX_CALLS = 5;

function usableAddress(address) {
  return typeof address === 'string' && address.length > 0 &&
    [...address].length <= 254 && !/[\x00-\x1f\x7f-\x9f\u2028\u2029]/.test(address);
}

function titleFor(address) {
  const title = `New mail for ${address}`;
  const chars = [...title];
  return chars.length <= 200 ? title : `${chars.slice(0, 199).join('')}…`;
}

const previous = await kv.get(STATE_KEY) ?? {cursor: null, pending: 0, sent: []};
let {cursor, pending} = previous;
let address;
let more = false;
for (let call = 0; call < MAX_CALLS; call++) {
  let reply;
  try {
    reply = await ops.call('cerebellum', 'mail_address_new', cursor ? {cursor} : {});
  } catch (error) {
    // The provider no longer has the answer to a repeated call. A new call with the same
    // cursor counts the same mail again.
    if (error?.code === 'call_result_not_retained') continue;
    throw error;
  }
  if (reply.outcome === 'mail_address_off') {
    // The outcome can also come while the address is just being changed, and
    // forgetting the cursor could lose mail. Keep the cursor and everything
    // counted so far, including pages from this run, and send no notice now
    // (an unset address stops the notice below). If the address or permission
    // really changed, the next check answers `reset: true` and drops the count.
    address = undefined;
    break;
  }
  // `more` keeps the earlier page's answer: mail this run didn't count is still waiting.
  if (reply.outcome === 'mail_unavailable') break;
  if (reply.outcome !== undefined) throw new Error('Unexpected outcome checking for new mail');
  if (typeof reply.cursor !== 'string' || !reply.cursor ||
      !Number.isSafeInteger(reply.count) || reply.count < 0 || reply.count > 50 ||
      typeof reply.more !== 'boolean') {
    throw new Error('Invalid reply checking for new mail');
  }
  // Counts read with the old cursor may be for a different address.
  if (reply.reset === true) {
    pending = 0;
    address = undefined;
  }
  cursor = reply.cursor;
  pending += reply.count;
  if (usableAddress(reply.address)) address = reply.address;
  more = reply.more;
  if (!more) break;
}

const now = Date.now();
const sent = previous.sent.filter(at => now - at < DAY);
const last = sent[sent.length - 1];
if (pending > 0 && address !== undefined && sent.length < MAX_NOTICES &&
    (last === undefined || now - last >= HALF_HOUR)) {
  const mail = pending === 1 ? 'email' : 'emails';
  const pronoun = pending === 1 ? 'it' : 'them';
  const count = more ? `At least ${pending}` : `${pending}`;
  const body = `${count} new ${mail} to ${address}. Read ${pronoun} from a program with \`tools.mail_address.messages_list\`.`;
  // Keep the old cursor until the notice succeeds, so a failed run cannot lose mail.
  await sink.digest('$self', {title: titleFor(address), body}, 'wake');
  const delivered = Date.now();
  await kv.set(STATE_KEY, {cursor, pending: 0, sent: [...sent.filter(at => delivered - at < DAY), delivered]});
} else if (cursor !== previous.cursor || pending !== previous.pending) {
  await kv.set(STATE_KEY, {cursor, pending, sent});
}
