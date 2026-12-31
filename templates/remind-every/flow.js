const item = {
  title: 'Reminder',
  body: params.note,
  data: { observed: { due: trigger?.due ?? null } },
};

try {
  // Replacement is scoped to the instance and only affects undelivered items.
  await sink.digest(self.agent_id, item, 'wake', { replace_key: 'remind-every' });
} catch (error) {
  if (error.data?.code !== 'captured') throw error;
}
