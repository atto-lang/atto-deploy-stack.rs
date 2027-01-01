/**
 * A pretend Atto runtime process: it answers the control plane's v2 calls from
 * memory, and keeps every command it was sent so tests can inspect them.
 */
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';

const memory = retained => ({
  retained_bytes: retained, allocated_total_bytes: retained + 100, freed_total_bytes: 100, mailbox_bytes: 0,
  stack_bytes: 0, native_bytes: 0, shared_retained_bytes: 0, unattributed_bytes: 0
});

export async function startRuntime(token, { actors = 3, version = '1.4.0' } = {}) {
  const runtime = {
    id: randomUUID(),
    generation: randomUUID(),
    version,
    groups: [{
      name: 'billing-workers', desired_replicas: 2, ready_replicas: 2, starting_replicas: 0,
      failed_replicas: 0, generation: 7, state_model: 'stateless'
    }],
    actors: Array.from({ length: actors }, (_, index) => ({ id: randomUUID(), generation: 1, retained: 1024 * (index + 1) })),
    commands: [],
    receipts: new Map(),
    /** Set to answer the next command with an error: { status, code, message }. */
    refuse: null
  };

  const snapshot = () => ({
    api_version: 2, process_id: runtime.id, process_generation: runtime.generation, runtime_version: runtime.version,
    sampled_at_unix_ms: Date.now(), uptime_ms: 1000, actor_count: runtime.actors.length,
    running_actor_count: runtime.actors.length, suspended_actor_count: 0,
    memory: {
      rss_bytes: 3 * 1024 * 1024, heap_used_bytes: 1, heap_reserved_bytes: 1, allocated_total_bytes: 1,
      freed_total_bytes: 0, native_bytes: 0, stack_bytes: 0, mailbox_bytes: 0, unattributed_bytes: 0
    },
    cpu: { user_time_ns: 1, system_time_ns: 1, utilization_percent: 12.5 },
    groups: runtime.groups, accounting_consistent: true
  });

  const actorPage = query => {
    const start = Number(query.get('cursor') ?? 0);
    const end = start + Number(query.get('limit'));
    return {
      api_version: 2, process_id: runtime.id, process_generation: runtime.generation, sampled_at_unix_ms: Date.now(),
      actors: runtime.actors.slice(start, end).map(({ id, generation, retained }) => ({
        actor: { id, generation }, group: 'billing-workers', actor_type: 'BillingWorker', lifecycle: 'running',
        memory: memory(retained),
        mailbox: { queued_messages: 0, queued_bytes: 0, messages_received_total: 5, messages_processed_total: 5, oldest_message_age_ms: null },
        cpu_time_ns: 2_500_000, last_state_change_unix_ms: Date.now()
      })),
      next_cursor: end < runtime.actors.length ? String(end) : null,
      total_estimate: runtime.actors.length
    };
  };

  /** Apply a command once per idempotency key, as the protocol requires. */
  const apply = (path, body) => {
    const earlier = runtime.receipts.get(body.idempotency_key);
    if (earlier) return earlier;
    const [, group] = /^groups\/([^/]+)\/scale$/.exec(path) ?? [];
    const [, actor] = /^actors\/([^/]+)\/restart$/.exec(path) ?? [];
    if (group) {
      const found = runtime.groups.find(entry => entry.name === group);
      Object.assign(found, { desired_replicas: body.desired_replicas, generation: found.generation + 1 });
    } else if (actor) {
      runtime.actors.find(entry => entry.id === actor).generation += 1;
    } else {
      runtime.groups.push({
        name: body.group, desired_replicas: body.replicas, ready_replicas: 0, starting_replicas: body.replicas,
        failed_replicas: 0, generation: 1, state_model: body.state_model
      });
    }
    const receipt = { api_version: 2, operation_id: randomUUID(), accepted_at_unix_ms: Date.now(), message: 'accepted' };
    runtime.receipts.set(body.idempotency_key, receipt);
    return receipt;
  };

  const server = createServer(async (request, response) => {
    const reply = (status, body) => {
      response.writeHead(status, { 'content-type': 'application/json' });
      response.end(JSON.stringify(body));
    };
    let text = '';
    for await (const chunk of request) text += chunk;
    if (request.headers.authorization !== 'Bearer ' + token) return reply(401, { code: 'unauthorized', message: 'wrong token', retryable: false });
    const url = new URL(request.url, 'http://runtime');
    const path = url.pathname.replace('/__atto/control/v2/', '');
    if (request.method === 'GET' && path === 'snapshot') return reply(200, snapshot());
    if (request.method === 'GET' && path === 'actors') return reply(200, actorPage(url.searchParams));
    if (request.method !== 'POST') return reply(404, { code: 'not_found', message: 'no such call', retryable: false });
    const body = JSON.parse(text);
    runtime.commands.push({ path, body });
    if (runtime.refuse) {
      const { status, ...error } = runtime.refuse;
      runtime.refuse = null;
      return reply(status, { retryable: false, ...error });
    }
    reply(200, apply(path, body));
  });
  await new Promise(resolve => server.listen(0, '127.0.0.1', resolve));
  runtime.url = 'http://127.0.0.1:' + server.address().port + '/';
  runtime.stop = () => new Promise(resolve => { server.close(resolve); server.closeAllConnections(); });
  return runtime;
}
