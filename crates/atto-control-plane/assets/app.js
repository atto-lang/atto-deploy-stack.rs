(() => {
  const $ = id => document.getElementById(id);
  let snapshots = [];
  let actorPages = [];
  let auditEvents = [];
  let operations = [];
  const tokenKey = "atto-control-token";
  const token = () => sessionStorage.getItem(tokenKey);
  const bytes = n => {
    if (n == null) return "—";
    const units = ["B","KiB","MiB","GiB","TiB"];
    let i = 0, value = Number(n);
    while (value >= 1024 && i < units.length - 1) { value /= 1024; i++; }
    return value.toFixed(i ? 1 : 0) + " " + units[i];
  };
  const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({ "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;" }[c]));
  async function request(path, options = {}) {
    const response = await fetch("/api/v1" + path, {
      ...options,
      headers: { "Authorization": "Bearer " + token(), "Content-Type":"application/json", ...(options.headers || {}) }
    });
    if (response.status === 401) { sessionStorage.removeItem(tokenKey); throw new Error("Unauthorized: reconnect with a valid operator token."); }
    if (!response.ok) {
      let detail = response.statusText;
      try { detail = (await response.json()).error?.message || detail; } catch {}
      throw new Error(detail);
    }
    return response.status === 204 ? null : response.json();
  }
  function render() {
    const healthy = snapshots.filter(x => x.snapshot).map(x => x.snapshot);
    $("processCount").textContent = snapshots.length;
    $("actorCount").textContent = healthy.reduce((n,p) => n + p.actor_count, 0).toLocaleString();
    $("rss").textContent = bytes(healthy.reduce((n,p) => n + p.memory.rss_bytes, 0));
    const cpuValues = healthy.map(p => p.cpu.utilization_percent).filter(v => v != null);
    $("cpu").textContent = cpuValues.length ? (cpuValues.reduce((a,b) => a+b,0)).toFixed(1) + "%" : "—";
    $("sampled").textContent = healthy.length ? "Sampled " + new Date(Math.max(...healthy.map(p => p.sampled_at_unix_ms))).toLocaleTimeString() : "";
    const processSelect = $("deployProcess");
    const previousProcess = processSelect.value;
    processSelect.innerHTML = snapshots.filter(entry => entry.snapshot).map(entry => {
      const id = entry.snapshot.process_id;
      return '<option value="' + esc(id) + '">' + esc(id) + '</option>';
    }).join("") || '<option value="">No online process</option>';
    if ([...processSelect.options].some(option => option.value === previousProcess)) processSelect.value = previousProcess;
    $("processRows").innerHTML = snapshots.map(entry => {
      const p = entry.snapshot;
      return p ? `<tr><td><code>${esc(p.process_id)}</code></td><td>${esc(p.runtime_version)}</td><td>${Number(p.actor_count).toLocaleString()}</td><td>${bytes(p.memory.rss_bytes)}</td><td>${p.cpu.utilization_percent == null ? "—" : p.cpu.utilization_percent.toFixed(1)+"%"}</td><td class="status">Online</td><td><button data-refresh="${esc(p.process_id)}">Inspect</button></td></tr>`
        : `<tr><td><code>${esc(entry.process_id)}</code></td><td colspan="5" class="error">${esc(entry.error)}</td><td>Offline</td></tr>`;
    }).join("") || '<tr><td colspan="7" class="muted">No runtime processes configured. Set ATTO_RUNTIME_ENDPOINTS on the server.</td></tr>';
    const groups = healthy.flatMap(p => p.groups.map(g => ({processId:p.process_id,g})));
    $("groupRows").innerHTML = groups.map(({processId,g}) => `<tr><td>${esc(processId)}</td><td>${esc(g.name)}</td><td>${esc(g.state_model)}</td><td>${g.ready_replicas}</td><td>${g.desired_replicas}</td><td><button data-scale="${esc(processId)}" data-group="${esc(g.name)}" data-next="${g.desired_replicas}" data-generation="${g.generation}">Scale</button></td></tr>`).join("") || '<tr><td colspan="6" class="muted">No actor groups reported.</td></tr>';
    const actors = actorPages.flatMap(entry => (entry.page?.actors || []).map(a => ({processId:entry.processId,a})));
    $("actorRows").innerHTML = actors.map(({processId,a}) => `<tr><td><code>${esc(a.actor.id)} / ${a.actor.generation}</code></td><td>${esc(a.actor_type)}</td><td>${esc(a.group)}</td><td>${esc(a.lifecycle)}</td><td>${bytes(a.memory.retained_bytes)}</td><td>${a.mailbox.queued_messages} / ${bytes(a.mailbox.queued_bytes)}</td><td>${(a.cpu_time_ns/1e6).toFixed(1)} ms</td><td><button data-restart="${esc(processId)}" data-actor="${esc(a.actor.id)}" data-generation="${a.actor.generation}">Restart</button></td></tr>`).join("") || '<tr><td colspan="8" class="muted">No actor snapshots reported.</td></tr>';
    $("moreActors").disabled = !actorPages.some(entry => entry.page?.next_cursor);
    $("operationRows").innerHTML = operations.map(op => `<tr><td><code>${esc(op.operation_id)}</code></td><td><code>${esc(op.runtime_operation_id || "—")}</code></td><td>${esc(op.kind)}</td><td>${esc(op.target)}</td><td>${esc(op.status)}${op.failure_code ? " / " + esc(op.failure_code) : ""}</td><td>${new Date(op.updated_at_unix_ms).toLocaleString()}</td></tr>`).join("") || '<tr><td colspan="6" class="muted">No operations loaded.</td></tr>';
    $("auditRows").innerHTML = auditEvents.map(event => `<tr><td>${new Date(event.occurred_at_unix_ms).toLocaleString()}</td><td>${esc(event.principal)}</td><td>${esc(event.action)}</td><td>${esc(event.target)}</td><td>${esc(event.decision)}${event.reason_code ? " / " + esc(event.reason_code) : ""}</td><td>${esc(event.safe_summary)}</td></tr>`).join("") || '<tr><td colspan="6" class="muted">No audit events loaded.</td></tr>';
  }
  async function refresh() {
    if (!token()) return;
    $("error").textContent = "";
    $("connection").textContent = "Refreshing…";
    try {
      snapshots = await request("/processes");
      const online = snapshots.filter(entry => entry.snapshot);
      actorPages = await Promise.all(online.map(async entry => {
        const processId = entry.snapshot.process_id;
        try {
          const page = await request("/processes/" + processId + "/actors?limit=50&sort=retained_bytes");
          return {processId, page};
        } catch (error) {
          return {processId, error:error.message};
        }
      }));
      try {
        const auditPage = await request("/audit/events?limit=50");
        auditEvents = auditPage.events || [];
        const operationIds = [...new Set(auditEvents.map(event => event.operation_id).filter(Boolean))].slice(0, 25);
        operations = await Promise.all(operationIds.map(async id => {
          try { return await request("/operations/" + encodeURIComponent(id)); }
          catch (error) { return {operation_id:id, kind:"unknown", target:"—", status:"unavailable", updated_at_unix_ms:Date.now(), failure_code:error.message}; }
        }));
      } catch (error) {
        auditEvents = [];
        operations = [];
        $("error").textContent = "Runtime connected; audit ledger unavailable: " + error.message;
      }
      render();
      $("connection").textContent = "Connected";
      $("connection").className = "status";
    } catch (error) {
      $("error").textContent = error.message;
      $("connection").textContent = "Disconnected";
      $("connection").className = "error";
    }
  }
  $("connect").addEventListener("click", () => { $("token").value = token() || ""; $("tokenDialog").showModal(); });
  $("tokenForm").addEventListener("submit", event => {
    event.preventDefault();
    sessionStorage.setItem(tokenKey, $("token").value);
    $("tokenDialog").close();
    refresh();
  });
  $("refresh").addEventListener("click", refresh);
  $("deployForm").addEventListener("submit", async event => {
    event.preventDefault();
    const processId = $("deployProcess").value;
    if (!processId) { $("error").textContent = "No online process is selected."; return; }
    const memoryMiB = $("deployMemory").value;
    const requestBody = {
      api_version:1,
      application:$("deployApplication").value.trim(),
      version:$("deployVersion").value.trim(),
      actor_type:$("deployActorType").value.trim(),
      group:$("deployGroup").value.trim(),
      replicas:Number($("deployReplicas").value),
      state_model:$("deployStateModel").value,
      memory_limit_bytes_per_actor:memoryMiB ? Number(memoryMiB) * 1024 * 1024 : null,
      idempotency_key:crypto.randomUUID()
    };
    try {
      const accepted = await request("/processes/" + processId + "/deployments", {
        method:"POST", body:JSON.stringify(requestBody)
      });
      $("error").textContent = "Deployment accepted: " + accepted.operation_id + ". Refreshing status…";
      await refresh();
    } catch (error) { $("error").textContent = error.message; }
  });
  $("moreActors").addEventListener("click", async () => {
    const pending = actorPages.filter(entry => entry.page?.next_cursor);
    try {
      const nextPages = await Promise.all(pending.map(async entry => {
        const cursor = encodeURIComponent(entry.page.next_cursor);
        const page = await request("/processes/" + entry.processId + "/actors?limit=50&sort=retained_bytes&cursor=" + cursor);
        return {processId:entry.processId,page};
      }));
      actorPages = actorPages.map(entry => {
        const next = nextPages.find(page => page.processId === entry.processId);
        return next ? {processId:entry.processId,page:{...next.page,actors:[...entry.page.actors,...next.page.actors]}} : entry;
      });
      render();
    } catch (error) { $("error").textContent = error.message; }
  });
  $("groupRows").addEventListener("click", async event => {
    const button = event.target.closest("[data-scale]");
    if (!button) return;
    const current = Number(button.dataset.next);
    const desired = Number(prompt("Desired replicas for " + button.dataset.group, String(current)));
    if (!Number.isInteger(desired) || desired < 1 || desired > 100000) return;
    try {
      await request("/processes/" + button.dataset.scale + "/groups/" + encodeURIComponent(button.dataset.group) + "/scale", {
        method:"POST", body:JSON.stringify({api_version:1,desired_replicas:desired,expected_generation:Number(button.dataset.generation),idempotency_key:crypto.randomUUID()})
      });
      await refresh();
    } catch (error) { $("error").textContent = error.message; }
  });
  $("actorRows").addEventListener("click", async event => {
    const button = event.target.closest("[data-restart]");
    if (!button || !confirm("Request supervisor-mediated restart of this exact actor generation?")) return;
    try {
      await request("/processes/" + button.dataset.restart + "/actors/" + button.dataset.actor + "/restart", {
        method:"POST", body:JSON.stringify({api_version:1,actor:{id:button.dataset.actor,generation:Number(button.dataset.generation)},reason:"operator request from Atto Console",idempotency_key:crypto.randomUUID()})
      });
      await refresh();
    } catch (error) { $("error").textContent = error.message; }
  });
  if (token()) refresh(); else $("tokenDialog").showModal();
})();
