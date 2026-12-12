(() => {
  const $ = id => document.getElementById(id);
  let snapshots = [];
  let actorPages = [];
  let operations = [];
  let auditEvents = [];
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
    const response = await fetch("/api/v2" + path, {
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
    const actorSelect = $("actorProcessFilter");
    const previousActorProcess = actorSelect.value;
    actorSelect.innerHTML = snapshots.filter(entry => entry.snapshot).map(entry => {
      const id = entry.snapshot.process_id;
      return '<option value="' + esc(id) + '">' + esc(id) + '</option>';
    }).join("") || '<option value="">No online process</option>';
    if ([...actorSelect.options].some(option => option.value === previousActorProcess)) actorSelect.value = previousActorProcess;
    $("processRows").innerHTML = snapshots.map(entry => {
      const p = entry.snapshot;
      return p ? `<tr><td><code>${esc(p.process_id)}</code></td><td>${esc(p.runtime_version)}</td><td>${Number(p.actor_count).toLocaleString()}</td><td>${bytes(p.memory.rss_bytes)}</td><td>${p.cpu.utilization_percent == null ? "—" : p.cpu.utilization_percent.toFixed(1)+"%"}</td><td class="status">Online</td><td>—</td></tr>`
        : `<tr><td><code>${esc(entry.process_id)}</code></td><td colspan="5" class="error">${esc(entry.error)}</td><td>Offline</td></tr>`;
    }).join("") || '<tr><td colspan="7" class="muted">No runtime processes configured. Set ATTO_RUNTIME_ENDPOINTS on the server.</td></tr>';
    const groups = healthy.flatMap(p => p.groups.map(g => ({
      processId:p.process_id,
      processGeneration:p.process_generation,
      g
    })));
    $("groupRows").innerHTML = groups.map(({processId,processGeneration,g}) => `<tr><td>${esc(processId)}</td><td>${esc(g.name)}</td><td>${esc(g.state_model)}</td><td>${g.ready_replicas}</td><td>${g.desired_replicas}</td><td><button data-scale="${esc(processId)}" data-process-generation="${esc(processGeneration)}" data-group="${esc(g.name)}" data-next="${g.desired_replicas}" data-generation="${g.generation}">Scale</button></td></tr>`).join("") || '<tr><td colspan="6" class="muted">No actor groups reported.</td></tr>';
    const actors = actorPages.flatMap(entry => (entry.page?.actors || []).map(a => ({
      processId:entry.processId,
      processGeneration:entry.page.process_generation,
      a
    }))).slice(0,500);
    const actorErrors = actorPages.filter(entry => entry.error);
    $("actorRows").innerHTML = actors.map(({processId,processGeneration,a}) => `<tr><td><code>${esc(a.actor.id)} / ${a.actor.generation}</code></td><td>${esc(a.actor_type)}</td><td>${esc(a.group)}</td><td>${esc(a.lifecycle)}</td><td>${bytes(a.memory.retained_bytes)}</td><td>${a.mailbox.queued_messages} / ${bytes(a.mailbox.queued_bytes)}</td><td>${(a.cpu_time_ns/1e6).toFixed(1)} ms</td><td><button data-restart="${esc(processId)}" data-process-generation="${esc(processGeneration)}" data-actor="${esc(a.actor.id)}" data-generation="${a.actor.generation}">Restart</button></td></tr>`).join("") || '<tr><td colspan="8" class="muted">No actor snapshots reported.</td></tr>';
    if (actorErrors.length) {
      $("actorRows").innerHTML += actorErrors.map(entry => `<tr><td colspan="8" class="error">${esc(entry.processId)}: ${esc(entry.error)}</td></tr>`).join("");
    }
    $("moreActors").disabled = !actorPages.some(entry => entry.page?.next_cursor);
    $("operationRows").innerHTML = operations.map(op => `<tr><td><code>${esc(op.operation_id)}</code></td><td><code>${esc(op.runtime_operation_id || "—")}</code></td><td>${esc(op.kind)}</td><td>${esc(op.target)}</td><td>${esc(op.status)}${op.failure_code ? " / " + esc(op.failure_code) : ""}</td><td>${new Date(op.updated_at_unix_ms).toLocaleString()}</td></tr>`).join("") || '<tr><td colspan="6" class="muted">No operations loaded.</td></tr>';
    $("auditRows").innerHTML = auditEvents.map(event => `<tr><td>${new Date(event.occurred_at_unix_ms).toLocaleString()}</td><td>${esc(event.principal)}</td><td>${esc(event.action)}</td><td>${esc(event.target)}</td><td>${esc(event.decision)}${event.reason_code ? " / " + esc(event.reason_code) : ""}</td><td>${esc(event.safe_summary)}</td></tr>`).join("") || '<tr><td colspan="6" class="muted">No audit events loaded.</td></tr>';
  }
  async function loadActorPage(cursor = null, append = false) {
    const processId = $("actorProcessFilter").value;
    if (!processId) { actorPages = []; render(); return; }
    try {
      const processSnapshot = snapshots.find(entry => entry.snapshot?.process_id === processId)?.snapshot;
      const processGeneration = processSnapshot?.process_generation;
      if (!processGeneration) throw new Error("Selected process snapshot has no valid incarnation UUID.");
      const params = new URLSearchParams({
        process_generation:processGeneration,
        limit:"50",
        sort:"retained_bytes"
      });
      if (cursor) params.set("cursor", cursor);
      const page = await request("/processes/" + processId + "/actors?" + params.toString());
      const previous = append ? actorPages.find(entry => entry.processId === processId)?.page?.actors || [] : [];
      actorPages = [{processId, page:{...page, actors:[...previous, ...page.actors]}}];
    } catch (error) {
      actorPages = [{processId, error:error.message}];
    }
    render();
  }
  async function refresh() {
    if (!token()) return;
    $("error").textContent = "";
    $("connection").textContent = "Refreshing…";
    actorPages = [];
    try {
      snapshots = await request("/processes");
      render();
      await loadActorPage();
      try {
        const page = await request("/audit/events?limit=50");
        auditEvents = page.events || [];
        const operationIds = [...new Set(auditEvents.map(event => event.operation_id).filter(Boolean))].slice(0, 25);
        operations = (await Promise.all(operationIds.map(async operationId => {
          try {
            return await request("/operations/" + encodeURIComponent(operationId));
          } catch {
            return null;
          }
        }))).filter(Boolean);
        render();
      } catch (error) {
        auditEvents = [];
        operations = [];
        $("error").textContent = "Runtime connected; durable audit ledger unavailable: " + error.message;
        render();
      }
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
    $("upgradePlanResult").hidden = true;
    $("upgradePlanStatus").textContent = "";
    $("tokenDialog").close();
    refresh();
  });
  $("refresh").addEventListener("click", refresh);
  $("upgradePlanForm").addEventListener("submit", async event => {
    event.preventDefault();
    const input = $("upgradePlanFile");
    const file = input.files[0];
    const status = $("upgradePlanStatus");
    const result = $("upgradePlanResult");
    result.hidden = true;
    status.className = "";
    if (!file || file.size > 64 * 1024) {
      status.textContent = "Select a plan request JSON file up to 64 KiB.";
      status.className = "error";
      return;
    }
    const submittedToken = token();
    if (!submittedToken) {
      status.textContent = "Connect to the control plane to preview an upgrade.";
      status.className = "error";
      return;
    }
    $("upgradePlanSubmit").disabled = true;
    input.disabled = true;
    status.textContent = "Reading live supervisor inventory…";
    try {
      // Forward the original JSON so generation numbers never round-trip through JavaScript.
      const payload = await file.text();
      if (token() !== submittedToken) throw new Error("Connection changed. Preview the plan again.");
      const plan = await request("/upgrade-plans", { method:"POST", body:payload });
      if (token() !== submittedToken) throw new Error("Connection changed. Preview the plan again.");
      if (plan.status !== "advisory_from_live_inventory" || !Array.isArray(plan.restart_scope)) {
        throw new Error("The control plane returned an invalid live plan.");
      }
      $("upgradePlanTarget").textContent = plan.target_child.id;
      $("upgradePlanCurrent").textContent = plan.current_artifact_sha256;
      $("upgradePlanCandidate").textContent = plan.target_artifact_sha256;
      $("upgradePlanStrategy").textContent = plan.restart_strategy.replaceAll("_", "-");
      $("upgradePlanScope").replaceChildren(...plan.restart_scope.map(root => {
        const item = document.createElement("li");
        item.textContent = root.child.id + (root.kind === "supervisor" ? " (supervisor subtree)" : " (actor)");
        return item;
      }));
      result.hidden = false;
      status.textContent = "Live preview ready.";
    } catch (error) {
      status.textContent = error.message;
      status.className = "error";
    } finally {
      input.disabled = false;
      $("upgradePlanSubmit").disabled = false;
    }
  });
  $("upgradePlanFile").addEventListener("change", () => {
    $("upgradePlanResult").hidden = true;
    $("upgradePlanStatus").textContent = "";
  });
  $("deployForm").addEventListener("submit", async event => {
    event.preventDefault();
    const processId = $("deployProcess").value;
    if (!processId) { $("error").textContent = "No online process is selected."; return; }
    const memoryMiB = $("deployMemory").value;
    const requestBody = {
      api_version:2,
      application:$("deployApplication").value.trim(),
      version:$("deployVersion").value.trim(),
      actor_type:$("deployActorType").value.trim(),
      group:$("deployGroup").value.trim(),
      replicas:Number($("deployReplicas").value),
      state_model:$("deployStateModel").value,
      memory_limit_bytes_per_actor:memoryMiB ? Number(memoryMiB) * 1024 * 1024 : null,
      expected_process_generation:snapshots.find(entry => entry.snapshot?.process_id === processId)?.snapshot?.process_generation,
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
    const cursor = actorPages[0]?.page?.next_cursor;
    if (cursor) await loadActorPage(cursor, true);
  });
  $("actorProcessFilter").addEventListener("change", () => loadActorPage());
  $("groupRows").addEventListener("click", async event => {
    const button = event.target.closest("[data-scale]");
    if (!button) return;
    const current = Number(button.dataset.next);
    const desired = Number(prompt("Desired replicas for " + button.dataset.group, String(current)));
    if (!Number.isInteger(desired) || desired < 1 || desired > 100000) return;
    try {
      await request("/processes/" + button.dataset.scale + "/groups/" + encodeURIComponent(button.dataset.group) + "/scale", {
        method:"POST", body:JSON.stringify({api_version:2,desired_replicas:desired,expected_generation:Number(button.dataset.generation),expected_process_generation:button.dataset.processGeneration,idempotency_key:crypto.randomUUID()})
      });
      await refresh();
    } catch (error) { $("error").textContent = error.message; }
  });
  $("actorRows").addEventListener("click", async event => {
    const button = event.target.closest("[data-restart]");
    if (!button || !confirm("Request supervisor-mediated restart of this exact actor generation?")) return;
    try {
      await request("/processes/" + button.dataset.restart + "/actors/" + button.dataset.actor + "/restart", {
        method:"POST", body:JSON.stringify({api_version:2,actor:{id:button.dataset.actor,generation:Number(button.dataset.generation)},reason:"operator request from Atto Console",expected_process_generation:button.dataset.processGeneration,idempotency_key:crypto.randomUUID()})
      });
      await refresh();
    } catch (error) { $("error").textContent = error.message; }
  });
  if (token()) refresh(); else $("tokenDialog").showModal();
})();
