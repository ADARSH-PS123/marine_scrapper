// Live status: polls /api/status every 3 s and fills the card in _live.html.
(function () {
  const live = document.getElementById("live");
  if (!live) return;
  const onlyJob = live.dataset.job ? Number(live.dataset.job) : null;
  const $ = (id) => document.getElementById(id);
  const fmt = (n) => (n ?? 0).toLocaleString();
  let wasRunning = null;

  function duration(s) {
    if (s == null) return "–";
    const d = Math.floor(s / 86400), h = Math.floor((s % 86400) / 3600), m = Math.floor((s % 3600) / 60);
    return d ? `${d}d ${h}h` : h ? `${h}h ${m}m` : `${m}m`;
  }

  async function tick() {
    let data;
    try {
      const r = await fetch("/api/status" + (onlyJob ? `?job=${onlyJob}` : ""), { credentials: "same-origin" });
      if (r.status === 401) { location.href = "/login"; return; }
      data = await r.json();
    } catch (e) {
      $("live-foot").textContent = "Cannot reach the server, retrying…";
      return;
    }
    const c = data.current;
    const show = c && (!onlyJob || c.job_id === onlyJob);
    $("live-idle").hidden = !!show;
    $("live-body").hidden = !show;
    $("live-state").textContent = show ? c.state : "idle";
    $("live-state").className = "badge " + (show ? c.state : "idle");
    if (show) {
      $("live-link").textContent = `#${c.job_id} ${c.name}`;
      $("live-link").href = `/jobs/${c.job_id}`;
      $("live-detail").textContent = c.cooldown_until ? `${c.detail}, until ${c.cooldown_until}` : c.detail;
      $("live-bar").style.width = c.percent + "%";
      $("live-progress").textContent =
        `${fmt(c.done)} of ${fmt(c.total)} done (${c.percent}%) · ${fmt(c.pending)} pending` +
        (c.retry_queue ? ` · ${c.retry_queue} blocked items waiting to retry` : "");
      $("s-ok").textContent = fmt(c.ok);
      $("s-missing").textContent = fmt(c.missing);
      $("s-failed").textContent = fmt(c.failed);
      $("s-skipped").textContent = fmt(c.skipped);
      $("s-blocked").textContent = fmt(c.blocked_events);
      $("s-rate").textContent = c.rate_per_min;
      $("s-eta").textContent = duration(c.eta_s);
      $("s-cfg").textContent = `${c.workers} · ${c.delay}s`;
      $("live-stop").action = `/jobs/${c.job_id}/stop`;
      $("live-stop").hidden = c.state === "stopping";
    } else if (onlyJob) {
      $("live-idle").textContent = "This job is not running." + (data.current ? ` Job #${data.current.job_id} is running.` : "");
    }
    $("live-foot").textContent =
      `${data.queued} job(s) queued · ${data.proxies_active} proxies enabled · updated ${new Date().toLocaleTimeString()}`;
    const log = $("live-log");
    const atBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 30;
    log.textContent = data.logs.join("\n") || "Nothing yet.";
    if (atBottom) log.scrollTop = log.scrollHeight;
    // a job page whose job just finished: reload to show final counts
    if (onlyJob && wasRunning && !show) location.reload();
    wasRunning = show;
  }

  tick();
  setInterval(tick, 3000);
})();
