(function (root) {
  "use strict";

  function hexToBytes(hex) {
    if (typeof hex !== "string" || hex.length % 2 !== 0) {
      throw new Error("invalid hex string");
    }
    const out = new Uint8Array(hex.length / 2);
    for (let i = 0; i < out.length; i++) {
      const byte = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
      if (Number.isNaN(byte)) {
        throw new Error("invalid hex character");
      }
      out[i] = byte;
    }
    return out;
  }

  function bytesToHex(bytes) {
    let out = "";
    for (let i = 0; i < bytes.length; i++) {
      out += bytes[i].toString(16).padStart(2, "0");
    }
    return out;
  }

  function normalizeSubtleHash(algorithm) {
    if (algorithm === "PBKDF2/SHA-384") return "SHA-384";
    if (algorithm === "PBKDF2/SHA-512") return "SHA-512";
    return "SHA-256";
  }

  async function solveAltchaChallenge(challenge, subtleCrypto, maxCounter) {
    const subtle = subtleCrypto || (root.crypto && root.crypto.subtle);
    if (!subtle) {
      throw new Error("WebCrypto unavailable for ALTCHA proof-of-work");
    }
    const params = challenge && challenge.parameters;
    if (!params) {
      throw new Error("missing challenge parameters");
    }
    const salt = hexToBytes(params.salt);
    const nonce = hexToBytes(params.nonce);
    const keyLengthBits = (params.keyLength || 32) * 8;
    const prefix = String(params.keyPrefix || "00").toLowerCase();
    const hashName = normalizeSubtleHash(params.algorithm || "PBKDF2/SHA-256");
    const limit = maxCounter || 500000;
    const started = Date.now();
    const password = new Uint8Array(nonce.length + 4);
    password.set(nonce, 0);
    const view = new DataView(password.buffer);

    for (let counter = 0; counter < limit; counter++) {
      view.setUint32(nonce.length, counter, false);
      const key = await subtle.importKey("raw", password, "PBKDF2", false, ["deriveBits"]);
      const derived = await subtle.deriveBits(
        { name: "PBKDF2", salt: salt, iterations: params.cost, hash: hashName },
        key,
        keyLengthBits
      );
      const hex = bytesToHex(new Uint8Array(derived));
      if (hex.startsWith(prefix)) {
        return {
          counter: counter,
          derivedKey: hex,
          time: Date.now() - started,
        };
      }
    }
    throw new Error("ALTCHA solver exceeded iteration limit");
  }

  function computeBackoffMs(attempt) {
    const exp = Math.min(Math.max(attempt, 0), 4);
    return Math.min(1000 * Math.pow(2, exp), 15000);
  }

  function formatBytes(bytes) {
    const n = Number(bytes || 0);
    if (n < 1024) return n + " B";
    if (n < 1024 * 1024) return (n / 1024).toFixed(1) + " KB";
    if (n < 1024 * 1024 * 1024) return (n / (1024 * 1024)).toFixed(2) + " MB";
    return (n / (1024 * 1024 * 1024)).toFixed(2) + " GB";
  }

  function formatDuration(sec) {
    const s = Math.max(0, Math.floor(Number(sec || 0)));
    const d = Math.floor(s / 86400);
    const h = Math.floor((s % 86400) / 3600);
    const m = Math.floor((s % 3600) / 60);
    if (d > 0) return d + "d " + h + "h";
    if (h > 0) return h + "h " + m + "m";
    return m + "m " + (s % 60) + "s";
  }

  function buildPolylinePoints(values, width, height, pad) {
    if (!values || values.length === 0) return "";
    const innerW = width - pad * 2;
    const innerH = height - pad * 2;
    let maxVal = 0;
    for (let i = 0; i < values.length; i++) {
      if (values[i] > maxVal) maxVal = values[i];
    }
    if (maxVal <= 0) maxVal = 1;
    const pts = [];
    for (let i = 0; i < values.length; i++) {
      const x = values.length === 1 ? pad + innerW / 2 : pad + (i / (values.length - 1)) * innerW;
      const y = pad + innerH - (Math.max(0, values[i]) / maxVal) * innerH;
      pts.push(x.toFixed(1) + "," + y.toFixed(1));
    }
    return pts.join(" ");
  }

  function createDashboardController(deps) {
    const state = {
      authenticated: false,
      activeRange: "15m",
      liveTicks: [],
      reconnectAttempt: 0,
      reconnectTimer: null,
      eventSource: null,
      connectionState: "DISCONNECTED",
    };

    function updateBadge(statusText, level) {
      state.connectionState = statusText;
      if (deps.onConnectionChange) {
        deps.onConnectionChange(statusText, level);
      }
    }

    function pushTick(tick) {
      if (!tick) return;
      state.liveTicks.push(tick);
      if (state.liveTicks.length > 900) {
        state.liveTicks.splice(0, state.liveTicks.length - 900);
      }
      if (deps.onTick) {
        deps.onTick(tick, state);
      }
    }

    function closeStream() {
      if (state.reconnectTimer) {
        deps.clearTimeout(state.reconnectTimer);
        state.reconnectTimer = null;
      }
      if (state.eventSource) {
        state.eventSource.close();
        state.eventSource = null;
      }
    }

    function scheduleReconnect() {
      if (!state.authenticated || state.reconnectTimer) return;
      const delay = computeBackoffMs(state.reconnectAttempt);
      state.reconnectAttempt++;
      updateBadge("RECONNECTING (" + Math.round(delay / 1000) + "s)", "warn");
      state.reconnectTimer = deps.setTimeout(function () {
        state.reconnectTimer = null;
        connectStream();
      }, delay);
    }

    async function verifySessionAlive() {
      try {
        const res = await deps.fetch("/admin/api/session", { credentials: "same-origin" });
        if (res.status === 401) {
          state.authenticated = false;
          closeStream();
          updateBadge("SESSION EXPIRED", "err");
          if (deps.onAuthLost) {
            deps.onAuthLost("Session expired or revoked. Please sign in again.");
          }
          return false;
        }
        return res.ok;
      } catch (_err) {
        return true;
      }
    }

    function connectStream() {
      if (!state.authenticated) return;
      closeStream();
      updateBadge("CONNECTING", "warn");
      const es = deps.createEventSource("/admin/api/stream");
      state.eventSource = es;

      es.addEventListener("bootstrap", function (evt) {
        state.reconnectAttempt = 0;
        updateBadge("LIVE SSE", "ok");
        try {
          const parsed = JSON.parse(evt.data);
          if (Array.isArray(parsed.ticks)) {
            state.liveTicks = parsed.ticks.slice(-900);
            if (state.liveTicks.length > 0 && deps.onTick) {
              deps.onTick(state.liveTicks[state.liveTicks.length - 1], state);
            }
          }
        } catch (_err) {}
      });

      es.addEventListener("tick", function (evt) {
        state.reconnectAttempt = 0;
        updateBadge("LIVE SSE", "ok");
        try {
          pushTick(JSON.parse(evt.data));
        } catch (_err) {}
      });

      es.addEventListener("revoked", function () {
        state.authenticated = false;
        closeStream();
        updateBadge("REVOKED", "err");
        if (deps.onAuthLost) {
          deps.onAuthLost("Session was revoked or expired.");
        }
      });

      es.onerror = async function () {
        if (!state.authenticated) return;
        const alive = await verifySessionAlive();
        if (!alive) return;
        if (es.readyState === 2) {
          scheduleReconnect();
        } else {
          updateBadge("RECONNECTING", "warn");
        }
      };
    }

    return {
      state: state,
      connectStream: connectStream,
      closeStream: closeStream,
      pushTick: pushTick,
      verifySessionAlive: verifySessionAlive,
      scheduleReconnect: scheduleReconnect,
    };
  }

  function initBrowserUI() {
    if (typeof document === "undefined") return;
    const $ = function (id) { return document.getElementById(id); };
    const loginView = $("login-view");
    const dashView = $("dashboard-view");
    const loginForm = $("login-form");
    const loginError = $("login-error");
    const loginBtn = $("login-submit");
    const captchaStatus = $("captcha-status");
    const dashAlert = $("dash-alert");
    const sseBadge = $("sse-badge");

    function setError(el, msg) {
      if (!msg) {
        el.textContent = "";
        el.classList.add("hidden");
      } else {
        el.textContent = msg;
        el.classList.remove("hidden");
      }
    }

    function renderKV(el, pairs) {
      el.textContent = "";
      for (let i = 0; i < pairs.length; i++) {
        const wrap = document.createElement("div");
        wrap.className = "kv-item";
        const dt = document.createElement("dt");
        dt.textContent = pairs[i][0];
        const dd = document.createElement("dd");
        dd.textContent = String(pairs[i][1]);
        wrap.appendChild(dt);
        wrap.appendChild(dd);
        el.appendChild(wrap);
      }
    }

    function renderRows(tbody, rows) {
      tbody.textContent = "";
      if (!rows || rows.length === 0) {
        const tr = document.createElement("tr");
        const td = document.createElement("td");
        td.colSpan = 6;
        td.className = "muted";
        td.textContent = "No records";
        tr.appendChild(td);
        tbody.appendChild(tr);
        return;
      }
      for (let i = 0; i < rows.length; i++) {
        const tr = document.createElement("tr");
        for (let j = 0; j < rows[i].length; j++) {
          const td = document.createElement("td");
          const cell = rows[i][j];
          if (cell && typeof cell === "object" && cell.nodeType) {
            td.appendChild(cell);
          } else {
            td.textContent = String(cell);
          }
          tr.appendChild(td);
        }
        tbody.appendChild(tr);
      }
    }

    function renderChart(svgId, seriesA, colorA, seriesB, colorB) {
      const svg = $(svgId);
      if (!svg) return;
      svg.textContent = "";
      const ns = "http://www.w3.org/2000/svg";
      const renderSeries = function (vals, color) {
        if (!vals || vals.length === 0) return;
        const poly = document.createElementNS(ns, "polyline");
        poly.setAttribute("fill", "none");
        poly.setAttribute("stroke", color);
        poly.setAttribute("stroke-width", "2");
        poly.setAttribute("points", buildPolylinePoints(vals, 420, 120, 8));
        svg.appendChild(poly);
      };
      renderSeries(seriesA, colorA);
      if (seriesB) renderSeries(seriesB, colorB);
    }

    function renderTick(tick, ctrlState) {
      if (!tick || !tick.host) return;
      const h = tick.host;
      const net = tick.network;
      const ht = tick.http;
      const sr = tick.search;
      const pg = tick.postgres;
      const rt = tick.runtime;
      const pr = tick.providers;
      const ml = tick.meilisearch;

      $("host-platform").textContent = h.platform || "--";
      $("capture-badge").textContent = tick.metrics_capture_enabled ? "Capture: ON" : "Capture: Live-Only";
      $("sse-streams").textContent = "Streams: " + (net.active_sse_streams || 0);

      $("kpi-cpu").textContent = h.cpu_pct.toFixed(1) + "%";
      $("kpi-load").textContent = "load " + h.load_1m.toFixed(2) + " / " + h.load_5m.toFixed(2);
      $("kpi-ram").textContent = h.ram_used_mb + " / " + h.ram_total_mb + " MB";
      $("kpi-rss").textContent = "RSS " + h.process_rss_mb.toFixed(1) + " MB";
      $("kpi-rps").textContent = ht.rps_1s.toFixed(1);
      $("kpi-rps-sub").textContent = "1m avg " + ht.rps_1m_avg.toFixed(1) + " | peak " + ht.rps_24h_peak.toFixed(1);
      $("kpi-p95").textContent = ht.latency_p95_ms.toFixed(1) + " ms";
      $("kpi-p99").textContent = "P99 " + ht.latency_p99_ms.toFixed(1) + " ms";
      $("kpi-net").textContent = formatBytes(net.rx_bps) + "/s / " + formatBytes(net.tx_bps) + "/s";
      $("kpi-iface").textContent = "iface " + (net.interface || "none");
      $("kpi-hot").textContent = sr.hot_hit_rate_pct.toFixed(1) + "%";
      $("kpi-zero").textContent = "zero " + sr.zero_result_rate_pct.toFixed(1) + "%";
      $("kpi-omdb").textContent = pr.omdb_remaining_usable + " / " + pr.omdb_daily_limit;
      $("kpi-breaker").textContent = pr.omdb_circuit_open ? "OPEN" : "CLOSED";

      renderKV($("panel-host"), [
        ["CPU Total / User / Sys", h.cpu_pct.toFixed(1) + "% / " + h.cpu_user_pct.toFixed(1) + "% / " + h.cpu_system_pct.toFixed(1) + "%"],
        ["IO Wait / Cores", h.cpu_iowait_pct.toFixed(1) + "% / " + h.cpu_cores],
        ["Load 1m / 5m / 15m", h.load_1m.toFixed(2) + " / " + h.load_5m.toFixed(2) + " / " + h.load_15m.toFixed(2)],
        ["RAM Avail / Page Cache", h.ram_available_mb + " MB / " + h.ram_page_cache_mb + " MB"],
        ["Swap Used / Total", h.swap_used_mb + " / " + h.swap_total_mb + " MB"],
        ["Disk Used / Free / Total", h.disk_used_gb.toFixed(1) + " / " + h.disk_free_gb.toFixed(1) + " / " + h.disk_total_gb.toFixed(1) + " GB"],
        ["Disk Safety Buffer", tick.disk_buffer_low ? "LOW (<15 GB)" : "OK (>=15 GB)"],
        ["Host / Process Uptime", formatDuration(h.host_uptime_sec) + " / " + formatDuration(rt.process_uptime_sec)],
      ]);

      renderKV($("panel-network"), [
        ["Interface", net.interface || "none"],
        ["Live RX / TX", formatBytes(net.rx_bps) + "/s / " + formatBytes(net.tx_bps) + "/s"],
        ["Today RX / TX", formatBytes(net.today_rx_bytes) + " / " + formatBytes(net.today_tx_bytes)],
        ["Today API Payload", formatBytes(net.today_http_resp_bytes)],
        ["7-Day RX / TX", formatBytes(net.week_rx_bytes) + " / " + formatBytes(net.week_tx_bytes)],
        ["Month RX / TX / API", formatBytes(net.month_rx_bytes) + " / " + formatBytes(net.month_tx_bytes) + " / " + formatBytes(net.month_http_resp_bytes)],
      ]);

      renderKV($("panel-http"), [
        ["Requests (1m)", ht.requests_1m],
        ["Response Bytes (1m)", formatBytes(ht.bytes_1m)],
        ["Statuses 2xx / 3xx / 4xx / 5xx", ht.status_2xx_1m + " / " + ht.status_3xx_1m + " / " + ht.status_4xx_1m + " / " + ht.status_5xx_1m],
        ["429 Rate Limits / Err %", ht.status_429_1m + " / " + ht.error_rate_pct.toFixed(2) + "%"],
        ["Latency P50 / P95 / P99", ht.latency_p50_ms.toFixed(1) + " / " + ht.latency_p95_ms.toFixed(1) + " / " + ht.latency_p99_ms.toFixed(1) + " ms"],
        ["Slow Requests (>=300ms)", ht.slow_count],
      ]);

      const routeRows = (ht.route_groups_1m || []).map(function (rg) {
        return [
          rg.group,
          rg.requests,
          formatBytes(rg.response_bytes),
          rg.status_2xx + " / " + rg.status_4xx + " / " + rg.status_5xx,
          rg.p50_ms.toFixed(1) + " / " + rg.p95_ms.toFixed(1) + " / " + rg.p99_ms.toFixed(1) + " ms",
        ];
      });
      renderRows($("table-routes").querySelector("tbody"), routeRows);

      renderKV($("panel-search"), [
        ["Hot / Cold / ID (1m)", sr.hot_queries_1m + " / " + sr.cold_queries_1m + " / " + sr.id_shortcut_1m],
        ["Zero-Result (1m)", sr.zero_result_1m + " (" + sr.zero_result_rate_pct.toFixed(1) + "%)"],
        ["Catalog Hot / Total Docs", sr.hot_index_docs + " / " + sr.cold_catalog_docs],
        ["Promotion Pending / Clicks Today", sr.promotion_pending + " / " + sr.clicks_today],
        ["Meilisearch Status", ml.status || "disabled"],
        ["Meili DB / Used / Frag %", formatBytes(ml.database_size_bytes) + " / " + formatBytes(ml.used_database_size_bytes) + " / " + (ml.fragmentation_pct || 0).toFixed(1) + "%"],
        ["Meili Pending Tasks", ml.pending_tasks || 0],
      ]);
      const meiliRows = Object.keys(ml.indexes || {}).sort().map(function (name) {
        const idx = ml.indexes[name];
        return [name, idx.documents, idx.is_indexing ? "yes" : "no"];
      });
      renderRows($("table-meili").querySelector("tbody"), meiliRows);

      renderKV($("panel-pg"), [
        ["PG Status", pg.status],
        ["Pool Acq / Idle / Total / Max", pg.pool_acquired + " / " + pg.pool_idle + " / " + pg.pool_total + " / " + pg.pool_max],
        ["DB Active / Idle / Waiting", pg.active_conns + " / " + pg.idle_conns + " / " + pg.waiting_conns],
        ["Longest Query / Cache Hit", pg.longest_query_sec.toFixed(2) + "s / " + pg.cache_hit_ratio_pct.toFixed(2) + "%"],
        ["DB Size / Dead Tuples", formatBytes(pg.database_size_bytes) + " / " + pg.dead_tuples],
        ["Metrics Tables Footprint", formatBytes(pg.metrics_tables_bytes)],
        ["Go Heap Alloc / Sys", rt.heap_alloc_mb.toFixed(1) + " / " + rt.heap_sys_mb.toFixed(1) + " MB"],
        ["Goroutines / GC P99 / Cycles", rt.goroutines + " / " + rt.gc_pause_p99_ms.toFixed(2) + " ms / " + rt.gc_cycles_per_min.toFixed(1) + "/m"],
      ]);

      renderKV($("panel-providers"), [
        ["OMDb Live / Backfill", pr.omdb_live_used + " / " + pr.omdb_backfill_used + " (cap " + pr.omdb_backfill_cap + ")"],
        ["OMDb Spillover / Circuit", (pr.omdb_spillover_active ? "ACTIVE" : "inactive") + " / " + (pr.omdb_circuit_open ? "OPEN" : "CLOSED")],
        ["OMDb Neg Cache / Calls / Errs", pr.omdb_negative_cache + " / " + pr.omdb_total_calls + " / " + pr.omdb_total_errors],
        ["TMDB Calls (Live / Bg)", pr.tmdb_total_calls + " (" + pr.tmdb_live_calls + " / " + pr.tmdb_background_calls + ")"],
        ["TMDB Errors / 429s", pr.tmdb_total_errors + " / " + pr.tmdb_total_429],
        ["TMDB Auth / Cooldown", (pr.tmdb_auth_blocked ? "BLOCKED" : "OK") + " / " + (pr.tmdb_cooldown_active ? "ACTIVE" : "none")],
      ]);

      const queueRows = [];
      (pr.omdb_backlog || []).forEach(function (b) {
        queueRows.push(["omdb_ingestion (p" + b.priority + ")", b.status, b.count]);
      });
      (pr.tmdb_queues || []).forEach(function (q) {
        queueRows.push([q.queue, q.status, q.count]);
      });
      renderRows($("table-queues").querySelector("tbody"), queueRows);

      if (ctrlState.activeRange === "15m") {
        const ticks = ctrlState.liveTicks.slice(-120);
        renderChart("chart-rps", ticks.map(function (t) { return t.http.rps_1s; }), "#3b82f6");
        renderChart("chart-lat", ticks.map(function (t) { return t.http.latency_p95_ms; }), "#f59e0b");
        renderChart("chart-cpu", ticks.map(function (t) { return t.host.cpu_pct; }), "#22c55e");
        renderChart(
          "chart-net",
          ticks.map(function (t) { return t.network.rx_bps; }),
          "#38bdf8",
          ticks.map(function (t) { return t.network.tx_bps; }),
          "#a855f7"
        );
      }
    }

    const controller = createDashboardController({
      fetch: window.fetch.bind(window),
      createEventSource: function (url) { return new EventSource(url, { withCredentials: true }); },
      setTimeout: window.setTimeout.bind(window),
      clearTimeout: window.clearTimeout.bind(window),
      onConnectionChange: function (text, level) {
        sseBadge.textContent = text;
        sseBadge.className = "badge badge-" + level;
      },
      onTick: renderTick,
      onAuthLost: function (msg) {
        dashView.classList.add("hidden");
        loginView.classList.remove("hidden");
        setError(loginError, msg);
      },
    });

    async function loadHistory(range) {
      controller.state.activeRange = range;
      if (range === "15m") {
        if (controller.state.liveTicks.length > 0) {
          renderTick(controller.state.liveTicks[controller.state.liveTicks.length - 1], controller.state);
        }
        return;
      }
      const res = await fetch("/admin/api/history?range=" + encodeURIComponent(range), { credentials: "same-origin" });
      if (!res.ok) return;
      const data = await res.json();
      const pts = data.points || [];
      renderChart("chart-rps", pts.map(function (p) { return p.rps; }), "#3b82f6");
      renderChart("chart-lat", pts.map(function (p) { return p.latency_avg_ms; }), "#f59e0b");
      renderChart("chart-cpu", pts.map(function (p) { return p.cpu_pct; }), "#22c55e");
      renderChart(
        "chart-net",
        pts.map(function (p) { return p.net_rx_bytes; }),
        "#38bdf8",
        pts.map(function (p) { return p.net_tx_bytes; }),
        "#a855f7"
      );
    }

    async function loadSecondaryData() {
      const [usageRes, diagRes, sessRes] = await Promise.all([
        fetch("/admin/api/usage?days=30", { credentials: "same-origin" }),
        fetch("/admin/api/diagnostics", { credentials: "same-origin" }),
        fetch("/admin/api/sessions", { credentials: "same-origin" }),
      ]);
      if (usageRes.ok) {
        const usage = await usageRes.json();
        const rows = (usage.rows || []).map(function (r) {
          return [
            r.date,
            formatBytes(r.net_rx_bytes),
            formatBytes(r.net_tx_bytes),
            formatBytes(r.http_resp_bytes),
            r.total_requests,
            r.hot_queries + " / " + r.cold_queries,
          ];
        });
        renderRows($("table-usage").querySelector("tbody"), rows);
      }
      if (diagRes.ok) {
        const diag = await diagRes.json();
        const slowRows = (diag.slow_requests || []).slice(0, 20).map(function (s) {
          return [new Date(s.timestamp).toLocaleTimeString(), s.method, s.path, s.status, s.latency_ms + " ms"];
        });
        renderRows($("table-slow").querySelector("tbody"), slowRows);
        const auditRows = (diag.audit_log || []).map(function (a) {
          return [new Date(a.created_at).toLocaleString(), a.event_type, a.username || "-", a.ip_address, a.detail || ""];
        });
        renderRows($("table-audit").querySelector("tbody"), auditRows);
      }
      if (sessRes.ok) {
        const sess = await sessRes.json();
        const sRows = (sess.sessions || []).map(function (s) {
          const btn = document.createElement("button");
          btn.type = "button";
          btn.className = "btn btn-ghost small";
          btn.textContent = s.current ? "Current" : "Revoke";
          btn.disabled = s.current;
          btn.addEventListener("click", async function () {
            await fetch("/admin/api/sessions/revoke", {
              method: "POST",
              credentials: "same-origin",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ session_id: s.session_id }),
            });
            loadSecondaryData();
          });
          return [
            s.username + (s.current ? " (you)" : ""),
            s.ip_address,
            new Date(s.last_seen_at).toLocaleString(),
            new Date(s.expires_at).toLocaleString(),
            btn,
          ];
        });
        renderRows($("table-sessions").querySelector("tbody"), sRows);
      }
    }

    async function enterDashboard(sessionInfo) {
      controller.state.authenticated = true;
      $("session-user").textContent = sessionInfo.username || "admin";
      loginView.classList.add("hidden");
      dashView.classList.remove("hidden");
      setError(dashAlert, "");
      const snapRes = await fetch("/admin/api/snapshot", { credentials: "same-origin" });
      if (snapRes.ok) {
        const snap = await snapRes.json();
        controller.pushTick(snap.tick);
      }
      await loadSecondaryData();
      controller.connectStream();
    }

    async function bootstrapSession() {
      const res = await fetch("/admin/api/session", { credentials: "same-origin" });
      if (res.ok) {
        const info = await res.json();
        await enterDashboard(info);
      } else {
        loginView.classList.remove("hidden");
        dashView.classList.add("hidden");
      }
    }

    loginForm.addEventListener("submit", async function (evt) {
      evt.preventDefault();
      setError(loginError, "");
      loginBtn.disabled = true;
      try {
        captchaStatus.textContent = "Fetching ALTCHA challenge...";
        const capRes = await fetch("/admin/api/captcha", { credentials: "same-origin" });
        if (!capRes.ok) {
          throw new Error("Could not fetch CAPTCHA challenge");
        }
        const challenge = await capRes.json();
        captchaStatus.textContent = "Solving ALTCHA proof-of-work...";
        const solution = await solveAltchaChallenge(challenge);
        captchaStatus.textContent = "Verified locally in " + solution.time + " ms; signing in...";
        const loginRes = await fetch("/admin/api/login", {
          method: "POST",
          credentials: "same-origin",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            username: $("login-username").value,
            password: $("login-password").value,
            captcha: { challenge: challenge, solution: solution },
          }),
        });
        if (!loginRes.ok) {
          const msg = await loginRes.text();
          throw new Error(msg.trim() || "Login rejected (" + loginRes.status + ")");
        }
        $("login-password").value = "";
        captchaStatus.textContent = "ALTCHA v2 proof-of-work runs locally on submit";
        await bootstrapSession();
      } catch (err) {
        captchaStatus.textContent = "ALTCHA v2 proof-of-work runs locally on submit";
        setError(loginError, err.message || "Authentication failed");
      } finally {
        loginBtn.disabled = false;
      }
    });

    $("range-tabs").addEventListener("click", function (evt) {
      const btn = evt.target.closest("button[data-range]");
      if (!btn) return;
      document.querySelectorAll("#range-tabs .tab").forEach(function (t) {
        t.classList.remove("active");
      });
      btn.classList.add("active");
      loadHistory(btn.getAttribute("data-range"));
    });

    $("btn-refresh").addEventListener("click", function () {
      loadSecondaryData();
      loadHistory(controller.state.activeRange);
    });

    $("btn-logout").addEventListener("click", async function () {
      await fetch("/admin/api/logout", { method: "POST", credentials: "same-origin" });
      controller.state.authenticated = false;
      controller.closeStream();
      dashView.classList.add("hidden");
      loginView.classList.remove("hidden");
    });

    $("btn-revoke-other").addEventListener("click", async function () {
      const res = await fetch("/admin/api/sessions/revoke-other", { method: "POST", credentials: "same-origin" });
      if (!res.ok) {
        setError(dashAlert, "Failed to revoke other sessions");
      }
      await loadSecondaryData();
    });

    $("btn-revoke-all").addEventListener("click", async function () {
      await fetch("/admin/api/sessions/revoke-all", { method: "POST", credentials: "same-origin" });
      controller.state.authenticated = false;
      controller.closeStream();
      dashView.classList.add("hidden");
      loginView.classList.remove("hidden");
    });

    bootstrapSession();
  }

  const exported = {
    hexToBytes: hexToBytes,
    bytesToHex: bytesToHex,
    solveAltchaChallenge: solveAltchaChallenge,
    computeBackoffMs: computeBackoffMs,
    formatBytes: formatBytes,
    formatDuration: formatDuration,
    buildPolylinePoints: buildPolylinePoints,
    createDashboardController: createDashboardController,
  };

  if (typeof module !== "undefined" && module.exports) {
    module.exports = exported;
  } else {
    initBrowserUI();
  }
})(typeof globalThis !== "undefined" ? globalThis : this);
