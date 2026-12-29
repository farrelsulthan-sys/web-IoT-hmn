/* ==========================================================================
   SiagaBanjir — Live EMQX Monitoring Dashboard (Read-Only)
   --------------------------------------------------------------------------
   Mode simulasi/dummy telah dinonaktifkan. Dashboard otomatis terhubung dan
   subscribe ke topik EMQX (sesuai EMQX.md) saat halaman dibuka:
   - siagabanjir/<NODE_ID>/data    (QoS 0, retain: tidak)
   - siagabanjir/<NODE_ID>/status  (QoS 1, retain: ya)
   - siagabanjir/<NODE_ID>/online  (QoS 1, retain: ya — Last Will)
   - siagabanjir/<NODE_ID>/cmd     (TIDAK digunakan — dashboard read-only)
   ========================================================================== */

(() => {
  "use strict";

  const STORAGE_KEY_CFG = "siagabanjir-emqx-cfg";
  const STORAGE_KEY_THEME = "siagabanjir-theme";

  const DEFAULT_BROKER_URL = "wss://broker.emqx.io:8084/mqtt";
  const DEFAULT_NODE_PATTERN = "+";
  const DEFAULT_KEEP_ALIVE = 30;

  const H_BAHAYA_CM = 12.0;
  const AMBANG = { WASPADA: 4.0, SIAGA: 8.0, AWAS: 12.0 };
  const TANK_MAX_CM = 16.0;
  const MAX_HISTORY = 36;
  const MAX_MESSAGES = 60;
  const VALID_STATUS = new Set(["AMAN", "WASPADA", "SIAGA", "AWAS"]);

  function generateClientId() {
    return `siagabanjir-web-${Math.random().toString(16).slice(2, 8)}`;
  }

  function loadSavedConfig() {
    try {
      const raw = JSON.parse(localStorage.getItem(STORAGE_KEY_CFG) || "{}");
      return {
        brokerUrl:
          typeof raw.brokerUrl === "string" && raw.brokerUrl.trim()
            ? raw.brokerUrl.trim()
            : DEFAULT_BROKER_URL,
        nodeIdPattern:
          typeof raw.nodeIdPattern === "string" && raw.nodeIdPattern.trim()
            ? raw.nodeIdPattern.trim()
            : DEFAULT_NODE_PATTERN,
        keepAlive: clamp(Number(raw.keepAlive) || DEFAULT_KEEP_ALIVE, 10, 600),
      };
    } catch {
      return {
        brokerUrl: DEFAULT_BROKER_URL,
        nodeIdPattern: DEFAULT_NODE_PATTERN,
        keepAlive: DEFAULT_KEEP_ALIVE,
      };
    }
  }

  function saveConfig(brokerUrl, nodeIdPattern, keepAlive) {
    // Hanya simpan konfigurasi non-sensitif (tanpa username/password)
    try {
      localStorage.setItem(
        STORAGE_KEY_CFG,
        JSON.stringify({ brokerUrl, nodeIdPattern, keepAlive })
      );
    } catch {
      // Abaikan jika storage diblokir
    }
  }

  const savedCfg = loadSavedConfig();

  const state = {
    connState: "connecting", // connecting | live | disconnected | error
    connError: "",
    configSource: "loading", // loading | vercel-env | manual | local-fallback
    streaming: true,
    metric: "water", // water | laju | hujan
    channelFilter: "all",
    brokerUrl: savedCfg.brokerUrl,
    nodeIdPattern: savedCfg.nodeIdPattern,
    keepAlive: savedCfg.keepAlive,
    auth: { username: "", password: "" },
    clientId: generateClientId(),
    nodes: {},
    activeNodeId: "",
    messages: [],
    selectedMsgId: null,
    msgCounter: 1,
    hoverIndex: null,
    mqttClient: null,
  };

  // Helpers
  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  function clamp(val, min, max) {
    return Math.min(max, Math.max(min, val));
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  }

  function formatTime(ts, withSeconds = true) {
    return new Date(ts).toLocaleTimeString("id-ID", {
      hour: "2-digit",
      minute: "2-digit",
      ...(withSeconds ? { second: "2-digit" } : {}),
      hour12: false,
    });
  }

  function formatRelative(ts) {
    const diffSec = Math.max(0, Math.floor((Date.now() - ts) / 1000));
    if (diffSec < 5) return "Baru saja";
    if (diffSec < 60) return `${diffSec} dtk lalu`;
    const diffMin = Math.floor(diffSec / 60);
    if (diffMin < 60) return `${diffMin} mnt lalu`;
    return `${Math.floor(diffMin / 60)} jam lalu`;
  }

  function getCssVar(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  function hexToRgba(hex, alpha) {
    const clean = hex.replace("#", "");
    if (clean.length !== 6) return `rgba(2, 132, 199, ${alpha})`;
    const r = parseInt(clean.slice(0, 2), 16);
    const g = parseInt(clean.slice(2, 4), 16);
    const b = parseInt(clean.slice(4, 6), 16);
    return `rgba(${r}, ${g}, ${b}, ${alpha})`;
  }

  function showToast(msg) {
    const el = $("#toast");
    el.textContent = msg;
    el.classList.remove("hidden");
    clearTimeout(showToast._t);
    showToast._t = setTimeout(() => el.classList.add("hidden"), 2600);
  }

  function getCoreTopics(pattern = state.nodeIdPattern) {
    const clean = (pattern || "+").trim() || "+";
    return [
      { topic: `siagabanjir/${clean}/data`, qos: 0, retain: "Tidak" },
      { topic: `siagabanjir/${clean}/status`, qos: 1, retain: "Ya" },
      { topic: `siagabanjir/${clean}/online`, qos: 1, retain: "Ya" },
    ];
  }

  function parseSiagaTopic(topic) {
    const m = /^siagabanjir\/([^/]+)\/(data|status|online)$/.exec(topic);
    if (!m) return null;
    return { nodeId: m[1], channel: m[2] };
  }

  function createEmptyNode(nodeId) {
    return {
      id: nodeId,
      online: "online",
      status: "AMAN",
      status_ambang: "AMAN",
      status_ai: "-",
      h: null,
      h_pct: 0,
      jarak: null,
      laju: 0,
      hujan: 0,
      ramal: -1,
      eta: -1,
      servo: "-",
      rssi: 0,
      lastSeen: Date.now(),
      hasData: false,
      history: [],
    };
  }

  function getActiveNode() {
    if (state.activeNodeId && state.nodes[state.activeNodeId]) {
      return state.nodes[state.activeNodeId];
    }
    const keys = Object.keys(state.nodes);
    if (keys.length) {
      state.activeNodeId = keys[0];
      return state.nodes[keys[0]];
    }
    return null;
  }

  // Theme
  function initTheme() {
    const saved = localStorage.getItem(STORAGE_KEY_THEME);
    applyTheme(saved === "dark" ? "dark" : "light");
  }

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    const isDark = theme === "dark";
    $("#iconMoon").classList.toggle("hidden", isDark);
    $("#iconSun").classList.toggle("hidden", !isDark);
    localStorage.setItem(STORAGE_KEY_THEME, theme);
    renderCharts();
  }

  // Modal controls
  function openSettingsModal() {
    $("#settingsModal").classList.remove("hidden");
    renderTopicsPreview();
  }

  function closeSettingsModal() {
    $("#settingsModal").classList.add("hidden");
  }

  // Connection UI state
  function setConnUI(connState, errorMsg = "") {
    state.connState = connState;
    state.connError = errorMsg;

    const pill = $("#connPill");
    const dot = $("#connDot");
    const label = $("#connLabel");
    const errBox = $("#brokerErrorBox");
    const errBanner = $("#connErrorBanner");
    const errBannerText = $("#connErrorBannerText");
    const hostLabel = state.brokerUrl.replace(/^wss?:\/\//i, "").replace(/\/.*$/, "");

    $("#headerBrokerLabel").textContent = `${hostLabel} • siagabanjir/${state.nodeIdPattern}/...`;

    pill.className = "conn-pill";
    dot.className = "status-dot";

    if (connState === "connecting") {
      pill.classList.add("connecting");
      dot.classList.add("connecting", "pulse");
      label.textContent = "Menghubungkan...";
      errBanner.classList.add("hidden");
    } else if (connState === "live") {
      if (state.streaming) {
        pill.classList.add("live");
        dot.classList.add("live", "pulse");
        label.textContent = "Terhubung";
      } else {
        pill.classList.add("paused");
        dot.classList.add("paused");
        label.textContent = "Dijeda";
      }
      errBanner.classList.add("hidden");
    } else if (connState === "disconnected") {
      pill.classList.add("disconnected");
      dot.classList.add("disconnected");
      label.textContent = "Terputus";
      errBanner.classList.add("hidden");
    } else {
      pill.classList.add("error");
      dot.classList.add("error");
      label.textContent = "Gagal";
      errBannerText.textContent = errorMsg || "Gagal terhubung ke broker EMQX. Periksa pengaturan broker.";
      errBanner.classList.remove("hidden");
    }

    if (errorMsg) {
      errBox.textContent = errorMsg;
      errBox.classList.remove("hidden");
    } else {
      errBox.classList.add("hidden");
    }
  }

  // EMQX MQTT.js Live Client
  function disconnectMqtt(quiet = false) {
    if (state.mqttClient) {
      try {
        state.mqttClient.end(true);
      } catch {
        // Ignore close errors
      }
      state.mqttClient = null;
    }
    if (!quiet) {
      setConnUI("disconnected");
    }
  }

  function subscribeTopics() {
    if (!state.mqttClient || !state.mqttClient.connected) return;
    const topics = getCoreTopics(state.nodeIdPattern);
    topics.forEach((t) => {
      state.mqttClient.subscribe(t.topic, { qos: t.qos }, (err) => {
        if (err) {
          setConnUI("error", `Gagal subscribe ${t.topic}: ${err.message}`);
        }
      });
    });
  }

  function connectEmqx(opts = {}) {
    const url = (opts.url ?? $("#brokerUrl").value).trim();
    const nodePattern = (opts.nodePattern ?? $("#nodeIdInput").value).trim() || "+";
    const clientId = (opts.clientId ?? $("#clientId").value).trim() || generateClientId();
    const keepalive = clamp(Number(opts.keepAlive ?? $("#keepAlive").value) || DEFAULT_KEEP_ALIVE, 10, 600);
    const username = (opts.username ?? $("#brokerUser").value).trim();
    const typedPass = $("#brokerPass").value;
    const reuseMemPass =
      opts.password === undefined &&
      !typedPass &&
      url === state.brokerUrl &&
      username === state.auth.username;
    const password =
      opts.password !== undefined
        ? opts.password
        : reuseMemPass
        ? state.auth.password
        : typedPass;
    const persist = opts.persist !== false;

    if (typeof window.mqtt === "undefined") {
      setConnUI(
        "error",
        "Library MQTT.js gagal dimuat. Periksa koneksi internet untuk memuat unpkg.com/mqtt."
      );
      return;
    }
    if (!/^wss?:\/\//i.test(url)) {
      setConnUI("error", "URL broker wajib memakai ws:// atau wss:// (contoh: wss://broker.emqx.io:8084/mqtt).");
      return;
    }
    if (url.includes("ALAMAT_DEPLOYMENT")) {
      setConnUI("error", "Ganti ALAMAT_DEPLOYMENT dengan alamat deployment EMQX Cloud Serverless kamu.");
      return;
    }

    const patternChanged = nodePattern !== state.nodeIdPattern || url !== state.brokerUrl;

    disconnectMqtt(true);

    state.brokerUrl = url;
    state.nodeIdPattern = nodePattern;
    state.keepAlive = keepalive;
    state.clientId = clientId;
    state.auth = { username, password };
    $("#clientId").value = clientId;
    if (persist) {
      saveConfig(url, nodePattern, keepalive);
    }

    if (patternChanged) {
      state.nodes = {};
      state.activeNodeId = "";
      state.messages = [];
      state.selectedMsgId = null;
      renderAll(false);
    }

    renderTopicsPreview();
    setConnUI("connecting");

    const connectOpts = {
      clientId,
      keepalive,
      clean: true,
      reconnectPeriod: 4000,
      connectTimeout: 12000,
    };
    if (username) connectOpts.username = username;
    if (password) connectOpts.password = password;

    try {
      const client = window.mqtt.connect(url, connectOpts);
      state.mqttClient = client;

      client.on("connect", () => {
        setConnUI("live");
        subscribeTopics();
      });

      client.on("reconnect", () => {
        setConnUI("connecting");
      });

      client.on("message", (topic, buf, packet) => {
        const text = buf ? buf.toString() : "";
        const qos = packet && typeof packet.qos === "number" ? packet.qos : 0;
        const retain = Boolean(packet && packet.retain);
        handleIncomingMessage(topic, text, qos, retain);
      });

      client.on("error", (err) => {
        const msg = err && err.message ? err.message : "Koneksi broker gagal.";
        setConnUI("error", `Error EMQX: ${msg}`);
      });

      client.on("close", () => {
        if (state.mqttClient && state.connState !== "error") {
          setConnUI("disconnected");
        }
      });
    } catch (err) {
      setConnUI("error", `Gagal memulai koneksi: ${err.message}`);
    }
  }

  // Incoming message handler
  function handleIncomingMessage(topic, payloadText, qos, retain) {
    const ts = Date.now();
    const parsed = parseSiagaTopic(topic);
    const channel = parsed ? parsed.channel : "other";
    let payloadObj = null;

    if (channel === "data") {
      try {
        payloadObj = JSON.parse(payloadText);
      } catch {
        payloadObj = null;
      }
    }

    if (state.streaming) {
      state.messages.unshift({
        id: `msg-${state.msgCounter++}`,
        ts,
        topic,
        channel,
        qos,
        retain,
        payloadText,
        payloadObj,
        isNew: true,
      });
      if (state.messages.length > MAX_MESSAGES) {
        state.messages.pop();
      }
    }

    if (parsed) {
      const { nodeId } = parsed;
      if (!state.nodes[nodeId]) {
        state.nodes[nodeId] = createEmptyNode(nodeId);
        if (!state.activeNodeId) {
          state.activeNodeId = nodeId;
        }
      }
      const node = state.nodes[nodeId];

      if (channel === "online") {
        const val = payloadText.trim().toLowerCase();
        node.online = val === "offline" ? "offline" : "online";
        if (node.online === "online") node.lastSeen = ts;
      } else if (channel === "status") {
        const st = payloadText.trim().toUpperCase();
        if (VALID_STATUS.has(st)) node.status = st;
        node.lastSeen = ts;
      } else if (channel === "data" && payloadObj && typeof payloadObj === "object") {
        const h = Number(payloadObj.h);
        const hPct = Number(payloadObj.h_pct);
        const jarak = Number(payloadObj.jarak);
        const laju = Number(payloadObj.laju);
        const hujan = Number(payloadObj.hujan);
        const ramal = Number(payloadObj.ramal);
        const eta = Number(payloadObj.eta);
        const rssi = Number(payloadObj.rssi);

        if (Number.isFinite(h)) node.h = h;
        if (Number.isFinite(hPct)) node.h_pct = Math.round(hPct);
        else if (Number.isFinite(h)) node.h_pct = Math.round((h / H_BAHAYA_CM) * 100);
        if (Number.isFinite(jarak)) node.jarak = jarak;
        if (Number.isFinite(laju)) node.laju = laju;
        if (Number.isFinite(hujan)) node.hujan = Math.round(hujan);
        if (Number.isFinite(ramal)) node.ramal = ramal;
        if (Number.isFinite(eta)) node.eta = eta;
        if (Number.isFinite(rssi)) node.rssi = Math.round(rssi);

        if (typeof payloadObj.status === "string" && VALID_STATUS.has(payloadObj.status.toUpperCase())) {
          node.status = payloadObj.status.toUpperCase();
        }
        if (typeof payloadObj.status_ambang === "string") {
          node.status_ambang = payloadObj.status_ambang.toUpperCase();
        }
        if (typeof payloadObj.status_ai === "string") {
          node.status_ai = payloadObj.status_ai;
        }
        if (typeof payloadObj.servo === "string") {
          node.servo = payloadObj.servo;
        }

        node.hasData = true;
        node.lastSeen = ts;
        if (!retain && node.online !== "online") {
          node.online = "online";
        }

        node.history.push({
          ts,
          h: node.h ?? 0,
          ramal: node.ramal >= 0 ? node.ramal : null,
          laju: node.laju ?? 0,
          hujan: node.hujan ?? 0,
        });
        if (node.history.length > MAX_HISTORY) {
          node.history.shift();
        }
      }
    }

    if (state.streaming) {
      renderAll(true);
    }
  }

  // ========================================================================
  // Canvas Charts (HiDPI)
  // ========================================================================
  function prepareCanvas(canvas) {
    const rect = canvas.getBoundingClientRect();
    if (!rect.width || !rect.height) return null;
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    canvas.width = Math.round(rect.width * dpr);
    canvas.height = Math.round(rect.height * dpr);
    const ctx = canvas.getContext("2d");
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    return { ctx, w: rect.width, h: rect.height };
  }

  function drawSparkline(canvasId, values, color) {
    const canvas = document.getElementById(canvasId);
    if (!canvas) return;
    const prep = prepareCanvas(canvas);
    if (!prep) return;
    const { ctx, w, h } = prep;
    ctx.clearRect(0, 0, w, h);
    const valid = values.filter((v) => Number.isFinite(v));
    if (valid.length < 2) return;

    const min = Math.min(...valid);
    const max = Math.max(...valid);
    const span = max - min || 1;
    const pad = 3;

    const coords = valid.map((v, i) => ({
      x: (i / (valid.length - 1)) * w,
      y: h - pad - ((v - min) / span) * (h - pad * 2),
    }));

    ctx.beginPath();
    ctx.moveTo(coords[0].x, h);
    coords.forEach((p) => ctx.lineTo(p.x, p.y));
    ctx.lineTo(coords[coords.length - 1].x, h);
    ctx.closePath();
    ctx.fillStyle = hexToRgba(color, 0.14);
    ctx.fill();

    ctx.beginPath();
    coords.forEach((p, i) => (i === 0 ? ctx.moveTo(p.x, p.y) : ctx.lineTo(p.x, p.y)));
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.lineCap = "round";
    ctx.stroke();
  }

  function renderTrendChart() {
    const canvas = $("#trendChart");
    if (!canvas) return;
    const prep = prepareCanvas(canvas);
    if (!prep) return;
    const { ctx, w, h } = prep;
    ctx.clearRect(0, 0, w, h);

    const node = getActiveNode();
    const legendEl = $("#trendLegend");
    const gridColor = getCssVar("--chart-grid");
    const axisColor = getCssVar("--chart-axis");

    if (!node || node.history.length < 2) {
      legendEl.innerHTML = "";
      ctx.fillStyle = axisColor;
      ctx.font = '13px "Inter", sans-serif';
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText(
        state.connState === "connecting"
          ? "Menghubungkan ke broker EMQX..."
          : `Menunggu data dari siagabanjir/${state.nodeIdPattern}/data...`,
        w / 2,
        h / 2
      );
      $("#trendTooltip").classList.add("hidden");
      return;
    }

    const hist = node.history;
    let series = [];
    let showThresholds = false;

    if (state.metric === "water") {
      showThresholds = true;
      series = [
        { key: "h", label: "Tinggi air", color: getCssVar("--chart-water"), unit: "cm", values: hist.map((p) => p.h) },
        { key: "ramal", label: "Ramalan AI", color: getCssVar("--chart-ramal"), unit: "cm", values: hist.map((p) => p.ramal), dashed: true },
      ];
      $("#trendSubtitle").innerHTML = `Node <code>${escapeHtml(node.id)}</code> — tinggi air &amp; ramalan AI`;
    } else if (state.metric === "laju") {
      series = [
        { key: "laju", label: "Laju (cm/mnt)", color: getCssVar("--chart-laju"), unit: "cm/mnt", values: hist.map((p) => p.laju) },
      ];
      $("#trendSubtitle").innerHTML = `Node <code>${escapeHtml(node.id)}</code> — laju kenaikan air`;
    } else {
      series = [
        { key: "hujan", label: "Hujan (x/6 dtk)", color: getCssVar("--chart-hujan"), unit: "x", values: hist.map((p) => p.hujan) },
      ];
      $("#trendSubtitle").innerHTML = `Node <code>${escapeHtml(node.id)}</code> — sentuhan panel hujan`;
    }

    legendEl.innerHTML =
      series
        .map((s) =>
          s.dashed
            ? `<span class="legend-item"><span class="legend-dash" style="border-color:${s.color}"></span>${escapeHtml(s.label)}</span>`
            : `<span class="legend-item"><span class="legend-swatch" style="background:${s.color}"></span>${escapeHtml(s.label)}</span>`
        )
        .join("") +
      (showThresholds
        ? `<span class="legend-item"><span class="legend-dash" style="border-color:${getCssVar("--waspada")}"></span>4 cm</span>
           <span class="legend-item"><span class="legend-dash" style="border-color:${getCssVar("--siaga")}"></span>8 cm</span>
           <span class="legend-item"><span class="legend-dash" style="border-color:${getCssVar("--awas")}"></span>12 cm</span>`
        : "");

    const padL = 42;
    const padR = 14;
    const padT = 12;
    const padB = 26;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    const allVals = series.flatMap((s) => s.values).filter((v) => Number.isFinite(v));
    const yMin = showThresholds ? 0 : Math.floor(Math.min(0, ...allVals) - 0.5);
    const yMax = showThresholds
      ? Math.max(14, Math.ceil(Math.max(...allVals, 12) + 1))
      : Math.max(2, Math.ceil(Math.max(...allVals, 1) * 1.2));
    const ySpan = yMax - yMin || 1;

    const xAt = (i) => padL + (i / (hist.length - 1)) * plotW;
    const yAt = (v) => padT + plotH - ((v - yMin) / ySpan) * plotH;

    // Grid
    ctx.font = '11px "JetBrains Mono", monospace';
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    for (let i = 0; i <= 4; i++) {
      const ratio = i / 4;
      const val = yMin + (1 - ratio) * ySpan;
      const y = padT + ratio * plotH;
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(w - padR, y);
      ctx.strokeStyle = gridColor;
      ctx.lineWidth = 1;
      ctx.stroke();
      ctx.fillStyle = axisColor;
      ctx.fillText(showThresholds ? val.toFixed(0) : val.toFixed(1), padL - 7, y);
    }

    // Threshold lines
    if (showThresholds) {
      [
        { val: AMBANG.WASPADA, color: getCssVar("--waspada") },
        { val: AMBANG.SIAGA, color: getCssVar("--siaga") },
        { val: AMBANG.AWAS, color: getCssVar("--awas") },
      ].forEach((th) => {
        if (th.val > yMax) return;
        const ty = yAt(th.val);
        ctx.save();
        ctx.setLineDash([5, 5]);
        ctx.beginPath();
        ctx.moveTo(padL, ty);
        ctx.lineTo(w - padR, ty);
        ctx.strokeStyle = hexToRgba(th.color, 0.72);
        ctx.lineWidth = 1.2;
        ctx.stroke();
        ctx.restore();
      });
    }

    // X labels
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    const step = Math.max(1, Math.floor(hist.length / 5));
    for (let i = 0; i < hist.length; i += step) {
      ctx.fillStyle = axisColor;
      ctx.fillText(formatTime(hist[i].ts, true), xAt(i), padT + plotH + 8);
    }

    // Series
    series.forEach((s) => {
      const pts = s.values
        .map((v, i) => (Number.isFinite(v) ? { x: xAt(i), y: yAt(v) } : null))
        .filter(Boolean);
      if (pts.length < 2) return;

      if (!s.dashed) {
        const grad = ctx.createLinearGradient(0, padT, 0, padT + plotH);
        grad.addColorStop(0, hexToRgba(s.color, 0.22));
        grad.addColorStop(1, hexToRgba(s.color, 0.01));
        ctx.beginPath();
        ctx.moveTo(pts[0].x, padT + plotH);
        pts.forEach((p, idx) => {
          if (idx === 0) ctx.lineTo(p.x, p.y);
          else {
            const prev = pts[idx - 1];
            const cx = (prev.x + p.x) / 2;
            ctx.bezierCurveTo(cx, prev.y, cx, p.y, p.x, p.y);
          }
        });
        ctx.lineTo(pts[pts.length - 1].x, padT + plotH);
        ctx.closePath();
        ctx.fillStyle = grad;
        ctx.fill();
      }

      ctx.save();
      if (s.dashed) ctx.setLineDash([6, 4]);
      ctx.beginPath();
      pts.forEach((p, idx) => {
        if (idx === 0) ctx.moveTo(p.x, p.y);
        else {
          const prev = pts[idx - 1];
          const cx = (prev.x + p.x) / 2;
          ctx.bezierCurveTo(cx, prev.y, cx, p.y, p.x, p.y);
        }
      });
      ctx.strokeStyle = s.color;
      ctx.lineWidth = s.dashed ? 2 : 2.4;
      ctx.stroke();
      ctx.restore();

      const last = pts[pts.length - 1];
      ctx.beginPath();
      ctx.arc(last.x, last.y, 4, 0, Math.PI * 2);
      ctx.fillStyle = s.color;
      ctx.fill();
      ctx.lineWidth = 2;
      ctx.strokeStyle = getCssVar("--surface");
      ctx.stroke();
    });

    // Tooltip
    if (state.hoverIndex !== null && state.hoverIndex >= 0 && state.hoverIndex < hist.length) {
      const idx = state.hoverIndex;
      const hx = xAt(idx);
      ctx.save();
      ctx.setLineDash([4, 4]);
      ctx.beginPath();
      ctx.moveTo(hx, padT);
      ctx.lineTo(hx, padT + plotH);
      ctx.strokeStyle = getCssVar("--border-strong");
      ctx.lineWidth = 1.2;
      ctx.stroke();
      ctx.restore();

      const pt = hist[idx];
      const tooltip = $("#trendTooltip");
      tooltip.innerHTML = `
        <div class="tooltip-time">${escapeHtml(formatTime(pt.ts, true))}</div>
        ${series
          .map((s) => {
            const v = s.values[idx];
            return `<div class="tooltip-row">
              <span class="tooltip-name"><span class="legend-swatch" style="background:${s.color}"></span>${escapeHtml(s.key === "h" ? "Tinggi" : s.key === "ramal" ? "AI" : s.key === "laju" ? "Laju" : "Hujan")}</span>
              <strong class="mono">${Number.isFinite(v) ? `${v} ${s.unit}` : "-"}</strong>
            </div>`;
          })
          .join("")}
      `;
      tooltip.classList.remove("hidden");
      tooltip.style.left = `${Math.max(8, hx + 165 > w ? hx - 165 : hx + 12)}px`;
      tooltip.style.top = "10px";
    } else {
      $("#trendTooltip").classList.add("hidden");
    }
  }

  function renderCharts() {
    renderTrendChart();
    const node = getActiveNode();
    const hist = node ? node.history.slice(-16) : [];
    drawSparkline("sparkHeight", hist.map((p) => p.h), getCssVar("--chart-water"));
    drawSparkline("sparkRamal", hist.map((p) => p.ramal), getCssVar("--chart-ramal"));
  }

  // ========================================================================
  // UI Rendering
  // ========================================================================
  function alarmBadge(status) {
    const st = (status || "AMAN").toUpperCase();
    if (st === "AWAS") return '<span class="badge badge-awas"><span class="badge-dot"></span>AWAS</span>';
    if (st === "SIAGA") return '<span class="badge badge-siaga"><span class="badge-dot"></span>SIAGA</span>';
    if (st === "WASPADA") return '<span class="badge badge-waspada"><span class="badge-dot"></span>WASPADA</span>';
    return '<span class="badge badge-aman"><span class="badge-dot"></span>AMAN</span>';
  }

  function renderActiveNodeSelect() {
    const sel = $("#activeNodeSelect");
    const keys = Object.keys(state.nodes);
    if (!keys.length) {
      sel.innerHTML = '<option value="">Menunggu node...</option>';
      sel.disabled = true;
      return;
    }
    sel.disabled = false;
    const current = getActiveNode();
    sel.innerHTML = keys
      .map((id) => {
        const tag = state.nodes[id].online === "offline" ? " (offline)" : "";
        return `<option value="${escapeHtml(id)}" ${current && current.id === id ? "selected" : ""}>${escapeHtml(id)}${tag}</option>`;
      })
      .join("");
  }

  function renderKpisAndGauge() {
    const node = getActiveNode();
    const staleBanner = $("#staleBanner");
    const waterCard = $("#kpiWaterCard");
    const statusCard = $("#kpiStatusCard");
    const staleChip = $("#kpiWaterStale");

    $("#nodeCountBadge").textContent = String(Object.keys(state.nodes).length);
    $("#msgCountBadge").textContent = String(state.messages.length);

    if (!node || !node.hasData) {
      staleBanner.classList.add("hidden");
      waterCard.classList.remove("is-stale");
      statusCard.className = "card kpi-card status-kpi";
      staleChip.classList.add("hidden");
      $("#kpiHeight").textContent = "--";
      $("#kpiHeightPct").className = "delta neutral mono";
      $("#kpiHeightPct").textContent = "Menunggu data";
      $("#kpiStatusText").className = "status-big mono";
      $("#kpiStatusText").textContent = "--";
      $("#kpiStatusAmbang").textContent = "-";
      $("#kpiStatusAi").textContent = "-";
      $("#kpiRamal").textContent = "--";
      $("#kpiRamalUnit").textContent = "cm";
      $("#kpiEta").className = "delta neutral mono";
      $("#kpiEta").textContent = "ETA: -";
      $("#kpiLaju").textContent = "--";
      $("#kpiHujan").className = "delta neutral";
      $("#kpiHujan").textContent = "Hujan: -";
      $("#kpiServo").textContent = "servo: -";
      $("#gaugeNodeTitle").textContent = "-";
      $("#gaugeOnlineBadge").className = "badge badge-slate mono";
      $("#gaugeOnlineBadge").textContent = "-";
      $("#tankFill").style.height = "0%";
      $("#tankRamalLine").classList.add("hidden");
      $("#specJarak").textContent = "-- cm";
      $("#specServo").textContent = "--";
      $("#specRssi").textContent = "-- dBm";
      $("#statLastUpdate").textContent = "--:--:--";
      return;
    }

    const isOffline = node.online === "offline";
    const stLower = (node.status || "AMAN").toLowerCase();

    staleBanner.classList.toggle("hidden", !isOffline);
    if (isOffline) {
      $("#staleBannerText").innerHTML = `<strong>Node <code>${escapeHtml(node.id)}</code> Offline — Data Lama:</strong> Pembacaan terakhir ${formatRelative(node.lastSeen)}.`;
    }

    waterCard.classList.toggle("is-stale", isOffline);
    staleChip.classList.toggle("hidden", !isOffline);

    $("#kpiHeight").textContent = node.h !== null ? node.h.toFixed(1) : "--";
    const pctEl = $("#kpiHeightPct");
    pctEl.className = `delta ${stLower} mono`;
    pctEl.textContent = `${node.h_pct}% batas AWAS`;

    statusCard.className = `card kpi-card status-kpi alarm-${stLower}${isOffline ? " is-stale" : ""}`;
    const stEl = $("#kpiStatusText");
    stEl.className = `status-big mono ${stLower}`;
    stEl.textContent = node.status;
    $("#kpiStatusAmbang").textContent = node.status_ambang || "-";
    $("#kpiStatusAi").textContent = node.ramal >= 0 ? node.status_ai || "-" : "belum siap";

    if (node.ramal >= 0) {
      $("#kpiRamal").textContent = node.ramal.toFixed(1);
      $("#kpiRamalUnit").textContent = "cm";
    } else {
      $("#kpiRamal").textContent = "N/A";
      $("#kpiRamalUnit").textContent = "";
    }

    const etaEl = $("#kpiEta");
    if (node.eta >= 0) {
      etaEl.className = `delta ${stLower === "aman" ? "waspada" : stLower} mono`;
      etaEl.textContent = `ETA: ${node.eta.toFixed(1)} mnt`;
    } else {
      etaEl.className = "delta neutral mono";
      etaEl.textContent = "ETA: tidak naik";
    }

    $("#kpiLaju").textContent = node.laju.toFixed(2);
    const hujanEl = $("#kpiHujan");
    if (node.hujan > 0) {
      hujanEl.className = "delta rain";
      hujanEl.textContent = `Hujan: ${node.hujan}x/6d`;
    } else {
      hujanEl.className = "delta neutral";
      hujanEl.textContent = "Tidak hujan";
    }
    $("#kpiServo").textContent = `servo: ${node.servo}`;

    $("#gaugeNodeTitle").textContent = `${node.id}${isOffline ? " (Data Lama)" : ""}`;
    const gBadge = $("#gaugeOnlineBadge");
    gBadge.className = `badge ${isOffline ? "badge-awas" : "badge-aman"} mono`;
    gBadge.textContent = isOffline ? "offline" : "online";

    const fillEl = $("#tankFill");
    fillEl.className = `tank-fill ${stLower}`;
    fillEl.style.height = `${clamp(((node.h ?? 0) / TANK_MAX_CM) * 100, 0, 100)}%`;

    const ramalLine = $("#tankRamalLine");
    if (node.ramal >= 0) {
      ramalLine.style.bottom = `${clamp((node.ramal / TANK_MAX_CM) * 100, 0, 98)}%`;
      ramalLine.classList.remove("hidden");
    } else {
      ramalLine.classList.add("hidden");
    }

    $("#specJarak").textContent = node.jarak !== null && node.jarak >= 0 ? `${node.jarak} cm` : "-1 (gagal)";
    $("#specServo").textContent = node.servo;
    $("#specRssi").textContent = isOffline ? "-- dBm" : `${node.rssi} dBm`;
    $("#statLastUpdate").textContent = formatTime(node.lastSeen, true);
  }

  function renderNodesGrid() {
    const grid = $("#nodesGrid");
    const list = Object.values(state.nodes);
    if (!list.length) {
      grid.innerHTML = `<div class="empty-state">Menunggu pesan dari <code>siagabanjir/${escapeHtml(state.nodeIdPattern)}/#</code>...</div>`;
      return;
    }

    grid.innerHTML = list
      .map((n) => {
        const selected = n.id === state.activeNodeId ? "selected" : "";
        const offlineCls = n.online === "offline" ? "is-offline" : "";
        return `
          <article class="node-tile ${selected} ${offlineCls}" data-select-node="${escapeHtml(n.id)}">
            <div class="node-tile-head">
              <div>
                <div class="node-name mono">${escapeHtml(n.id)}</div>
                <div class="node-state">${
                  n.online === "offline"
                    ? '<span style="color:var(--awas);font-weight:600">Offline • Data Lama</span>'
                    : "Online"
                }</div>
              </div>
              ${alarmBadge(n.status)}
            </div>
            <div class="node-metrics">
              <div class="node-metric-item">
                <span>Tinggi</span>
                <strong class="mono">${n.h !== null ? `${n.h} cm` : "--"}</strong>
              </div>
              <div class="node-metric-item">
                <span>AI</span>
                <strong class="mono">${n.ramal >= 0 ? `${n.ramal} cm` : "-"}</strong>
              </div>
              <div class="node-metric-item">
                <span>Laju</span>
                <strong class="mono">${n.hasData ? `${n.laju} cm/m` : "--"}</strong>
              </div>
              <div class="node-metric-item">
                <span>Hujan</span>
                <strong class="mono">${n.hasData ? `${n.hujan}x` : "--"}</strong>
              </div>
            </div>
            <div class="node-tile-foot">
              <span class="mono">${n.online === "offline" ? "-- dBm" : `${n.rssi} dBm`}</span>
              <span>${formatRelative(n.lastSeen)}</span>
            </div>
          </article>
        `;
      })
      .join("");

    grid.querySelectorAll("[data-select-node]").forEach((el) => {
      el.addEventListener("click", () => {
        state.activeNodeId = el.getAttribute("data-select-node");
        renderActiveNodeSelect();
        renderKpisAndGauge();
        renderNodesGrid();
        renderCharts();
      });
    });
  }

  function renderLog(highlightNew = false) {
    const feed = $("#recentFeed");
    const filtered = state.messages.filter(
      (m) => state.channelFilter === "all" || m.channel === state.channelFilter
    );

    if (!filtered.length) {
      feed.innerHTML = '<div class="empty-state">Belum ada pesan masuk.</div>';
      return;
    }

    feed.innerHTML = filtered
      .map((m) => {
        const sel = m.id === state.selectedMsgId ? "selected" : "";
        const flash = highlightNew && m.isNew ? "new-flash" : "";
        return `
          <div class="feed-item ${sel} ${flash}" data-msg-id="${escapeHtml(m.id)}">
            <div class="feed-item-top">
              <div class="feed-topic-wrap">
                <span class="feed-topic mono">${escapeHtml(m.topic)}</span>
                <span class="badge ${m.qos === 1 ? "badge-teal" : "badge-slate"} mono">Q${m.qos}</span>
                ${m.retain ? '<span class="badge badge-waspada">R</span>' : ""}
              </div>
              <span class="feed-time mono">${formatTime(m.ts, true)}</span>
            </div>
            <div class="feed-payload mono">${escapeHtml(m.payloadText)}</div>
          </div>
        `;
      })
      .join("");

    filtered.forEach((m) => (m.isNew = false));

    feed.querySelectorAll("[data-msg-id]").forEach((el) => {
      el.addEventListener("click", () => {
        state.selectedMsgId = el.getAttribute("data-msg-id");
        renderLog(false);
        renderInspector();
      });
    });
  }

  function renderInspector() {
    const box = $("#inlineInspector");
    const msg = state.messages.find((m) => m.id === state.selectedMsgId);
    if (!msg) {
      box.classList.add("hidden");
      return;
    }
    box.classList.remove("hidden");
    $("#inspTopic").textContent = msg.topic;
    $("#inspMeta").textContent = `${formatTime(msg.ts, true)} • QoS ${msg.qos}${msg.retain ? " • Retain" : ""}`;
    $("#payloadViewer").textContent = msg.payloadObj
      ? JSON.stringify(msg.payloadObj, null, 2)
      : msg.payloadText;
  }

  function renderTopicsPreview() {
    const pattern = ($("#nodeIdInput").value || state.nodeIdPattern || "+").trim() || "+";
    const topics = getCoreTopics(pattern);
    $("#coreTopicsBody").innerHTML = topics
      .map(
        (t) => `
        <tr>
          <td><span class="topic-chip">${escapeHtml(t.topic)}</span></td>
          <td><span class="badge ${t.qos === 1 ? "badge-teal" : "badge-slate"} mono">QoS ${t.qos}</span></td>
          <td>${t.retain === "Ya" ? '<span class="badge badge-waspada">Ya</span>' : '<span class="muted-xs">Tidak</span>'}</td>
        </tr>
      `
      )
      .join("");
    $("#cmdTopicPreview").textContent = `siagabanjir/${pattern}/cmd`;
  }

  function renderAll(highlightNew = false) {
    renderActiveNodeSelect();
    renderKpisAndGauge();
    renderNodesGrid();
    renderLog(highlightNew);
    renderInspector();
    renderCharts();
  }

  // Events
  function bindEvents() {
    $("#themeToggle").addEventListener("click", () => {
      const curr = document.documentElement.getAttribute("data-theme") || "light";
      applyTheme(curr === "dark" ? "light" : "dark");
    });

    $("#toggleStreamBtn").addEventListener("click", () => {
      state.streaming = !state.streaming;
      $("#toggleStreamBtn").setAttribute("aria-pressed", String(!state.streaming));
      $("#streamIconPause").classList.toggle("hidden", !state.streaming);
      $("#streamIconPlay").classList.toggle("hidden", state.streaming);
      $("#streamBtnLabel").textContent = state.streaming ? "Jeda" : "Lanjutkan";
      setConnUI(state.connState, state.connError);
      showToast(state.streaming ? "Pembaruan dilanjutkan." : "Pembaruan dijeda.");
    });

    $("#openSettingsBtn").addEventListener("click", openSettingsModal);
    $("#connPill").addEventListener("click", openSettingsModal);
    $("#bannerRetryBtn").addEventListener("click", openSettingsModal);
    $("#closeSettingsBtn").addEventListener("click", closeSettingsModal);
    $("#settingsModal").addEventListener("click", (e) => {
      if (e.target === $("#settingsModal")) closeSettingsModal();
    });
    document.addEventListener("keydown", (e) => {
      if (e.key === "Escape") closeSettingsModal();
    });

    $("#activeNodeSelect").addEventListener("change", (e) => {
      state.activeNodeId = e.target.value;
      renderKpisAndGauge();
      renderNodesGrid();
      renderCharts();
    });

    $$("[data-metric]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.metric = btn.getAttribute("data-metric");
        $$("[data-metric]").forEach((b) => b.classList.toggle("active", b === btn));
        renderTrendChart();
      });
    });

    const trendCanvas = $("#trendChart");
    trendCanvas.addEventListener("mousemove", (e) => {
      const node = getActiveNode();
      if (!node || node.history.length < 2) return;
      const rect = trendCanvas.getBoundingClientRect();
      const padL = 42;
      const padR = 14;
      const plotW = rect.width - padL - padR;
      const relX = e.clientX - rect.left - padL;
      state.hoverIndex =
        relX < 0 || relX > plotW ? null : Math.round((relX / plotW) * (node.history.length - 1));
      renderTrendChart();
    });
    trendCanvas.addEventListener("mouseleave", () => {
      state.hoverIndex = null;
      renderTrendChart();
    });

    $("#channelFilter").addEventListener("change", (e) => {
      state.channelFilter = e.target.value;
      renderLog(false);
    });

    $("#clearLogBtn").addEventListener("click", () => {
      state.messages = [];
      state.selectedMsgId = null;
      renderLog(false);
      renderInspector();
      $("#msgCountBadge").textContent = "0";
    });

    $("#closeInspectorBtn").addEventListener("click", () => {
      state.selectedMsgId = null;
      renderLog(false);
      renderInspector();
    });

    $("#copyPayloadBtn").addEventListener("click", async () => {
      const msg = state.messages.find((m) => m.id === state.selectedMsgId);
      if (!msg) return;
      const text = msg.payloadObj ? JSON.stringify(msg.payloadObj, null, 2) : msg.payloadText;
      try {
        await navigator.clipboard.writeText(text);
        showToast("Payload disalin.");
      } catch {
        showToast("Gagal menyalin otomatis.");
      }
    });

    // Modal Broker Form
    $("#presetEmqxPublic").addEventListener("click", () => {
      $("#brokerUrl").value = DEFAULT_BROKER_URL;
      $("#brokerUser").value = "";
      $("#brokerPass").value = "";
      $("#keepAlive").value = "30";
    });

    $("#presetEmqxCloud").addEventListener("click", () => {
      $("#brokerUrl").value = "wss://ALAMAT_DEPLOYMENT.ala.asia-southeast1.emqxsl.com:8084/mqtt";
      $("#keepAlive").value = "30";
    });

    $("#regenClientIdBtn").addEventListener("click", () => {
      state.clientId = generateClientId();
      $("#clientId").value = state.clientId;
    });

    $("#nodeIdInput").addEventListener("input", renderTopicsPreview);

    $("#brokerForm").addEventListener("submit", (e) => {
      e.preventDefault();
      state.configSource = "manual";
      $("#configSourceLabel").textContent = "Manual (browser ini)";
      connectEmqx({ persist: true });
      if (state.connState !== "error") {
        closeSettingsModal();
        showToast("Menghubungkan ke EMQX...");
      }
    });

    $("#reloadBackendCfgBtn").addEventListener("click", () => {
      loadBackendConfig({ autoConnect: true, notify: true });
    });

    $("#disconnectBtn").addEventListener("click", () => {
      disconnectMqtt(false);
      showToast("Koneksi EMQX diputuskan.");
    });

    window.addEventListener("resize", () => {
      clearTimeout(window._resizeTimer);
      window._resizeTimer = setTimeout(renderCharts, 100);
    });
  }

  async function loadBackendConfig({ autoConnect = true, notify = false } = {}) {
    const srcLabel = $("#configSourceLabel");
    srcLabel.textContent = "Memuat /api/mqtt-config...";

    try {
      const res = await fetch("/api/mqtt-config", {
        method: "GET",
        cache: "no-store",
        headers: { Accept: "application/json" },
      });

      const contentType = res.headers.get("content-type") || "";
      if (!contentType.includes("application/json")) {
        throw new Error("NO_BACKEND_API");
      }

      const data = await res.json();

      if (!res.ok) {
        state.configSource = "vercel-env";
        srcLabel.textContent = "Vercel Env (perlu perbaikan)";
        setConnUI("error", data.error || `Gagal membaca /api/mqtt-config (HTTP ${res.status}).`);
        return;
      }

      if (data.configured && data.brokerUrl) {
        state.configSource = "vercel-env";
        srcLabel.textContent = "Vercel Env (/api/mqtt-config)";

        $("#brokerUrl").value = data.brokerUrl;
        $("#nodeIdInput").value = data.nodeIdPattern || "+";
        $("#keepAlive").value = String(data.keepAlive || DEFAULT_KEEP_ALIVE);
        $("#brokerUser").value = data.username || "";
        $("#brokerPass").value = "";
        $("#brokerPass").placeholder = data.password
          ? "Diisi dari Vercel Env (isi untuk ganti)"
          : "••••••••";

        renderTopicsPreview();
        if (autoConnect) {
          connectEmqx({
            url: data.brokerUrl,
            nodePattern: data.nodeIdPattern || "+",
            keepAlive: data.keepAlive || DEFAULT_KEEP_ALIVE,
            username: data.username || "",
            password: data.password || "",
            persist: false,
          });
        }
        if (notify) showToast("Konfigurasi dimuat dari Vercel Env.");
        return;
      }

      // Backend API aktif, namun EMQX_WSS_URL belum diisi di Vercel Env Vars
      state.configSource = "vercel-env";
      srcLabel.textContent = "Vercel Env belum diisi";
      if (data.nodeIdPattern) $("#nodeIdInput").value = data.nodeIdPattern;
      if (data.keepAlive) $("#keepAlive").value = String(data.keepAlive);
      renderTopicsPreview();
      setConnUI(
        "error",
        data.message ||
          "EMQX_WSS_URL belum diisi di Vercel Environment Variables. Isi di Vercel atau klik Atur Broker untuk koneksi manual."
      );
      if (notify) showToast("EMQX_WSS_URL belum diisi di Vercel.");
    } catch {
      // Berjalan statis di lokal tanpa runtime API Vercel (mis. python http.server / file://)
      state.configSource = "local-fallback";
      srcLabel.textContent = "Lokal (tanpa backend API)";
      $("#brokerPass").placeholder = "••••••••";
      if (autoConnect) {
        connectEmqx({ persist: false });
      }
      if (notify) showToast("Endpoint /api/mqtt-config tidak aktif di mode statis lokal.");
    }
  }

  function init() {
    initTheme();
    $("#brokerUrl").value = state.brokerUrl;
    $("#nodeIdInput").value = state.nodeIdPattern;
    $("#keepAlive").value = String(state.keepAlive);
    $("#clientId").value = state.clientId;

    bindEvents();
    renderTopicsPreview();
    renderAll(false);

    // Muat konfigurasi EMQX dari backend Vercel (/api/mqtt-config), lalu otomatis subscribe
    loadBackendConfig({ autoConnect: true, notify: false });

    setInterval(() => {
      if (Object.keys(state.nodes).length) {
        renderNodesGrid();
      }
    }, 10000);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", init);
  } else {
    init();
  }
})();
