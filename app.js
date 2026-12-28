/* ==========================================================================
   SiagaBanjir — EMQX MQTT Monitoring Dashboard (Read-Only)
   --------------------------------------------------------------------------
   Mendukung 2 mode:
   1. Mode Simulasi Lokal — memakai skema JSON persis seperti firmware/main/main.c
   2. Mode EMQX Live (WSS) — koneksi real via MQTT.js v5 ke broker EMQX Cloud
      Serverless atau broker publik EMQX (wss://...:8084/mqtt)

   Aturan topik (sesuai EMQX.md):
   - siagabanjir/<NODE_ID>/data    (QoS 0, retain: tidak, JSON tiap 1 detik)
   - siagabanjir/<NODE_ID>/status  (QoS 1, retain: ya, AMAN|WASPADA|SIAGA|AWAS)
   - siagabanjir/<NODE_ID>/online  (QoS 1, retain: ya, online|offline Last Will)
   - siagabanjir/<NODE_ID>/cmd     (TIDAK digunakan oleh dashboard read-only ini)
   ========================================================================== */

(() => {
  "use strict";

  const H_PASANG_CM = 20.18;
  const H_BAHAYA_CM = 12.0;
  const AMBANG = { WASPADA: 4.0, SIAGA: 8.0, AWAS: 12.0 };
  const TANK_MAX_CM = 16.0; // Skala visual tangki (12 cm berada pada 75% tinggi tangki)
  const MAX_HISTORY = 32;
  const MAX_MESSAGES = 80;
  const SIM_INTERVAL_MS = 1600;
  const VALID_STATUS = new Set(["AMAN", "WASPADA", "SIAGA", "AWAS"]);

  const VIEW_META = {
    overview: {
      title: "Ringkasan SiagaBanjir",
      subtitle: "Monitoring tinggi air, laju kenaikan, ramalan AI & status alarm via EMQX",
    },
    devices: {
      title: "Daftar Node SiagaBanjir",
      subtitle: "Auto-deteksi dari topik siagabanjir/<NODE_ID>/{data,status,online}",
    },
    messages: {
      title: "Log Pesan MQTT",
      subtitle: "Stream pesan read-only dengan penanda QoS & Retain",
    },
    broker: {
      title: "Broker EMQX & Topik Subscribe",
      subtitle: "Koneksi WebSocket TLS (wss://...:8084/mqtt) — unik per tab browser",
    },
  };

  function generateClientId() {
    const randHex = Math.random().toString(16).slice(2, 8);
    return `siagabanjir-web-${randHex}`;
  }

  function statusFromHeight(h) {
    if (h >= AMBANG.AWAS) return "AWAS";
    if (h >= AMBANG.SIAGA) return "SIAGA";
    if (h >= AMBANG.WASPADA) return "WASPADA";
    return "AMAN";
  }

  function maxStatus(a, b) {
    const rank = { AMAN: 0, WASPADA: 1, SIAGA: 2, AWAS: 3 };
    const ra = rank[a] ?? 0;
    const rb = rank[b] ?? 0;
    return ra >= rb ? (a || "AMAN") : (b || "AMAN");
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

  function seedSimHistory(baseH, baseLaju, baseHujan) {
    const list = [];
    const now = Date.now();
    let h = Math.max(0.8, baseH - 2.4);
    let laju = baseLaju * 0.6;
    for (let i = 21; i >= 0; i--) {
      const progress = (21 - i) / 21;
      h = clamp(h + (baseH - h) * 0.16 + rand(0.28), 0.5, 14.5);
      laju = clamp(baseLaju * (0.5 + 0.5 * progress) + rand(0.35), -1.2, 6.5);
      const ramal = Number(clamp(h + Math.max(0.1, laju * 0.35), 0.5, 15.8).toFixed(1));
      list.push({
        ts: now - i * 1600,
        h: Number(h.toFixed(1)),
        ramal,
        laju: Number(laju.toFixed(2)),
        hujan: Math.max(0, Math.round(baseHujan + rand(1.1))),
      });
    }
    return list;
  }

  function createSimNodes() {
    const now = Date.now();
    const n1 = {
      id: "node1",
      online: "online",
      status: "SIAGA",
      status_ambang: "WASPADA",
      status_ai: "SIAGA",
      h: 7.4,
      h_pct: 62,
      jarak: 13.3,
      laju: 2.45,
      hujan: 2,
      ramal: 9.8,
      eta: 1.9,
      servo: "auto",
      rssi: -56,
      lastSeen: now - 1200,
      hasData: true,
      history: seedSimHistory(7.4, 2.45, 2),
    };
    const n2 = {
      id: "hulu-02",
      online: "online",
      status: "AMAN",
      status_ambang: "AMAN",
      status_ai: "AMAN",
      h: 2.8,
      h_pct: 23,
      jarak: 18.1,
      laju: 0.15,
      hujan: 0,
      ramal: 3.1,
      eta: -1,
      servo: "auto",
      rssi: -64,
      lastSeen: now - 1900,
      hasData: true,
      history: seedSimHistory(2.8, 0.15, 0),
    };
    const n3 = {
      id: "jembatan-03",
      online: "offline",
      status: "WASPADA",
      status_ambang: "WASPADA",
      status_ai: "WASPADA",
      h: 5.2,
      h_pct: 43,
      jarak: 15.6,
      laju: 0.4,
      hujan: 1,
      ramal: 6.0,
      eta: 17.0,
      servo: "auto",
      rssi: -82,
      lastSeen: now - 9 * 60 * 1000,
      hasData: true,
      history: seedSimHistory(5.2, 0.4, 1),
    };
    return {
      node1: n1,
      "hulu-02": n2,
      "jembatan-03": n3,
    };
  }

  // Application State
  const state = {
    mode: "simulation", // simulation | live
    connState: "simulation", // simulation | connecting | live | disconnected | error
    connError: "",
    streaming: true,
    metric: "water", // water | laju | hujan
    view: "overview",
    deviceFilter: "all",
    deviceSearch: "",
    topicFilter: "",
    channelFilter: "all",
    qosFilter: "all",
    nodeIdPattern: "+",
    brokerUrl: "wss://broker.emqx.io:8084/mqtt",
    clientId: generateClientId(),
    keepAlive: 30,
    extraTopics: [], // { pattern, qos }
    nodes: {},
    activeNodeId: "node1",
    messages: [],
    selectedMsgId: null,
    totalMsgsSession: 0,
    msgCounter: 1,
    hoverIndex: null,
    mqttClient: null,
    simTimer: null,
    clockTimer: null,
  };

  // DOM helpers
  const $ = (sel) => document.querySelector(sel);
  const $$ = (sel) => Array.from(document.querySelectorAll(sel));

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#039;");
  }

  function clamp(val, min, max) {
    return Math.min(max, Math.max(min, val));
  }

  function rand(delta) {
    return (Math.random() - 0.5) * 2 * delta;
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

  function showToast(message) {
    const el = $("#toast");
    el.textContent = message;
    el.classList.remove("hidden");
    clearTimeout(showToast._t);
    showToast._t = setTimeout(() => el.classList.add("hidden"), 2800);
  }

  // Topic helper based on EMQX.md
  function getCoreTopics(nodePattern = state.nodeIdPattern) {
    const clean = (nodePattern || "+").trim() || "+";
    return [
      {
        topic: `siagabanjir/${clean}/data`,
        qos: 0,
        retain: "Tidak",
        desc: "JSON telemetri tiap 1 dtk",
      },
      {
        topic: `siagabanjir/${clean}/status`,
        qos: 1,
        retain: "Ya",
        desc: "Status alarm (AMAN–AWAS)",
      },
      {
        topic: `siagabanjir/${clean}/online`,
        qos: 1,
        retain: "Ya",
        desc: "Liveness (Last Will)",
      },
    ];
  }

  function parseSiagaTopic(topic) {
    const m = /^siagabanjir\/([^/]+)\/(data|status|online|cmd)$/.exec(topic);
    if (!m) return null;
    return { nodeId: m[1], channel: m[2] };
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

  // ========================================================================
  // Theme
  // ========================================================================
  function initTheme() {
    const saved = localStorage.getItem("siagabanjir-theme");
    applyTheme(saved === "dark" ? "dark" : "light");
  }

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    const isDark = theme === "dark";
    $("#iconMoon").classList.toggle("hidden", isDark);
    $("#iconSun").classList.toggle("hidden", !isDark);
    localStorage.setItem("siagabanjir-theme", theme);
    renderCharts();
  }

  // ========================================================================
  // Incoming MQTT Message Handler (used by BOTH Simulation & EMQX Live!)
  // ========================================================================
  function handleIncomingMessage(topic, payloadText, qos = 0, retain = false, ts = Date.now(), isNew = true) {
    const parsed = parseSiagaTopic(topic);
    const channel = parsed ? parsed.channel : "custom";
    let payloadObj = null;

    if (channel === "data") {
      try {
        payloadObj = JSON.parse(payloadText);
      } catch {
        payloadObj = null;
      }
    }

    const size = new TextEncoder().encode(payloadText).length;
    const msg = {
      id: `msg-${state.msgCounter++}`,
      ts,
      topic,
      channel,
      qos,
      retain: Boolean(retain),
      payloadText,
      payloadObj,
      size,
      isNew,
    };

    if (state.streaming || !isNew) {
      state.messages.unshift(msg);
      if (state.messages.length > MAX_MESSAGES) {
        state.messages.pop();
      }
      state.totalMsgsSession += 1;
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
        if (val === "online") {
          node.lastSeen = ts;
        }
      } else if (channel === "status") {
        const st = payloadText.trim().toUpperCase();
        if (VALID_STATUS.has(st)) {
          node.status = st;
        }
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

    if (isNew && state.streaming) {
      renderAll(true);
    }
  }

  // ========================================================================
  // Real EMQX WebSocket Client (MQTT.js v5)
  // ========================================================================
  function setConnUI(connState, errorMsg = "") {
    state.connState = connState;
    state.connError = errorMsg;

    const pill = $("#connPill");
    const dot = $("#connDot");
    const label = $("#connLabel");
    const sideDot = $("#sidebarDot");
    const sideLabel = $("#sidebarConnState");
    const badge = $("#brokerStatusBadge");
    const errBox = $("#brokerErrorBox");
    const banner = $("#modeBanner");
    const bannerText = $("#modeBannerText");
    const connectBtn = $("#connectBtn");
    const disconnectBtn = $("#disconnectBtn");

    pill.className = "conn-pill";
    dot.className = "status-dot";
    sideDot.className = "status-dot";
    banner.className = "demo-banner";

    if (connState === "simulation") {
      label.textContent = state.streaming ? "Simulasi Aktif" : "Simulasi Dijeda";
      sideLabel.textContent = "Mode Simulasi";
      badge.className = "badge badge-teal";
      badge.textContent = "Simulasi";
      if (state.streaming) {
        dot.classList.add("pulse");
        sideDot.classList.add("pulse");
      } else {
        pill.classList.add("paused");
        dot.classList.add("paused");
        sideDot.classList.add("paused");
      }
      bannerText.innerHTML =
        '<strong>Mode Simulasi Lokal:</strong> Menampilkan skema data asli <code>siagabanjir/&lt;NODE_ID&gt;/data</code>. Buka menu <strong>Broker EMQX &amp; Topik</strong> untuk menyambung langsung ke <code>wss://...:8084/mqtt</code> (read-only).';
      connectBtn.disabled = false;
      connectBtn.textContent = "Hubungkan ke EMQX";
      disconnectBtn.classList.add("hidden");
    } else if (connState === "connecting") {
      pill.classList.add("connecting");
      dot.classList.add("connecting", "pulse");
      sideDot.classList.add("connecting", "pulse");
      label.textContent = "Menghubungkan...";
      sideLabel.textContent = "Menghubungkan";
      badge.className = "badge badge-waspada";
      badge.textContent = "Connecting";
      bannerText.innerHTML = `<strong>Menghubungkan ke EMQX:</strong> <code>${escapeHtml(
        state.brokerUrl
      )}</code> dengan Client ID <code>${escapeHtml(state.clientId)}</code>...`;
      connectBtn.disabled = true;
      connectBtn.textContent = "Menghubungkan...";
      disconnectBtn.classList.remove("hidden");
    } else if (connState === "live") {
      pill.classList.add("live");
      dot.classList.add("live", "pulse");
      sideDot.classList.add("live", "pulse");
      label.textContent = state.streaming ? "EMQX Terhubung" : "EMQX (Dijeda)";
      sideLabel.textContent = "EMQX Live";
      badge.className = "badge badge-aman";
      badge.textContent = "Terhubung";
      banner.classList.add("live-banner");
      bannerText.innerHTML = `<strong>Terhubung ke EMQX (Read-Only):</strong> Subscribe aktif pada <code>siagabanjir/${escapeHtml(
        state.nodeIdPattern
      )}/{data,status,online}</code>. Client ID: <code>${escapeHtml(state.clientId)}</code>.`;
      connectBtn.disabled = false;
      connectBtn.textContent = "Hubungkan Ulang";
      disconnectBtn.classList.remove("hidden");
    } else if (connState === "error" || connState === "disconnected") {
      pill.classList.add("error");
      dot.classList.add("error");
      sideDot.classList.add("error");
      label.textContent = connState === "error" ? "Gagal Koneksi" : "Terputus";
      sideLabel.textContent = connState === "error" ? "Error EMQX" : "Terputus";
      badge.className = "badge badge-awas";
      badge.textContent = connState === "error" ? "Error" : "Terputus";
      bannerText.innerHTML = `<strong>Koneksi EMQX ${
        connState === "error" ? "gagal" : "terputus"
      }.</strong> Periksa URL WebSocket (<code>wss://...:8084/mqtt</code>), username/password, atau ACL Authorization di EMQX.`;
      connectBtn.disabled = false;
      connectBtn.textContent = "Coba Hubungkan Lagi";
      disconnectBtn.classList.remove("hidden");
    }

    if (errorMsg) {
      errBox.textContent = errorMsg;
      errBox.classList.remove("hidden");
    } else {
      errBox.classList.add("hidden");
    }
  }

  function disconnectMqtt(quiet = false) {
    if (state.mqttClient) {
      try {
        state.mqttClient.end(true);
      } catch {
        // Ignore teardown errors
      }
      state.mqttClient = null;
    }
    if (!quiet && state.mode === "live") {
      setConnUI("disconnected");
    }
  }

  function subscribeLiveTopics() {
    if (!state.mqttClient || !state.mqttClient.connected) return;
    const core = getCoreTopics(state.nodeIdPattern);
    core.forEach((item) => {
      state.mqttClient.subscribe(item.topic, { qos: item.qos }, (err) => {
        if (err) {
          setConnUI("error", `Gagal subscribe ${item.topic}: ${err.message}`);
        }
      });
    });
    state.extraTopics.forEach((item) => {
      state.mqttClient.subscribe(item.pattern, { qos: item.qos });
    });
  }

  function connectToEmqx() {
    if (typeof window.mqtt === "undefined") {
      setConnUI(
        "error",
        "Library MQTT.js belum termuat (periksa koneksi internet/CDN unpkg.com)."
      );
      showToast("MQTT.js CDN tidak tersedia.");
      return;
    }

    const url = $("#brokerUrl").value.trim();
    const nodePattern = $("#nodeIdInput").value.trim() || "+";
    const clientId = $("#clientId").value.trim() || generateClientId();
    const keepalive = clamp(Number($("#keepAlive").value) || 30, 10, 600);
    const username = $("#brokerUser").value.trim();
    const password = $("#brokerPass").value;

    if (!/^wss?:\/\//i.test(url)) {
      setConnUI(
        "error",
        "URL tidak valid. Browser wajib menggunakan ws:// atau wss:// (contoh: wss://broker.emqx.io:8084/mqtt)."
      );
      return;
    }
    if (url.includes("ALAMAT_DEPLOYMENT")) {
      setConnUI(
        "error",
        "Ganti ALAMAT_DEPLOYMENT dengan alamat deployment EMQX Cloud Serverless kamu dari halaman Overview."
      );
      return;
    }

    stopSimulation();
    disconnectMqtt(true);

    state.mode = "live";
    state.brokerUrl = url;
    state.nodeIdPattern = nodePattern;
    state.clientId = clientId;
    state.keepAlive = keepalive;
    $("#clientId").value = clientId;
    $("#sidebarBrokerHost").textContent = url.replace(/^wss?:\/\//i, "").replace(/\/.*$/, "");

    // Clear simulated nodes & logs so only real EMQX data appears
    state.nodes = {};
    state.activeNodeId = "";
    state.messages = [];
    state.selectedMsgId = null;
    state.totalMsgsSession = 0;

    renderCoreTopicsTable();
    renderAll(false);
    setConnUI("connecting");

    const options = {
      clientId,
      keepalive,
      clean: true,
      reconnectPeriod: 4000,
      connectTimeout: 12000,
    };
    if (username) options.username = username;
    if (password) options.password = password;

    try {
      const client = window.mqtt.connect(url, options);
      state.mqttClient = client;

      client.on("connect", () => {
        setConnUI("live");
        subscribeLiveTopics();
        showToast("Terhubung ke broker EMQX. Menunggu pesan sensor...");
      });

      client.on("reconnect", () => {
        setConnUI("connecting");
      });

      client.on("message", (topic, payloadBuffer, packet) => {
        const text = payloadBuffer ? payloadBuffer.toString() : "";
        const qos = packet && typeof packet.qos === "number" ? packet.qos : 0;
        const retain = Boolean(packet && packet.retain);
        handleIncomingMessage(topic, text, qos, retain, Date.now(), true);
      });

      client.on("error", (err) => {
        const msg = err && err.message ? err.message : "Koneksi broker gagal.";
        setConnUI("error", `Error EMQX: ${msg}`);
      });

      client.on("close", () => {
        if (state.mode === "live" && state.connState !== "error") {
          setConnUI("disconnected");
        }
      });
    } catch (err) {
      setConnUI("error", `Gagal memulai koneksi: ${err.message}`);
    }
  }

  // ========================================================================
  // Simulation Mode (matching SiagaBanjir JSON schema)
  // ========================================================================
  function stopSimulation() {
    if (state.simTimer) {
      clearInterval(state.simTimer);
      state.simTimer = null;
    }
  }

  function startSimulationMode(showNotice = false) {
    disconnectMqtt(true);
    stopSimulation();

    state.mode = "simulation";
    state.streaming = true;
    state.nodes = createSimNodes();
    state.activeNodeId = "node1";
    state.messages = [];
    state.selectedMsgId = null;
    state.totalMsgsSession = 0;

    // Seed initial realistic messages matching EMQX.md QoS/Retain
    Object.values(state.nodes).forEach((n) => {
      handleIncomingMessage(`siagabanjir/${n.id}/online`, n.online, 1, true, n.lastSeen, false);
      handleIncomingMessage(`siagabanjir/${n.id}/status`, n.status, 1, true, n.lastSeen, false);
      const dataObj = buildDataPayload(n);
      handleIncomingMessage(
        `siagabanjir/${n.id}/data`,
        JSON.stringify(dataObj),
        0,
        false,
        n.lastSeen,
        false
      );
    });
    if (state.messages.length) {
      state.selectedMsgId = state.messages[0].id;
    }

    $("#sidebarBrokerHost").textContent = "broker.emqx.io:8084";
    updateStreamButtons();
    setConnUI("simulation");
    renderCoreTopicsTable();
    renderAll(false);

    state.simTimer = setInterval(simulateTick, SIM_INTERVAL_MS);
    if (showNotice) showToast("Beralih ke Mode Simulasi lokal.");
  }

  function buildDataPayload(node) {
    return {
      h: node.h,
      h_pct: node.h_pct,
      jarak: node.jarak,
      laju: node.laju,
      hujan: node.hujan,
      status: node.status,
      status_ai: node.status_ai,
      ramal: node.ramal,
      status_ambang: node.status_ambang,
      eta: node.eta,
      servo: node.servo,
      rssi: node.rssi,
    };
  }

  function simulateTick() {
    if (state.mode !== "simulation" || !state.streaming) return;

    const onlineNodes = Object.values(state.nodes).filter((n) => n.online === "online");
    onlineNodes.forEach((node) => {
      const prevStatus = node.status;
      const drift = node.id === "node1" ? Math.sin(Date.now() / 11000) * 0.55 : rand(0.22);
      const nextH = Number(clamp((node.h ?? 3) + drift + rand(0.2), 0.8, 13.8).toFixed(1));
      const nextLaju = Number(clamp((nextH - (node.h ?? nextH)) * 4.5 + rand(0.25), -0.8, 5.2).toFixed(2));
      const nextRamal = Number(clamp(nextH + Math.max(0.05, nextLaju * 0.42), 0.8, 15.2).toFixed(1));
      const stAmbang = statusFromHeight(nextH);
      const stAi = statusFromHeight(nextRamal);
      const stFinal = maxStatus(stAi, stAmbang);
      const eta =
        nextLaju > 0.05 && nextH < H_BAHAYA_CM
          ? Number(((H_BAHAYA_CM - nextH) / nextLaju).toFixed(1))
          : -1;

      const payloadObj = {
        h: nextH,
        h_pct: Math.round((nextH / H_BAHAYA_CM) * 100),
        jarak: Number((H_PASANG_CM - nextH / 0.9615).toFixed(1)),
        laju: nextLaju,
        hujan:
          node.id === "node1"
            ? Math.max(0, Math.round(node.hujan + rand(1.1)))
            : Math.random() > 0.82
            ? 1
            : 0,
        status: stFinal,
        status_ai: stAi,
        ramal: nextRamal,
        status_ambang: stAmbang,
        eta,
        servo: "auto",
        rssi: Math.round(clamp(node.rssi + rand(2.2), -85, -45)),
      };

      handleIncomingMessage(
        `siagabanjir/${node.id}/data`,
        JSON.stringify(payloadObj),
        0,
        false,
        Date.now(),
        true
      );

      if (stFinal !== prevStatus) {
        handleIncomingMessage(
          `siagabanjir/${node.id}/status`,
          stFinal,
          1,
          true,
          Date.now(),
          true
        );
      }
    });
  }

  // ========================================================================
  // HiDPI Canvas Charts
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
        state.mode === "live"
          ? "Menunggu data masuk dari broker EMQX..."
          : "Belum cukup data untuk menampilkan grafik.",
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
        {
          key: "h",
          label: "Tinggi air (cm)",
          color: getCssVar("--chart-water"),
          unit: "cm",
          values: hist.map((p) => p.h),
        },
        {
          key: "ramal",
          label: "Ramalan AI (cm)",
          color: getCssVar("--chart-ramal"),
          unit: "cm",
          values: hist.map((p) => p.ramal),
          dashed: true,
        },
      ];
      $("#trendSubtitle").innerHTML = `Node <code>${escapeHtml(
        node.id
      )}</code> — tinggi air (<code>h</code>) &amp; ramalan AI (<code>ramal</code>) dengan ambang 4 / 8 / 12 cm`;
    } else if (state.metric === "laju") {
      series = [
        {
          key: "laju",
          label: "Laju kenaikan (cm/mnt)",
          color: getCssVar("--chart-laju"),
          unit: "cm/mnt",
          values: hist.map((p) => p.laju),
        },
      ];
      $("#trendSubtitle").innerHTML = `Node <code>${escapeHtml(
        node.id
      )}</code> — laju kenaikan air regresi 30 detik terakhir`;
    } else {
      series = [
        {
          key: "hujan",
          label: "Sentuhan hujan (kali / 6 dtk)",
          color: getCssVar("--chart-hujan"),
          unit: "x",
          values: hist.map((p) => p.hujan),
        },
      ];
      $("#trendSubtitle").innerHTML = `Node <code>${escapeHtml(
        node.id
      )}</code> — frekuensi sentuhan air pada panel hujan`;
    }

    legendEl.innerHTML =
      series
        .map((s) =>
          s.dashed
            ? `<span class="legend-item"><span class="legend-dash" style="border-color:${s.color}"></span>${escapeHtml(
                s.label
              )}</span>`
            : `<span class="legend-item"><span class="legend-swatch" style="background:${s.color}"></span>${escapeHtml(
                s.label
              )}</span>`
        )
        .join("") +
      (showThresholds
        ? `<span class="legend-item"><span class="legend-dash" style="border-color:${getCssVar(
            "--waspada"
          )}"></span>WASPADA 4 cm</span>
           <span class="legend-item"><span class="legend-dash" style="border-color:${getCssVar(
             "--siaga"
           )}"></span>SIAGA 8 cm</span>
           <span class="legend-item"><span class="legend-dash" style="border-color:${getCssVar(
             "--awas"
           )}"></span>AWAS 12 cm</span>`
        : "");

    const padL = 44;
    const padR = 16;
    const padT = 14;
    const padB = 28;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    const allVals = series.flatMap((s) => s.values).filter((v) => Number.isFinite(v));
    let yMin = showThresholds ? 0 : Math.floor(Math.min(0, ...allVals) - 0.5);
    let yMax = showThresholds
      ? Math.max(14, Math.ceil(Math.max(...allVals, 12) + 1))
      : Math.max(2, Math.ceil(Math.max(...allVals, 1) * 1.2));
    const ySpan = yMax - yMin || 1;

    const xAt = (i) => padL + (i / (hist.length - 1)) * plotW;
    const yAt = (v) => padT + plotH - ((v - yMin) / ySpan) * plotH;

    // Grid
    ctx.font = '11px "JetBrains Mono", monospace';
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    const yTicks = 4;
    for (let i = 0; i <= yTicks; i++) {
      const ratio = i / yTicks;
      const val = yMin + (1 - ratio) * ySpan;
      const y = padT + ratio * plotH;
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(w - padR, y);
      ctx.strokeStyle = gridColor;
      ctx.lineWidth = 1;
      ctx.stroke();

      ctx.fillStyle = axisColor;
      ctx.fillText(showThresholds ? val.toFixed(0) : val.toFixed(1), padL - 8, y);
    }

    // Threshold lines for water chart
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
    const xStep = Math.max(1, Math.floor(hist.length / 5));
    for (let i = 0; i < hist.length; i += xStep) {
      ctx.fillStyle = axisColor;
      ctx.fillText(formatTime(hist[i].ts, true), xAt(i), padT + plotH + 9);
    }

    // Series rendering
    series.forEach((s) => {
      const pts = s.values
        .map((v, i) => (Number.isFinite(v) ? { x: xAt(i), y: yAt(v), v } : null))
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
      ctx.lineWidth = s.dashed ? 2 : 2.5;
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

    // Hover tooltip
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

      const point = hist[idx];
      const tooltip = $("#trendTooltip");
      tooltip.innerHTML = `
        <div class="tooltip-time">${escapeHtml(formatTime(point.ts, true))}</div>
        ${series
          .map((s) => {
            const val = s.values[idx];
            return `<div class="tooltip-row">
              <span class="tooltip-name">
                <span class="legend-swatch" style="background:${s.color}"></span>
                ${escapeHtml(s.key === "h" ? "Tinggi" : s.key === "ramal" ? "Ramal AI" : s.key === "laju" ? "Laju" : "Hujan")}
              </span>
              <strong class="mono">${Number.isFinite(val) ? `${val} ${s.unit}` : "-"}</strong>
            </div>`;
          })
          .join("")}
      `;
      tooltip.classList.remove("hidden");
      tooltip.style.left = `${Math.max(8, hx + 170 > w ? hx - 170 : hx + 12)}px`;
      tooltip.style.top = "12px";
    } else {
      $("#trendTooltip").classList.add("hidden");
    }
  }

  function renderCharts() {
    if (state.view !== "overview") return;
    renderTrendChart();
    const node = getActiveNode();
    const hist = node ? node.history.slice(-16) : [];
    drawSparkline("sparkHeight", hist.map((p) => p.h), getCssVar("--chart-water"));
    drawSparkline(
      "sparkRamal",
      hist.map((p) => p.ramal),
      getCssVar("--chart-ramal")
    );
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

  function onlineBadge(online) {
    if (online === "offline") {
      return '<span class="badge badge-awas"><span class="badge-dot"></span>Offline</span>';
    }
    return '<span class="badge badge-aman"><span class="badge-dot"></span>Online</span>';
  }

  function signalBars(rssi, online) {
    if (online === "offline" || !rssi) {
      return `<span class="signal-bars"><span></span><span></span><span></span><span></span></span><span class="mono muted-xs">--</span>`;
    }
    const level = rssi >= -55 ? 4 : rssi >= -67 ? 3 : rssi >= -78 ? 2 : 1;
    const cls = level >= 3 ? "on" : "warn";
    let bars = "";
    for (let i = 1; i <= 4; i++) {
      bars += `<span class="${i <= level ? cls : ""}"></span>`;
    }
    return `<span class="signal-bars">${bars}</span><span class="mono">${rssi} dBm</span>`;
  }

  function renderActiveNodeSelect() {
    const select = $("#activeNodeSelect");
    const keys = Object.keys(state.nodes);
    if (!keys.length) {
      select.innerHTML = '<option value="">(Menunggu node...)</option>';
      select.disabled = true;
      return;
    }
    select.disabled = false;
    const current = getActiveNode();
    select.innerHTML = keys
      .map((id) => {
        const n = state.nodes[id];
        const tag = n.online === "offline" ? " [offline]" : "";
        return `<option value="${escapeHtml(id)}" ${
          current && current.id === id ? "selected" : ""
        }>${escapeHtml(id)}${tag}</option>`;
      })
      .join("");
  }

  function renderKpisAndGauge() {
    const node = getActiveNode();
    const staleBanner = $("#staleBanner");
    const waterCard = $("#kpiWaterCard");
    const statusCard = $("#kpiStatusCard");
    const staleChip = $("#kpiWaterStale");

    $("#navDeviceCount").textContent = String(Object.keys(state.nodes).length);
    $("#navMsgCount").textContent = String(state.messages.length);
    $("#statTotalMsgs").textContent = state.totalMsgsSession.toLocaleString("id-ID");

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
      $("#kpiEta").textContent = "ETA: -";
      $("#kpiLaju").textContent = "--";
      $("#kpiHujan").textContent = "Hujan: -";
      $("#kpiServo").textContent = "servo: -";
      $("#gaugeNodeTitle").textContent = "Node: menunggu data";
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

    // EMQX.md rule: saat online berisi offline, tampilkan data sebagai data lama
    staleBanner.classList.toggle("hidden", !isOffline);
    if (isOffline) {
      $("#staleBannerText").innerHTML = `<strong>Node <code>${escapeHtml(
        node.id
      )}</code> Offline — Data Lama:</strong> Topik <code>siagabanjir/${escapeHtml(
        node.id
      )}/online</code> berisi <code>offline</code>. Nilai di bawah adalah pembacaan terakhir (${formatRelative(
        node.lastSeen
      )}).`;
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
      $("#kpiRamalUnit").textContent = "AI siap nanti";
    }

    const etaEl = $("#kpiEta");
    if (node.eta >= 0) {
      etaEl.className = `delta ${stLower === "aman" ? "waspada" : stLower} mono`;
      etaEl.textContent = `ETA AWAS: ${node.eta.toFixed(1)} mnt`;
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
      hujanEl.textContent = "Tidak hujan (0x)";
    }
    $("#kpiServo").textContent = `servo: ${node.servo}`;

    // Vertical tank gauge
    $("#gaugeNodeTitle").textContent = `Node: ${node.id}${isOffline ? " (Data Lama)" : ""}`;
    const gBadge = $("#gaugeOnlineBadge");
    gBadge.className = `badge ${isOffline ? "badge-awas" : "badge-aman"} mono`;
    gBadge.textContent = isOffline ? "offline" : "online";

    const fillPct = clamp(((node.h ?? 0) / TANK_MAX_CM) * 100, 0, 100);
    const fillEl = $("#tankFill");
    fillEl.className = `tank-fill ${stLower}`;
    fillEl.style.height = `${fillPct}%`;

    const ramalLine = $("#tankRamalLine");
    if (node.ramal >= 0) {
      const rPct = clamp((node.ramal / TANK_MAX_CM) * 100, 0, 98);
      ramalLine.style.bottom = `${rPct}%`;
      ramalLine.classList.remove("hidden");
    } else {
      ramalLine.classList.add("hidden");
    }

    $("#specJarak").textContent = node.jarak !== null && node.jarak >= 0 ? `${node.jarak} cm` : "Gagal (-1)";
    $("#specServo").textContent = node.servo;
    $("#specRssi").textContent = isOffline ? "-- dBm" : `${node.rssi} dBm`;
    $("#statLastUpdate").textContent = formatTime(node.lastSeen, true);
  }

  function renderOverviewNodes() {
    const grid = $("#overviewNodeGrid");
    const list = Object.values(state.nodes);
    if (!list.length) {
      grid.innerHTML =
        '<div class="empty-state">Belum ada node terdeteksi. Pastikan ESP32 mengirim ke <code>siagabanjir/&lt;NODE_ID&gt;/data</code>.</div>';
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
                <div class="node-loc">${
                  n.online === "offline"
                    ? '<span style="color:var(--awas);font-weight:600">Offline • Data Lama</span>'
                    : "Online • Live"
                }</div>
              </div>
              ${alarmBadge(n.status)}
            </div>
            <div class="node-metrics">
              <div class="node-metric-item">
                <span>Tinggi air</span>
                <strong class="mono">${n.h !== null ? `${n.h} cm (${n.h_pct}%)` : "--"}</strong>
              </div>
              <div class="node-metric-item">
                <span>Ramalan AI</span>
                <strong class="mono">${n.ramal >= 0 ? `${n.ramal} cm` : "-"}</strong>
              </div>
              <div class="node-metric-item">
                <span>Laju</span>
                <strong class="mono">${n.hasData ? `${n.laju} cm/m` : "--"}</strong>
              </div>
              <div class="node-metric-item">
                <span>Hujan</span>
                <strong class="mono">${n.hasData ? `${n.hujan}x/6d` : "--"}</strong>
              </div>
            </div>
            <div class="node-tile-foot">
              <span class="mono">${n.online === "offline" ? "No signal" : `${n.rssi} dBm`}</span>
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
        renderOverviewNodes();
        renderCharts();
      });
    });
  }

  function renderRecentFeed(highlightNew = false) {
    const feed = $("#recentFeed");
    const items = state.messages.slice(0, 7);
    if (!items.length) {
      feed.innerHTML = '<div class="empty-state">Belum ada pesan masuk.</div>';
      return;
    }

    feed.innerHTML = items
      .map(
        (m) => `
        <div class="feed-item ${highlightNew && m.isNew ? "new-flash" : ""}" data-open-msg="${escapeHtml(m.id)}">
          <div class="feed-item-top">
            <span class="feed-topic mono">${escapeHtml(m.topic)}</span>
            <span class="feed-time mono">${formatTime(m.ts, true)}</span>
          </div>
          <div class="feed-payload mono">${escapeHtml(m.payloadText)}</div>
        </div>
      `
      )
      .join("");

    items.forEach((m) => (m.isNew = false));

    feed.querySelectorAll("[data-open-msg]").forEach((el) => {
      el.addEventListener("click", () => {
        state.selectedMsgId = el.getAttribute("data-open-msg");
        switchView("messages");
        renderInspector();
      });
    });
  }

  function renderDevicesTable() {
    const q = state.deviceSearch.trim().toLowerCase();
    const filtered = Object.values(state.nodes).filter((n) => {
      const matchFilter =
        state.deviceFilter === "all" ||
        (state.deviceFilter === "offline"
          ? n.online === "offline"
          : n.status === state.deviceFilter);
      const matchQuery = !q || n.id.toLowerCase().includes(q) || `siagabanjir/${n.id}`.toLowerCase().includes(q);
      return matchFilter && matchQuery;
    });

    const tbody = $("#devicesTableBody");
    if (!filtered.length) {
      tbody.innerHTML =
        '<tr><td colspan="10" class="empty-state">Belum ada node yang sesuai dengan filter.</td></tr>';
      return;
    }

    tbody.innerHTML = filtered
      .map(
        (n) => `
        <tr class="clickable-row" data-pick-node="${escapeHtml(n.id)}">
          <td>
            <div class="device-cell-title mono">${escapeHtml(n.id)}</div>
            <div class="device-cell-sub mono">siagabanjir/${escapeHtml(n.id)}</div>
          </td>
          <td>${onlineBadge(n.online)}${
            n.online === "offline" ? ' <span class="badge badge-slate">Data Lama</span>' : ""
          }</td>
          <td>${alarmBadge(n.status)}</td>
          <td class="mono">${n.h !== null ? `${n.h} cm (${n.h_pct}%)` : "--"}</td>
          <td class="mono">${n.ramal >= 0 ? `${escapeHtml(n.status_ai)} (${n.ramal} cm)` : "-"}</td>
          <td class="mono">${n.hasData ? `${n.laju} cm/m` : "--"} <span class="muted-xs">${
            n.eta >= 0 ? `• ETA ${n.eta}m` : ""
          }</span></td>
          <td class="mono">${n.hasData ? `${n.hujan}x/6d` : "--"}</td>
          <td><span class="badge badge-slate mono">${escapeHtml(n.servo)}</span></td>
          <td>${signalBars(n.rssi, n.online)}</td>
          <td class="muted-xs">${formatRelative(n.lastSeen)}</td>
        </tr>
      `
      )
      .join("");

    tbody.querySelectorAll("[data-pick-node]").forEach((row) => {
      row.addEventListener("click", () => {
        state.activeNodeId = row.getAttribute("data-pick-node");
        switchView("overview");
        renderAll(false);
      });
    });
  }

  function renderMessagesTable(highlightNew = false) {
    const q = state.topicFilter.trim().toLowerCase();
    const filtered = state.messages.filter((m) => {
      const matchChannel = state.channelFilter === "all" || m.channel === state.channelFilter;
      const matchQos = state.qosFilter === "all" || String(m.qos) === state.qosFilter;
      const matchQ =
        !q || m.topic.toLowerCase().includes(q) || m.payloadText.toLowerCase().includes(q);
      return matchChannel && matchQos && matchQ;
    });

    const tbody = $("#messagesTableBody");
    if (!filtered.length) {
      tbody.innerHTML =
        '<tr><td colspan="5" class="empty-state">Tidak ada pesan MQTT yang cocok dengan filter.</td></tr>';
      return;
    }

    tbody.innerHTML = filtered
      .map((m) => {
        const selected = m.id === state.selectedMsgId ? "selected" : "";
        const flash = highlightNew && m.isNew ? "new-flash" : "";
        const qosClass = m.qos === 2 ? "badge-waspada" : m.qos === 1 ? "badge-teal" : "badge-slate";
        return `
          <tr class="${selected} ${flash}" data-msg-id="${escapeHtml(m.id)}">
            <td class="mono">${formatTime(m.ts, true)}</td>
            <td><span class="topic-chip">${escapeHtml(m.topic)}</span></td>
            <td>
              <span class="badge ${qosClass} mono">QoS ${m.qos}</span>
              ${m.retain ? '<span class="badge badge-waspada">Retain</span>' : ""}
            </td>
            <td class="payload-cell mono">${escapeHtml(m.payloadText)}</td>
            <td class="mono muted-xs">${m.size} B</td>
          </tr>
        `;
      })
      .join("");

    filtered.forEach((m) => (m.isNew = false));

    tbody.querySelectorAll("[data-msg-id]").forEach((row) => {
      row.addEventListener("click", () => {
        state.selectedMsgId = row.getAttribute("data-msg-id");
        renderMessagesTable(false);
        renderInspector();
      });
    });
  }

  function renderInspector() {
    const msg = state.messages.find((m) => m.id === state.selectedMsgId);
    const meta = $("#payloadMeta");
    const viewer = $("#payloadViewer");
    const copyBtn = $("#copyPayloadBtn");

    if (!msg) {
      meta.classList.add("hidden");
      viewer.textContent = "Pilih salah satu pesan pada tabel untuk melihat detail payload.";
      copyBtn.disabled = true;
      return;
    }

    meta.classList.remove("hidden");
    $("#inspTopic").textContent = msg.topic;
    $("#inspTime").textContent = `${formatTime(msg.ts, true)} (${formatRelative(msg.ts)})`;
    $("#inspQos").textContent = `QoS ${msg.qos} • Retain: ${msg.retain ? "Ya" : "Tidak"}`;
    viewer.textContent = msg.payloadObj
      ? JSON.stringify(msg.payloadObj, null, 2)
      : msg.payloadText;
    copyBtn.disabled = false;
  }

  function renderCoreTopicsTable() {
    const core = getCoreTopics(state.nodeIdPattern);
    $("#coreTopicsBody").innerHTML = core
      .map(
        (t) => `
        <tr>
          <td><span class="topic-chip">${escapeHtml(t.topic)}</span></td>
          <td><span class="badge ${t.qos === 1 ? "badge-teal" : "badge-slate"} mono">QoS ${t.qos}</span></td>
          <td>${t.retain === "Ya" ? '<span class="badge badge-waspada">Ya</span>' : '<span class="muted-xs">Tidak</span>'}</td>
          <td class="muted-xs">${escapeHtml(t.desc)}</td>
        </tr>
      `
      )
      .join("");
    $("#cmdNodeLabel").textContent = (state.nodeIdPattern || "+").trim() || "+";
    $("#sidebarTopicCount").textContent = `${core.length + state.extraTopics.length} topik`;
  }

  function renderExtraTopics() {
    const list = $("#extraTopicList");
    if (!state.extraTopics.length) {
      list.innerHTML = '<li class="muted-xs">Belum ada topik tambahan.</li>';
      renderCoreTopicsTable();
      return;
    }
    list.innerHTML = state.extraTopics
      .map(
        (t, idx) => `
        <li class="topic-item">
          <div class="topic-item-left">
            <span class="topic-item-name mono">${escapeHtml(t.pattern)}</span>
            <span class="badge badge-teal mono">QoS ${t.qos}</span>
          </div>
          <button class="icon-trash" type="button" data-remove-topic="${idx}">Hapus</button>
        </li>
      `
      )
      .join("");

    renderCoreTopicsTable();

    list.querySelectorAll("[data-remove-topic]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const idx = Number(btn.getAttribute("data-remove-topic"));
        const removed = state.extraTopics.splice(idx, 1)[0];
        if (state.mqttClient && state.mqttClient.connected && removed) {
          state.mqttClient.unsubscribe(removed.pattern);
        }
        renderExtraTopics();
        showToast("Topik tambahan dihapus.");
      });
    });
  }

  function renderAll(highlightNew = false) {
    renderActiveNodeSelect();
    renderKpisAndGauge();
    renderOverviewNodes();
    renderRecentFeed(highlightNew);
    renderDevicesTable();
    renderMessagesTable(highlightNew);
    renderInspector();
    renderCharts();
  }

  // ========================================================================
  // Navigation & Controls
  // ========================================================================
  function switchView(viewName) {
    if (!VIEW_META[viewName]) return;
    state.view = viewName;

    $$(".nav-item").forEach((btn) => {
      btn.classList.toggle("active", btn.getAttribute("data-view") === viewName);
    });
    $$(".view").forEach((sec) => {
      sec.classList.toggle("active", sec.id === `view-${viewName}`);
    });

    $("#pageTitle").textContent = VIEW_META[viewName].title;
    $("#pageSubtitle").textContent = VIEW_META[viewName].subtitle;

    closeSidebar();
    if (viewName === "overview") requestAnimationFrame(renderCharts);
  }

  function openSidebar() {
    $("#sidebar").classList.add("open");
    $("#sidebarBackdrop").classList.add("open");
  }

  function closeSidebar() {
    $("#sidebar").classList.remove("open");
    $("#sidebarBackdrop").classList.remove("open");
  }

  function updateStreamButtons() {
    const btn = $("#toggleStreamBtn");
    btn.setAttribute("aria-pressed", String(!state.streaming));
    $("#streamIconPause").classList.toggle("hidden", !state.streaming);
    $("#streamIconPlay").classList.toggle("hidden", state.streaming);
    $("#streamBtnLabel").textContent = state.streaming ? "Jeda" : "Lanjutkan";
  }

  function toggleStreaming() {
    state.streaming = !state.streaming;
    updateStreamButtons();
    setConnUI(state.connState, state.connError);
    showToast(state.streaming ? "Pembaruan tampilan dilanjutkan." : "Pembaruan tampilan dijeda.");
  }

  function bindEvents() {
    $$(".nav-item").forEach((btn) =>
      btn.addEventListener("click", () => switchView(btn.getAttribute("data-view")))
    );
    $$("[data-jump-view]").forEach((btn) =>
      btn.addEventListener("click", () => switchView(btn.getAttribute("data-jump-view")))
    );

    $("#mobileMenuBtn").addEventListener("click", openSidebar);
    $("#sidebarClose").addEventListener("click", closeSidebar);
    $("#sidebarBackdrop").addEventListener("click", closeSidebar);

    $("#themeToggle").addEventListener("click", () => {
      const curr = document.documentElement.getAttribute("data-theme") || "light";
      applyTheme(curr === "dark" ? "light" : "dark");
    });

    $("#toggleStreamBtn").addEventListener("click", toggleStreaming);

    $("#activeNodeSelect").addEventListener("change", (e) => {
      state.activeNodeId = e.target.value;
      renderKpisAndGauge();
      renderOverviewNodes();
      renderCharts();
    });

    $$("[data-metric]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.metric = btn.getAttribute("data-metric");
        $$("[data-metric]").forEach((b) => b.classList.toggle("active", b === btn));
        renderTrendChart();
      });
    });

    // Trend hover tooltip
    const trendCanvas = $("#trendChart");
    trendCanvas.addEventListener("mousemove", (e) => {
      const node = getActiveNode();
      if (!node || node.history.length < 2) return;
      const rect = trendCanvas.getBoundingClientRect();
      const padL = 44;
      const padR = 16;
      const relX = e.clientX - rect.left - padL;
      const plotW = rect.width - padL - padR;
      state.hoverIndex =
        relX < 0 || relX > plotW ? null : Math.round((relX / plotW) * (node.history.length - 1));
      renderTrendChart();
    });
    trendCanvas.addEventListener("mouseleave", () => {
      state.hoverIndex = null;
      renderTrendChart();
    });

    // Device filters
    $("#deviceSearch").addEventListener("input", (e) => {
      state.deviceSearch = e.target.value;
      renderDevicesTable();
    });
    $$("[data-device-filter]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.deviceFilter = btn.getAttribute("data-device-filter");
        $$("[data-device-filter]").forEach((b) => b.classList.toggle("active", b === btn));
        renderDevicesTable();
      });
    });

    // Log filters
    $("#topicFilter").addEventListener("input", (e) => {
      state.topicFilter = e.target.value;
      renderMessagesTable(false);
    });
    $("#channelFilter").addEventListener("change", (e) => {
      state.channelFilter = e.target.value;
      renderMessagesTable(false);
    });
    $("#qosFilter").addEventListener("change", (e) => {
      state.qosFilter = e.target.value;
      renderMessagesTable(false);
    });
    $("#clearLogBtn").addEventListener("click", () => {
      state.messages = [];
      state.selectedMsgId = null;
      renderMessagesTable(false);
      renderRecentFeed(false);
      renderInspector();
      $("#navMsgCount").textContent = "0";
      showToast("Log pesan dibersihkan.");
    });

    $("#copyPayloadBtn").addEventListener("click", async () => {
      const msg = state.messages.find((m) => m.id === state.selectedMsgId);
      if (!msg) return;
      const content = msg.payloadObj ? JSON.stringify(msg.payloadObj, null, 2) : msg.payloadText;
      try {
        await navigator.clipboard.writeText(content);
        showToast("Payload disalin ke clipboard.");
      } catch {
        showToast("Gagal menyalin otomatis. Silakan salin manual.");
      }
    });

    // EMQX Form presets & actions
    $("#presetEmqxPublic").addEventListener("click", () => {
      $("#brokerUrl").value = "wss://broker.emqx.io:8084/mqtt";
      $("#brokerUser").value = "";
      $("#brokerPass").value = "";
      $("#keepAlive").value = "30";
      showToast("Preset EMQX publik dimuat.");
    });

    $("#presetEmqxCloud").addEventListener("click", () => {
      $("#brokerUrl").value = "wss://ALAMAT_DEPLOYMENT.ala.asia-southeast1.emqxsl.com:8084/mqtt";
      $("#keepAlive").value = "30";
      showToast("Isi ALAMAT_DEPLOYMENT & akun dasbor EMQX Cloud.");
    });

    $("#regenClientIdBtn").addEventListener("click", () => {
      state.clientId = generateClientId();
      $("#clientId").value = state.clientId;
      showToast("Client ID baru dibuat.");
    });

    $("#nodeIdInput").addEventListener("input", (e) => {
      state.nodeIdPattern = e.target.value.trim() || "+";
      renderCoreTopicsTable();
    });

    $("#brokerForm").addEventListener("submit", (e) => {
      e.preventDefault();
      connectToEmqx();
    });

    $("#disconnectBtn").addEventListener("click", () => {
      disconnectMqtt(false);
      showToast("Koneksi EMQX diputuskan.");
    });

    $("#useSimBtn").addEventListener("click", () => startSimulationMode(true));

    // Extra subscribe topics
    $("#addTopicForm").addEventListener("submit", (e) => {
      e.preventDefault();
      const input = $("#newTopicInput");
      const pattern = input.value.trim();
      const qos = Number($("#newTopicQos").value);
      if (!pattern) return;
      if (/\/cmd$/i.test(pattern)) {
        showToast("Topik cmd tidak diizinkan pada dashboard monitoring read-only.");
        return;
      }
      if (state.extraTopics.some((t) => t.pattern === pattern)) {
        showToast("Topik tambahan tersebut sudah terdaftar.");
        return;
      }
      state.extraTopics.push({ pattern, qos });
      if (state.mqttClient && state.mqttClient.connected) {
        state.mqttClient.subscribe(pattern, { qos });
      }
      input.value = "";
      renderExtraTopics();
      showToast(`Topik "${pattern}" ditambahkan.`);
    });

    window.addEventListener("resize", () => {
      clearTimeout(window._resizeTimer);
      window._resizeTimer = setTimeout(renderCharts, 100);
    });
  }

  function init() {
    initTheme();
    $("#clientId").value = state.clientId;
    bindEvents();
    renderExtraTopics();
    startSimulationMode(false);

    state.clockTimer = setInterval(() => {
      if (state.view === "overview") renderOverviewNodes();
      if (state.view === "devices") renderDevicesTable();
    }, 10000);
  }

  init();
})();
