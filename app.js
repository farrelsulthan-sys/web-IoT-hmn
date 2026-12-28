/* ==========================================================================
   IoT Monitor — MQTT Monitoring Dashboard (UI Simulation Mode)
   --------------------------------------------------------------------------
   Catatan arsitektur:
   Seluruh data di bawah ini berasal dari simulator lokal (MockMqttFeed).
   Untuk integrasi broker MQTT asli via WebSocket (mis. mqtt.js), ganti
   pemanggilan timer simulator dengan listener:
     client.on("message", (topic, payload) => handleIncomingMessage(...))
   ========================================================================== */

(() => {
  "use strict";

  const VIEW_META = {
    overview: {
      title: "Ringkasan Monitoring",
      subtitle: "Telemetri sensor MQTT real-time — tampilan demo (data simulasi)",
    },
    devices: {
      title: "Daftar Perangkat IoT",
      subtitle: "Pantau status koneksi, sinyal, baterai, dan pembacaan terbaru",
    },
    messages: {
      title: "Log Pesan MQTT",
      subtitle: "Aliran pesan masuk (read-only) dengan inspeksi JSON payload",
    },
    broker: {
      title: "Broker & Topik Subscribe",
      subtitle: "Pratinjau konfigurasi WebSocket (WSS) untuk integrasi tahap berikutnya",
    },
  };

  const MAX_MESSAGES = 60;
  const STREAM_INTERVAL_MS = 2600;

  // Initial simulated IoT nodes
  const initialNodes = [
    {
      id: "node-lab-01",
      name: "Node Lab 01",
      location: "Ruang Laboratorium",
      topic: "hmn/iot/lab/node-01/telemetry",
      status: "online",
      temp: 24.8,
      humidity: 56.2,
      power: 142.5,
      co2: 520,
      pressure: 1011.4,
      rssi: -54,
      battery: 92,
      firmware: "v2.1.4",
      lastSeen: Date.now() - 2000,
    },
    {
      id: "node-gudang-02",
      name: "Node Gudang 02",
      location: "Gudang Utama",
      topic: "hmn/iot/gudang/node-02/telemetry",
      status: "online",
      temp: 27.3,
      humidity: 64.5,
      power: 215.0,
      co2: 610,
      pressure: 1010.8,
      rssi: -66,
      battery: 78,
      firmware: "v2.1.4",
      lastSeen: Date.now() - 5000,
    },
    {
      id: "node-server-04",
      name: "Node Server 04",
      location: "Ruang Server",
      topic: "hmn/iot/server/node-04/telemetry",
      status: "warning",
      temp: 33.6,
      humidity: 42.1,
      power: 498.2,
      co2: 690,
      pressure: 1012.0,
      rssi: -49,
      battery: 100,
      firmware: "v2.2.0",
      lastSeen: Date.now() - 1800,
    },
    {
      id: "node-outdoor-03",
      name: "Node Outdoor 03",
      location: "Area Parkir Utara",
      topic: "hmn/iot/outdoor/node-03/telemetry",
      status: "online",
      temp: 29.4,
      humidity: 71.8,
      power: 18.6,
      co2: 435,
      pressure: 1009.9,
      rssi: -77,
      battery: 54,
      firmware: "v2.0.9",
      lastSeen: Date.now() - 6500,
    },
    {
      id: "node-panel-05",
      name: "Node Panel 05",
      location: "Panel Listrik Lantai 2",
      topic: "hmn/iot/panel/node-05/telemetry",
      status: "offline",
      temp: 26.0,
      humidity: 50.0,
      power: 0.0,
      co2: 480,
      pressure: 1011.2,
      rssi: -99,
      battery: 14,
      firmware: "v2.0.4",
      lastSeen: Date.now() - 18 * 60 * 1000,
    },
  ];

  // App state
  const state = {
    view: "overview",
    streaming: true,
    metric: "env", // env | power | co2
    range: "15m", // 15m | 1j | 6j | 24j
    deviceFilter: "all",
    deviceSearch: "",
    topicFilter: "",
    qosFilter: "all",
    selectedMsgId: null,
    totalMsgsSession: 0,
    nodes: initialNodes,
    history: [], // array of { ts, temp, humidity, power, co2 }
    throughput: [], // array of { label, count }
    messages: [], // array of { id, ts, topic, qos, retain, payloadObj, payloadStr, size, isNew }
    topics: [
      { pattern: "hmn/iot/+/+/telemetry", qos: 1 },
      { pattern: "hmn/iot/server/#", qos: 1 },
      { pattern: "hmn/iot/status/online", qos: 0 },
      { pattern: "hmn/iot/alerts/#", qos: 2 },
    ],
    brokerUrl: "wss://broker.hivemq.com:8884/mqtt",
    timerId: null,
    clockId: null,
    hoverIndex: null,
    msgCounter: 1,
    currentBucketCount: 0,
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
    const d = new Date(ts);
    return d.toLocaleTimeString("id-ID", {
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
    const diffHour = Math.floor(diffMin / 60);
    return `${diffHour} jam lalu`;
  }

  function showToast(message) {
    const toast = $("#toast");
    toast.textContent = message;
    toast.classList.remove("hidden");
    clearTimeout(showToast._timer);
    showToast._timer = setTimeout(() => {
      toast.classList.add("hidden");
    }, 2600);
  }

  // Theme management
  function initTheme() {
    const saved = localStorage.getItem("iot-monitor-theme");
    const theme = saved === "dark" ? "dark" : "light";
    applyTheme(theme);
  }

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    const isDark = theme === "dark";
    $("#iconMoon").classList.toggle("hidden", isDark);
    $("#iconSun").classList.toggle("hidden", !isDark);
    localStorage.setItem("iot-monitor-theme", theme);
    renderCharts();
  }

  function getCssVar(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  // Seed historical data based on selected range
  function seedHistory(rangeKey) {
    const config = {
      "15m": { points: 24, stepMs: 37500 },
      "1j": { points: 24, stepMs: 150000 },
      "6j": { points: 24, stepMs: 900000 },
      "24j": { points: 24, stepMs: 3600000 },
    }[rangeKey];

    const now = Date.now();
    const list = [];
    let temp = 27.6;
    let hum = 58.0;
    let power = 210.0;
    let co2 = 540;

    for (let i = config.points - 1; i >= 0; i--) {
      const wave = Math.sin((config.points - i) * 0.42);
      temp = clamp(temp + rand(0.45) + wave * 0.12, 23.0, 34.5);
      hum = clamp(hum + rand(1.4) - wave * 0.35, 38.0, 78.0);
      power = clamp(power + rand(14) + wave * 6, 130, 320);
      co2 = clamp(co2 + rand(22) + wave * 9, 410, 820);

      list.push({
        ts: now - i * config.stepMs,
        temp: Number(temp.toFixed(1)),
        humidity: Number(hum.toFixed(1)),
        power: Number(power.toFixed(1)),
        co2: Math.round(co2),
      });
    }

    state.history = list;
  }

  function seedThroughput() {
    const now = Date.now();
    const bars = [];
    for (let i = 11; i >= 0; i--) {
      const ts = now - i * 60000;
      bars.push({
        label: formatTime(ts, false),
        count: Math.floor(14 + Math.random() * 20),
      });
    }
    state.throughput = bars;
  }

  function computeAverages() {
    const active = state.nodes.filter((n) => n.status !== "offline");
    if (!active.length) {
      return { temp: 0, humidity: 0, power: 0, co2: 0 };
    }
    const sum = active.reduce(
      (acc, n) => ({
        temp: acc.temp + n.temp,
        humidity: acc.humidity + n.humidity,
        power: acc.power + n.power,
        co2: acc.co2 + n.co2,
      }),
      { temp: 0, humidity: 0, power: 0, co2: 0 }
    );
    return {
      temp: Number((sum.temp / active.length).toFixed(1)),
      humidity: Number((sum.humidity / active.length).toFixed(1)),
      power: Number((sum.power / active.length).toFixed(1)),
      co2: Math.round(sum.co2 / active.length),
    };
  }

  function pushIncomingMessage(node, isNew = true) {
    const payloadObj = {
      device_id: node.id,
      location: node.location,
      temperature_c: node.temp,
      humidity_pct: node.humidity,
      power_w: node.power,
      co2_ppm: node.co2,
      pressure_hpa: node.pressure,
      rssi_dbm: node.rssi,
      battery_pct: node.battery,
      status: node.status,
      timestamp: new Date(node.lastSeen).toISOString(),
    };

    const payloadStr = JSON.stringify(payloadObj);
    const size = new TextEncoder().encode(payloadStr).length;
    const qos = node.status === "warning" ? 2 : Math.random() > 0.35 ? 1 : 0;

    const msg = {
      id: `msg-${state.msgCounter++}`,
      ts: node.lastSeen,
      topic: node.topic,
      qos,
      retain: Math.random() > 0.85,
      payloadObj,
      payloadStr,
      size,
      isNew,
    };

    state.messages.unshift(msg);
    if (state.messages.length > MAX_MESSAGES) {
      state.messages.pop();
    }
    state.totalMsgsSession += 1;
    state.currentBucketCount += 1;

    if (state.throughput.length > 0) {
      const last = state.throughput[state.throughput.length - 1];
      last.count = Math.max(last.count + 1, state.currentBucketCount);
    }
  }

  function seedMessages() {
    const activeNodes = state.nodes.filter((n) => n.status !== "offline");
    for (let i = 0; i < 8; i++) {
      const node = activeNodes[i % activeNodes.length];
      const fakeCopy = {
        ...node,
        lastSeen: Date.now() - (8 - i) * 3200,
      };
      pushIncomingMessage(fakeCopy, false);
    }
  }

  // Simulated MQTT Broker Tick
  function simulateMqttTick() {
    if (!state.streaming) return;

    const activeNodes = state.nodes.filter((n) => n.status !== "offline");
    // Update 1-2 nodes per tick like real asynchronous MQTT telemetry
    const countToUpdate = Math.random() > 0.45 ? 2 : 1;
    const shuffled = [...activeNodes].sort(() => Math.random() - 0.5).slice(0, countToUpdate);

    shuffled.forEach((node) => {
      node.temp = Number(clamp(node.temp + rand(0.45), 21.0, 36.2).toFixed(1));
      node.humidity = Number(clamp(node.humidity + rand(1.1), 35.0, 82.0).toFixed(1));
      node.power = Number(clamp(node.power + rand(9.5), 10.0, 560.0).toFixed(1));
      node.co2 = Math.round(clamp(node.co2 + rand(18), 390, 960));
      node.pressure = Number(clamp(node.pressure + rand(0.3), 1005.0, 1018.0).toFixed(1));
      node.rssi = Math.round(clamp(node.rssi + rand(2.5), -88, -42));
      node.lastSeen = Date.now();

      // Update status threshold example for server room
      if (node.id === "node-server-04") {
        node.status = node.temp >= 32.0 ? "warning" : "online";
      } else {
        node.status = node.temp >= 33.5 ? "warning" : "online";
      }

      pushIncomingMessage(node, true);
    });

    const avg = computeAverages();
    state.history.push({
      ts: Date.now(),
      ...avg,
    });
    if (state.history.length > 24) {
      state.history.shift();
    }

    // Occasionally roll throughput bucket
    if (state.currentBucketCount >= 18) {
      state.throughput.push({
        label: formatTime(Date.now(), false),
        count: Math.floor(8 + Math.random() * 8),
      });
      if (state.throughput.length > 12) {
        state.throughput.shift();
      }
      state.currentBucketCount = 0;
    }

    renderAll(true);
  }

  // ========================================================================
  // Canvas Chart Rendering (HiDPI crisp, zero external dependencies)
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
    if (!canvas || values.length < 2) return;
    const prep = prepareCanvas(canvas);
    if (!prep) return;
    const { ctx, w, h } = prep;
    ctx.clearRect(0, 0, w, h);

    const min = Math.min(...values);
    const max = Math.max(...values);
    const span = max - min || 1;
    const pad = 3;

    const coords = values.map((v, i) => ({
      x: (i / (values.length - 1)) * w,
      y: h - pad - ((v - min) / span) * (h - pad * 2),
    }));

    // Fill area
    ctx.beginPath();
    ctx.moveTo(coords[0].x, h);
    coords.forEach((p) => ctx.lineTo(p.x, p.y));
    ctx.lineTo(coords[coords.length - 1].x, h);
    ctx.closePath();
    ctx.fillStyle = hexToRgba(color, 0.14);
    ctx.fill();

    // Line
    ctx.beginPath();
    coords.forEach((p, i) => {
      if (i === 0) ctx.moveTo(p.x, p.y);
      else ctx.lineTo(p.x, p.y);
    });
    ctx.strokeStyle = color;
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.lineCap = "round";
    ctx.stroke();
  }

  function hexToRgba(hex, alpha) {
    const clean = hex.replace("#", "");
    if (clean.length !== 6) return `rgba(13, 148, 136, ${alpha})`;
    const r = parseInt(clean.slice(0, 2), 16);
    const g = parseInt(clean.slice(2, 4), 16);
    const b = parseInt(clean.slice(4, 6), 16);
    return `rgba(${r}, ${g}, ${b}, ${alpha})`;
  }

  function getTrendSeries() {
    if (state.metric === "env") {
      return [
        {
          key: "temp",
          label: "Suhu (°C)",
          color: getCssVar("--chart-temp"),
          unit: "°C",
          values: state.history.map((d) => d.temp),
        },
        {
          key: "humidity",
          label: "Kelembapan (%RH)",
          color: getCssVar("--chart-hum"),
          unit: "%",
          values: state.history.map((d) => d.humidity),
        },
      ];
    }
    if (state.metric === "power") {
      return [
        {
          key: "power",
          label: "Daya Listrik (W)",
          color: getCssVar("--chart-power"),
          unit: "W",
          values: state.history.map((d) => d.power),
        },
      ];
    }
    return [
      {
        key: "co2",
        label: "Kualitas Udara CO₂ (ppm)",
        color: getCssVar("--chart-co2"),
        unit: "ppm",
        values: state.history.map((d) => d.co2),
      },
    ];
  }

  function renderTrendChart() {
    const canvas = $("#trendChart");
    if (!canvas) return;
    const prep = prepareCanvas(canvas);
    if (!prep || state.history.length < 2) return;
    const { ctx, w, h } = prep;

    const series = getTrendSeries();
    const gridColor = getCssVar("--chart-grid");
    const axisColor = getCssVar("--chart-axis");

    // Legend
    const legendEl = $("#trendLegend");
    legendEl.innerHTML = series
      .map(
        (s) =>
          `<span class="legend-item"><span class="legend-swatch" style="background:${s.color}"></span>${escapeHtml(
            s.label
          )}</span>`
      )
      .join("");

    const subtitleMap = {
      env: "Suhu (°C) & Kelembapan (%RH) rata-rata node aktif",
      power: "Konsumsi daya listrik (W) rata-rata node aktif",
      co2: "Konsentrasi CO₂ (ppm) rata-rata node aktif",
    };
    $("#trendSubtitle").textContent = subtitleMap[state.metric];

    const padL = 46;
    const padR = 16;
    const padT = 16;
    const padB = 30;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    const allVals = series.flatMap((s) => s.values);
    const rawMin = Math.min(...allVals);
    const rawMax = Math.max(...allVals);
    const margin = (rawMax - rawMin || 10) * 0.14;
    const yMin = Math.floor(Math.max(0, rawMin - margin));
    const yMax = Math.ceil(rawMax + margin);
    const ySpan = yMax - yMin || 1;

    const xAt = (i) => padL + (i / (state.history.length - 1)) * plotW;
    const yAt = (v) => padT + plotH - ((v - yMin) / ySpan) * plotH;

    ctx.clearRect(0, 0, w, h);

    // Grid & Y labels
    const yTicks = 4;
    ctx.font = '11px "JetBrains Mono", monospace';
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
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
      ctx.fillText(Math.round(val).toString(), padL - 8, y);
    }

    // X labels
    ctx.textAlign = "center";
    ctx.textBaseline = "top";
    const xStep = Math.max(1, Math.floor(state.history.length / 5));
    for (let i = 0; i < state.history.length; i += xStep) {
      const x = xAt(i);
      ctx.fillStyle = axisColor;
      ctx.fillText(formatTime(state.history[i].ts, false), x, padT + plotH + 10);
    }

    // Draw series
    series.forEach((s) => {
      const coords = s.values.map((v, i) => ({ x: xAt(i), y: yAt(v) }));

      // Gradient fill
      const grad = ctx.createLinearGradient(0, padT, 0, padT + plotH);
      grad.addColorStop(0, hexToRgba(s.color, 0.2));
      grad.addColorStop(1, hexToRgba(s.color, 0.01));

      ctx.beginPath();
      ctx.moveTo(coords[0].x, padT + plotH);
      coords.forEach((p, idx) => {
        if (idx === 0) ctx.lineTo(p.x, p.y);
        else {
          const prev = coords[idx - 1];
          const cx = (prev.x + p.x) / 2;
          ctx.bezierCurveTo(cx, prev.y, cx, p.y, p.x, p.y);
        }
      });
      ctx.lineTo(coords[coords.length - 1].x, padT + plotH);
      ctx.closePath();
      ctx.fillStyle = grad;
      ctx.fill();

      // Line stroke
      ctx.beginPath();
      coords.forEach((p, idx) => {
        if (idx === 0) ctx.moveTo(p.x, p.y);
        else {
          const prev = coords[idx - 1];
          const cx = (prev.x + p.x) / 2;
          ctx.bezierCurveTo(cx, prev.y, cx, p.y, p.x, p.y);
        }
      });
      ctx.strokeStyle = s.color;
      ctx.lineWidth = 2.4;
      ctx.stroke();

      // Last point dot
      const last = coords[coords.length - 1];
      ctx.beginPath();
      ctx.arc(last.x, last.y, 4, 0, Math.PI * 2);
      ctx.fillStyle = s.color;
      ctx.fill();
      ctx.lineWidth = 2;
      ctx.strokeStyle = getCssVar("--surface");
      ctx.stroke();
    });

    // Hover crosshair & dots
    if (state.hoverIndex !== null && state.hoverIndex >= 0 && state.hoverIndex < state.history.length) {
      const idx = state.hoverIndex;
      const hx = xAt(idx);
      ctx.beginPath();
      ctx.setLineDash([4, 4]);
      ctx.moveTo(hx, padT);
      ctx.lineTo(hx, padT + plotH);
      ctx.strokeStyle = getCssVar("--border-strong");
      ctx.lineWidth = 1.2;
      ctx.stroke();
      ctx.setLineDash([]);

      series.forEach((s) => {
        const hy = yAt(s.values[idx]);
        ctx.beginPath();
        ctx.arc(hx, hy, 5, 0, Math.PI * 2);
        ctx.fillStyle = s.color;
        ctx.fill();
        ctx.lineWidth = 2;
        ctx.strokeStyle = getCssVar("--surface");
        ctx.stroke();
      });

      const tooltip = $("#trendTooltip");
      const point = state.history[idx];
      tooltip.innerHTML = `
        <div class="tooltip-time">${escapeHtml(formatTime(point.ts, true))}</div>
        ${series
          .map(
            (s) =>
              `<div class="tooltip-row">
                <span class="tooltip-name">
                  <span class="legend-swatch" style="background:${s.color}"></span>
                  ${escapeHtml(s.key === "temp" ? "Suhu" : s.key === "humidity" ? "RH" : s.key === "power" ? "Daya" : "CO₂")}
                </span>
                <strong class="mono">${s.values[idx]} ${s.unit}</strong>
              </div>`
          )
          .join("")}
      `;
      tooltip.classList.remove("hidden");
      const leftPos = hx + 16 + 160 > w ? hx - 165 : hx + 14;
      tooltip.style.left = `${Math.max(8, leftPos)}px`;
      tooltip.style.top = "14px";
    } else {
      $("#trendTooltip").classList.add("hidden");
    }
  }

  function renderThroughputChart() {
    const canvas = $("#throughputChart");
    if (!canvas) return;
    const prep = prepareCanvas(canvas);
    if (!prep || !state.throughput.length) return;
    const { ctx, w, h } = prep;

    const accent = getCssVar("--accent");
    const gridColor = getCssVar("--chart-grid");
    const axisColor = getCssVar("--chart-axis");

    const padL = 28;
    const padR = 8;
    const padT = 10;
    const padB = 24;
    const plotW = w - padL - padR;
    const plotH = h - padT - padB;

    const maxVal = Math.max(20, ...state.throughput.map((b) => b.count));
    const step = plotW / state.throughput.length;
    const barW = Math.min(20, step * 0.62);

    ctx.clearRect(0, 0, w, h);

    // Subtle horizontal grid
    ctx.strokeStyle = gridColor;
    ctx.lineWidth = 1;
    for (let i = 0; i <= 2; i++) {
      const y = padT + (i / 2) * plotH;
      ctx.beginPath();
      ctx.moveTo(padL, y);
      ctx.lineTo(w - padR, y);
      ctx.stroke();

      ctx.fillStyle = axisColor;
      ctx.font = '10px "JetBrains Mono", monospace';
      ctx.textAlign = "right";
      ctx.textBaseline = "middle";
      const val = Math.round(maxVal * (1 - i / 2));
      ctx.fillText(String(val), padL - 6, y);
    }

    state.throughput.forEach((b, i) => {
      const bh = (b.count / maxVal) * plotH;
      const x = padL + i * step + (step - barW) / 2;
      const y = padT + plotH - bh;
      const r = Math.min(4, barW / 2, bh / 2);

      ctx.fillStyle = i === state.throughput.length - 1 ? accent : hexToRgba(accent, 0.42);
      ctx.beginPath();
      ctx.moveTo(x, padT + plotH);
      ctx.lineTo(x, y + r);
      ctx.quadraticCurveTo(x, y, x + r, y);
      ctx.lineTo(x + barW - r, y);
      ctx.quadraticCurveTo(x + barW, y, x + barW, y + r);
      ctx.lineTo(x + barW, padT + plotH);
      ctx.closePath();
      ctx.fill();

      if (i % 3 === 0 || i === state.throughput.length - 1) {
        ctx.fillStyle = axisColor;
        ctx.font = '10px "JetBrains Mono", monospace';
        ctx.textAlign = "center";
        ctx.textBaseline = "top";
        ctx.fillText(b.label, x + barW / 2, padT + plotH + 7);
      }
    });
  }

  function renderCharts() {
    if (state.view !== "overview") return;
    renderTrendChart();
    renderThroughputChart();
    const recentHist = state.history.slice(-14);
    drawSparkline(
      "sparkTemp",
      recentHist.map((d) => d.temp),
      getCssVar("--chart-temp")
    );
    drawSparkline(
      "sparkHumidity",
      recentHist.map((d) => d.humidity),
      getCssVar("--chart-hum")
    );
    drawSparkline(
      "sparkPower",
      recentHist.map((d) => d.power),
      getCssVar("--chart-power")
    );
  }

  // ========================================================================
  // UI Rendering
  // ========================================================================

  function statusBadge(status) {
    if (status === "online") {
      return '<span class="badge badge-green"><span class="badge-dot"></span>Online</span>';
    }
    if (status === "warning") {
      return '<span class="badge badge-amber"><span class="badge-dot"></span>Peringatan</span>';
    }
    return '<span class="badge badge-red"><span class="badge-dot"></span>Offline</span>';
  }

  function signalBars(rssi, status) {
    if (status === "offline") {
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

  function batteryCell(pct) {
    const cls = pct <= 20 ? "low" : pct <= 45 ? "mid" : "";
    return `
      <div class="battery-bar">
        <div class="battery-track"><div class="battery-fill ${cls}" style="width:${clamp(pct, 0, 100)}%"></div></div>
        <span class="mono">${pct}%</span>
      </div>
    `;
  }

  function renderKpis() {
    const avg = computeAverages();
    const prev = state.history.length >= 2 ? state.history[state.history.length - 2] : avg;

    const tempDiff = (avg.temp - prev.temp).toFixed(1);
    const humDiff = (avg.humidity - prev.humidity).toFixed(1);
    const powDiff = (avg.power - prev.power).toFixed(1);

    $("#kpiTemp").textContent = avg.temp.toFixed(1);
    $("#kpiHumidity").textContent = avg.humidity.toFixed(1);
    $("#kpiPower").textContent = avg.power.toFixed(0);

    setDelta("#kpiTempDelta", tempDiff, "°C", true);
    setDelta("#kpiHumidityDelta", humDiff, "%", false);
    setDelta("#kpiPowerDelta", powDiff, "W", true);

    const onlineCount = state.nodes.filter((n) => n.status !== "offline").length;
    const warnCount = state.nodes.filter((n) => n.status === "warning").length;
    const offCount = state.nodes.length - onlineCount;

    $("#kpiNodesOnline").textContent = `${onlineCount}/${state.nodes.length}`;
    const noteEl = $("#kpiNodesNote");
    if (warnCount > 0) {
      noteEl.className = "delta warn";
      noteEl.textContent = `${warnCount} peringatan • ${offCount} offline`;
    } else if (offCount > 0) {
      noteEl.className = "delta neutral";
      noteEl.textContent = `${offCount} node offline`;
    } else {
      noteEl.className = "delta ok";
      noteEl.textContent = "Semua node normal";
    }

    const latestRate = state.throughput.length ? state.throughput[state.throughput.length - 1].count : 0;
    $("#kpiThroughput").textContent = `${latestRate} msg/mnt`;
    $("#msgRateBadge").textContent = `${latestRate}/mnt`;
    $("#statTotalMsgs").textContent = state.totalMsgsSession.toLocaleString("id-ID");
    $("#statLastUpdate").textContent = formatTime(Date.now(), true);
    $("#navMsgCount").textContent = String(state.messages.length);
    $("#navDeviceCount").textContent = String(state.nodes.length);
  }

  function setDelta(selector, diffStr, unit, upIsWarm) {
    const el = $(selector);
    const val = parseFloat(diffStr);
    if (Math.abs(val) < 0.05) {
      el.className = "delta neutral";
      el.textContent = `0.0 ${unit}`;
    } else if (val > 0) {
      el.className = upIsWarm ? "delta up" : "delta down";
      el.textContent = `+${diffStr} ${unit}`;
    } else {
      el.className = upIsWarm ? "delta ok" : "delta neutral";
      el.textContent = `${diffStr} ${unit}`;
    }
  }

  function renderOverviewNodes() {
    const grid = $("#overviewNodeGrid");
    grid.innerHTML = state.nodes
      .map(
        (node) => `
        <article class="node-tile">
          <div class="node-tile-head">
            <div>
              <div class="node-name">${escapeHtml(node.name)}</div>
              <div class="node-loc">${escapeHtml(node.location)}</div>
            </div>
            ${statusBadge(node.status)}
          </div>
          <div class="node-metrics">
            <div class="node-metric-item">
              <span>Suhu</span>
              <strong class="mono">${node.status === "offline" ? "--" : `${node.temp} °C`}</strong>
            </div>
            <div class="node-metric-item">
              <span>Kelembapan</span>
              <strong class="mono">${node.status === "offline" ? "--" : `${node.humidity}%`}</strong>
            </div>
            <div class="node-metric-item">
              <span>Daya</span>
              <strong class="mono">${node.status === "offline" ? "--" : `${node.power} W`}</strong>
            </div>
            <div class="node-metric-item">
              <span>CO₂</span>
              <strong class="mono">${node.status === "offline" ? "--" : `${node.co2} ppm`}</strong>
            </div>
          </div>
          <div class="node-tile-foot">
            <span class="mono">${node.status === "offline" ? "No signal" : `${node.rssi} dBm`}</span>
            <span>${formatRelative(node.lastSeen)}</span>
          </div>
        </article>
      `
      )
      .join("");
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
          <div class="feed-payload mono">${escapeHtml(m.payloadStr)}</div>
        </div>
      `
      )
      .join("");

    // Clear flash flag after render
    items.forEach((m) => {
      m.isNew = false;
    });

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
    const filtered = state.nodes.filter((n) => {
      const matchStatus = state.deviceFilter === "all" || n.status === state.deviceFilter;
      const matchQuery =
        !q ||
        n.name.toLowerCase().includes(q) ||
        n.location.toLowerCase().includes(q) ||
        n.id.toLowerCase().includes(q) ||
        n.topic.toLowerCase().includes(q);
      return matchStatus && matchQuery;
    });

    const tbody = $("#devicesTableBody");
    if (!filtered.length) {
      tbody.innerHTML =
        '<tr><td colspan="9" class="empty-state">Tidak ada perangkat yang sesuai dengan filter.</td></tr>';
      return;
    }

    tbody.innerHTML = filtered
      .map(
        (n) => `
        <tr>
          <td>
            <div class="device-cell-title">${escapeHtml(n.name)}</div>
            <div class="device-cell-sub">${escapeHtml(n.location)} • <span class="mono">${escapeHtml(n.firmware)}</span></div>
          </td>
          <td>${statusBadge(n.status)}</td>
          <td><span class="topic-chip">${escapeHtml(n.topic)}</span></td>
          <td class="mono">${n.status === "offline" ? "--" : `${n.temp} °C`}</td>
          <td class="mono">${n.status === "offline" ? "--" : `${n.humidity}%`}</td>
          <td class="mono">${n.status === "offline" ? "--" : `${n.power} W / ${n.co2} ppm`}</td>
          <td>${signalBars(n.rssi, n.status)}</td>
          <td>${batteryCell(n.battery)}</td>
          <td class="muted-xs">${formatRelative(n.lastSeen)}</td>
        </tr>
      `
      )
      .join("");
  }

  function renderMessagesTable(highlightNew = false) {
    const q = state.topicFilter.trim().toLowerCase();
    const filtered = state.messages.filter((m) => {
      const matchQos = state.qosFilter === "all" || String(m.qos) === state.qosFilter;
      const matchQ =
        !q ||
        m.topic.toLowerCase().includes(q) ||
        m.payloadStr.toLowerCase().includes(q);
      return matchQos && matchQ;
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
        const qosClass = m.qos === 2 ? "badge-amber" : m.qos === 1 ? "badge-teal" : "badge-slate";
        return `
          <tr class="${selected} ${flash}" data-msg-id="${escapeHtml(m.id)}">
            <td class="mono">${formatTime(m.ts, true)}</td>
            <td><span class="topic-chip">${escapeHtml(m.topic)}</span></td>
            <td><span class="badge ${qosClass} mono">QoS ${m.qos}</span></td>
            <td class="payload-cell mono">${escapeHtml(m.payloadStr)}</td>
            <td class="mono muted-xs">${m.size} B</td>
          </tr>
        `;
      })
      .join("");

    filtered.forEach((m) => {
      m.isNew = false;
    });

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
      viewer.textContent = "Pilih salah satu pesan pada tabel untuk melihat detail JSON payload.";
      copyBtn.disabled = true;
      return;
    }

    meta.classList.remove("hidden");
    $("#inspTopic").textContent = msg.topic;
    $("#inspTime").textContent = `${formatTime(msg.ts, true)} (${formatRelative(msg.ts)})`;
    $("#inspQos").textContent = `QoS ${msg.qos} • Retain: ${msg.retain ? "Ya" : "Tidak"}`;
    viewer.textContent = JSON.stringify(msg.payloadObj, null, 2);
    copyBtn.disabled = false;
  }

  function renderTopics() {
    const list = $("#topicList");
    if (!state.topics.length) {
      list.innerHTML = '<li class="empty-state">Belum ada topik subscribe.</li>';
      $("#sidebarTopicCount").textContent = "0 topik";
      return;
    }
    list.innerHTML = state.topics
      .map(
        (t, idx) => `
        <li class="topic-item">
          <div class="topic-item-left">
            <span class="topic-item-name mono">${escapeHtml(t.pattern)}</span>
            <span class="badge badge-teal mono">QoS ${t.qos}</span>
          </div>
          <button class="icon-trash" type="button" data-remove-topic="${idx}" aria-label="Hapus topik ${escapeHtml(
            t.pattern
          )}">Hapus</button>
        </li>
      `
      )
      .join("");

    $("#sidebarTopicCount").textContent = `${state.topics.length} topik`;

    list.querySelectorAll("[data-remove-topic]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const idx = Number(btn.getAttribute("data-remove-topic"));
        state.topics.splice(idx, 1);
        renderTopics();
        showToast("Topik dihapus dari pratinjau subscribe.");
      });
    });
  }

  function renderAll(highlightNew = false) {
    renderKpis();
    renderOverviewNodes();
    renderRecentFeed(highlightNew);
    renderDevicesTable();
    renderMessagesTable(highlightNew);
    renderInspector();
    renderTopics();
    renderCharts();
  }

  // View switching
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

    // Close mobile sidebar
    closeSidebar();

    if (viewName === "overview") {
      requestAnimationFrame(renderCharts);
    }
  }

  function openSidebar() {
    $("#sidebar").classList.add("open");
    $("#sidebarBackdrop").classList.add("open");
  }

  function closeSidebar() {
    $("#sidebar").classList.remove("open");
    $("#sidebarBackdrop").classList.remove("open");
  }

  function toggleStreaming() {
    state.streaming = !state.streaming;
    const btn = $("#toggleStreamBtn");
    const pill = $("#connPill");
    const dot = $("#connDot");
    const sideDot = $("#sidebarDot");

    btn.setAttribute("aria-pressed", String(!state.streaming));
    $("#streamIconPause").classList.toggle("hidden", !state.streaming);
    $("#streamIconPlay").classList.toggle("hidden", state.streaming);
    $("#streamBtnLabel").textContent = state.streaming ? "Jeda" : "Lanjutkan";

    pill.classList.toggle("paused", !state.streaming);
    dot.classList.toggle("paused", !state.streaming);
    dot.classList.toggle("pulse", state.streaming);
    sideDot.classList.toggle("paused", !state.streaming);
    sideDot.classList.toggle("pulse", state.streaming);
    $("#connLabel").textContent = state.streaming ? "Simulasi Aktif" : "Dijeda";

    showToast(state.streaming ? "Stream simulasi dilanjutkan." : "Stream simulasi dijeda.");
  }

  // Event Binding
  function bindEvents() {
    // Nav items
    $$(".nav-item").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.getAttribute("data-view")));
    });

    // Jump buttons
    $$("[data-jump-view]").forEach((btn) => {
      btn.addEventListener("click", () => switchView(btn.getAttribute("data-jump-view")));
    });

    // Mobile drawer
    $("#mobileMenuBtn").addEventListener("click", openSidebar);
    $("#sidebarClose").addEventListener("click", closeSidebar);
    $("#sidebarBackdrop").addEventListener("click", closeSidebar);

    // Theme toggle
    $("#themeToggle").addEventListener("click", () => {
      const current = document.documentElement.getAttribute("data-theme") || "light";
      applyTheme(current === "dark" ? "light" : "dark");
    });

    // Pause / resume stream
    $("#toggleStreamBtn").addEventListener("click", toggleStreaming);

    // Metric segmented buttons
    $$("[data-metric]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.metric = btn.getAttribute("data-metric");
        $$("[data-metric]").forEach((b) => b.classList.toggle("active", b === btn));
        renderTrendChart();
      });
    });

    // Range segmented buttons
    $$("[data-range]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.range = btn.getAttribute("data-range");
        $$("[data-range]").forEach((b) => b.classList.toggle("active", b === btn));
        seedHistory(state.range);
        renderCharts();
        showToast(`Rentang grafik diubah ke ${btn.textContent}.`);
      });
    });

    // Trend chart hover tooltip
    const trendCanvas = $("#trendChart");
    trendCanvas.addEventListener("mousemove", (e) => {
      const rect = trendCanvas.getBoundingClientRect();
      const padL = 46;
      const padR = 16;
      const plotW = rect.width - padL - padR;
      const relX = e.clientX - rect.left - padL;
      if (relX < 0 || relX > plotW) {
        state.hoverIndex = null;
      } else {
        const ratio = relX / plotW;
        state.hoverIndex = Math.round(ratio * (state.history.length - 1));
      }
      renderTrendChart();
    });

    trendCanvas.addEventListener("mouseleave", () => {
      state.hoverIndex = null;
      renderTrendChart();
    });

    // Devices search & filter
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

    // Messages filters
    $("#topicFilter").addEventListener("input", (e) => {
      state.topicFilter = e.target.value;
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
      const formatted = JSON.stringify(msg.payloadObj, null, 2);
      try {
        await navigator.clipboard.writeText(formatted);
        showToast("JSON payload disalin ke clipboard.");
      } catch {
        showToast("Gagal menyalin otomatis. Silakan salin manual.");
      }
    });

    // Broker config form (preview only)
    $("#brokerForm").addEventListener("submit", (e) => {
      e.preventDefault();
      const rawUrl = $("#brokerUrl").value.trim();
      if (!rawUrl) {
        showToast("Masukkan URL WebSocket broker terlebih dahulu.");
        return;
      }
      state.brokerUrl = rawUrl;
      const displayHost = rawUrl.replace(/^wss?:\/\//i, "").replace(/\/.*$/, "");
      $("#sidebarBrokerHost").textContent = displayHost || rawUrl;
      showToast("Pratinjau konfigurasi broker diperbarui (belum tersambung ke WSS).");
    });

    // Add topic preview
    $("#addTopicForm").addEventListener("submit", (e) => {
      e.preventDefault();
      const input = $("#newTopicInput");
      const pattern = input.value.trim();
      const qos = Number($("#newTopicQos").value);
      if (!pattern) return;
      if (state.topics.some((t) => t.pattern === pattern)) {
        showToast("Topik tersebut sudah ada di daftar subscribe.");
        return;
      }
      state.topics.push({ pattern, qos });
      input.value = "";
      renderTopics();
      showToast(`Topik "${pattern}" ditambahkan (mode simulasi).`);
    });

    // Re-render charts on resize
    window.addEventListener("resize", () => {
      clearTimeout(window._resizeTimer);
      window._resizeTimer = setTimeout(renderCharts, 100);
    });
  }

  // Initialization
  function init() {
    initTheme();
    seedHistory(state.range);
    seedThroughput();
    seedMessages();
    if (state.messages.length) {
      state.selectedMsgId = state.messages[0].id;
    }

    bindEvents();
    renderAll(false);

    // Start local MQTT simulation loop
    state.timerId = setInterval(simulateMqttTick, STREAM_INTERVAL_MS);

    // Update relative timestamps softly
    state.clockId = setInterval(() => {
      if (state.view === "overview") renderOverviewNodes();
      if (state.view === "devices") renderDevicesTable();
    }, 10000);
  }

  init();
})();
