"use strict";

/**
 * Vercel Serverless Function: GET /api/mqtt-config
 *
 * Menyuplai konfigurasi broker EMQX WebSocket (read-only) dari Environment
 * Variables Vercel ke dashboard browser agar alamat broker dan kredensial
 * akun dasbor tidak perlu di-hardcode di repository GitHub.
 *
 * PENTING (sesuai EMQX.md):
 * Gunakan akun EMQX khusus dasbor yang hanya memiliki izin SUBSCRIBE
 * (read-only) pada:
 *   - siagabanjir/<NODE_ID>/data    (QoS 0)
 *   - siagabanjir/<NODE_ID>/status  (QoS 1)
 *   - siagabanjir/<NODE_ID>/online  (QoS 1)
 * JANGAN beri akun ini izin publish ke topik cmd.
 */

function parseAllowedOrigins(raw) {
  if (!raw || typeof raw !== "string") return [];
  return raw
    .split(",")
    .map((s) => s.trim().replace(/\/+$/, ""))
    .filter(Boolean);
}

function buildTopics(nodeIdPattern) {
  const clean = (nodeIdPattern || "+").trim() || "+";
  return [
    { topic: `siagabanjir/${clean}/data`, qos: 0, retain: false },
    { topic: `siagabanjir/${clean}/status`, qos: 1, retain: true },
    { topic: `siagabanjir/${clean}/online`, qos: 1, retain: true },
  ];
}

function sanitizeNodePattern(raw) {
  const cleaned = String(raw || "+").trim();
  if (!cleaned || cleaned.includes("/cmd") || cleaned.includes(" ")) {
    return "+";
  }
  return cleaned;
}

module.exports = function handler(req, res) {
  res.setHeader("Cache-Control", "no-store, no-cache, must-revalidate, private");
  res.setHeader("Pragma", "no-cache");
  res.setHeader("X-Content-Type-Options", "nosniff");

  if (req.method !== "GET") {
    res.setHeader("Allow", "GET");
    return res.status(405).json({ error: "Method tidak diizinkan. Gunakan GET." });
  }

  // Batasi Origin opsional jika EMQX_ALLOWED_ORIGINS diisi di Vercel
  const allowedOrigins = parseAllowedOrigins(process.env.EMQX_ALLOWED_ORIGINS);
  const reqOrigin =
    req.headers && req.headers.origin ? String(req.headers.origin).replace(/\/+$/, "") : "";
  if (allowedOrigins.length > 0 && reqOrigin && !allowedOrigins.includes(reqOrigin)) {
    return res.status(403).json({ error: "Origin tidak diizinkan." });
  }

  const wssUrl = (process.env.EMQX_WSS_URL || "").trim();
  const username = (process.env.EMQX_USERNAME || "").trim();
  const password = process.env.EMQX_PASSWORD || "";
  const nodeIdPattern = sanitizeNodePattern(process.env.EMQX_NODE_ID);
  const keepAliveRaw = Number(process.env.EMQX_KEEP_ALIVE || 30);
  const keepAlive = Number.isFinite(keepAliveRaw)
    ? Math.min(600, Math.max(10, Math.round(keepAliveRaw)))
    : 30;

  if (!wssUrl) {
    return res.status(200).json({
      configured: false,
      source: "vercel-env",
      nodeIdPattern,
      keepAlive,
      topics: buildTopics(nodeIdPattern),
      message: "Environment variable EMQX_WSS_URL belum diisi di Vercel.",
    });
  }

  if (!/^wss?:\/\//i.test(wssUrl)) {
    return res.status(500).json({
      configured: false,
      source: "vercel-env",
      error:
        "EMQX_WSS_URL harus diawali wss:// atau ws:// (contoh: wss://xxxx.ala.asia-southeast1.emqxsl.com:8084/mqtt), bukan mqtts://:8883.",
    });
  }

  if (wssUrl.includes("ALAMAT_DEPLOYMENT")) {
    return res.status(500).json({
      configured: false,
      source: "vercel-env",
      error: "Ganti nilai placeholder ALAMAT_DEPLOYMENT pada EMQX_WSS_URL di Vercel.",
    });
  }

  return res.status(200).json({
    configured: true,
    source: "vercel-env",
    brokerUrl: wssUrl,
    username,
    password,
    nodeIdPattern,
    keepAlive,
    readOnly: true,
    topics: buildTopics(nodeIdPattern),
  });
};
