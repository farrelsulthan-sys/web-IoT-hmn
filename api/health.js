"use strict";

/**
 * Vercel Serverless Function: GET /api/health
 *
 * Cek cepat apakah backend API & Environment Variables EMQX sudah terbaca
 * tanpa mengekspos username atau password.
 */

function extractHost(urlStr) {
  try {
    return new URL(urlStr).host;
  } catch {
    return null;
  }
}

module.exports = function handler(req, res) {
  res.setHeader("Cache-Control", "no-store, private");
  res.setHeader("X-Content-Type-Options", "nosniff");

  if (req.method !== "GET") {
    res.setHeader("Allow", "GET");
    return res.status(405).json({ error: "Method tidak diizinkan." });
  }

  const wssUrl = (process.env.EMQX_WSS_URL || "").trim();
  const hasAuth = Boolean(
    (process.env.EMQX_USERNAME || "").trim() && (process.env.EMQX_PASSWORD || "")
  );
  const nodeIdPattern = (process.env.EMQX_NODE_ID || "+").trim() || "+";
  const isValidWss = /^wss?:\/\//i.test(wssUrl) && !wssUrl.includes("ALAMAT_DEPLOYMENT");

  return res.status(200).json({
    ok: true,
    service: "siagabanjir-monitor",
    envConfigured: isValidWss,
    hasCredentials: hasAuth,
    brokerHost: isValidWss ? extractHost(wssUrl) : null,
    nodeIdPattern,
    topics: [
      `siagabanjir/${nodeIdPattern}/data`,
      `siagabanjir/${nodeIdPattern}/status`,
      `siagabanjir/${nodeIdPattern}/online`,
    ],
    timestamp: new Date().toISOString(),
  });
};
